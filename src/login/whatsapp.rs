// WhatsApp companion-device login and group messaging via `whatsapp-rust`.
//
// Persists the authenticated session in a per-user SQLite store (and a local
// contact display-name cache alongside it) so subsequent runs reuse the session
// without re-scanning.

use std::collections::HashMap;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex, mpsc as std_mpsc};
use std::thread;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use whatsapp_rust::async_trait;
use whatsapp_rust::prelude::*;
use whatsapp_rust::transport::{
    BoxedStream, StreamDialer, TokioTransportError, TokioWebSocketTransportFactory,
};
use whatsapp_rust::wacore::store::DevicePropsOverride;
use whatsapp_rust::wacore::store::traits::DeviceStore;
use whatsapp_rust::wacore::types::events::{ConnectFailureReason, LazyHistorySync, ServerAck};
use whatsapp_rust::wacore::types::message::AddressingMode;
use whatsapp_rust::{AppStateResyncMode, GroupOverview, GroupParticipant, UserInfo, WAPatchName};

mod contacts;
mod messages;
mod server;

use contacts::{ContactCache, ContactCacheHandler, contacts_path_for, normalize_digits};
pub use messages::StoredGroupMessage;
use messages::{
    MessageCacheHandler, MessageStore, extract_from_history_sync, messages_path_for,
    remove_messages_file,
};
use server::QrServer;

/// hardcoded target WhatsApp tech group name.
pub const TARGET_TECH_GROUP: &str = "INT:%20Introbot%20Tech%20Team";

const APP_DIR_NAME: &str = "vosh";
const DB_FILE_NAME: &str = "whatsapp.db";
const EXISTING_SESSION_TIMEOUT: Duration = Duration::from_secs(30);
const FIRST_QR_TIMEOUT: Duration = Duration::from_secs(45);
const SEND_CONNECT_TIMEOUT: Duration = Duration::from_secs(25);
const SESSION_READY_TIMEOUT: Duration = Duration::from_secs(10);
const ON_DEMAND_HISTORY_WAIT: Duration = Duration::from_secs(8);
const ON_DEMAND_HISTORY_SEND_TIMEOUT: Duration = Duration::from_secs(15);
const ON_DEMAND_HISTORY_BATCH: i32 = 100;
/// a gap longer than this between two stored messages is treated as missing
/// history and backfilled from the primary phone.
const HISTORY_GAP_THRESHOLD: Duration = Duration::from_secs(3 * 24 * 60 * 60);
const HISTORY_GAP_BUDGET: Duration = Duration::from_secs(60);
const MAX_HISTORY_GAP_PAGES: usize = 20;
const SEND_ACK_TIMEOUT: Duration = Duration::from_secs(5);
const CONTACT_SYNC_TIMEOUT: Duration = Duration::from_secs(12);
const USER_INFO_TIMEOUT: Duration = Duration::from_secs(8);
const STORE_RELEASE_TIMEOUT: Duration = Duration::from_secs(5);

/// reviewers pre-selected by default in `vosh send` (display fallback, phone suffix).
pub const DEFAULT_REVIEWERS: [(&str, &str); 2] =
    [("Vasanth", "9381882252"), ("Mayur", "9921318237")];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupMember {
    /// human-readable display name shown in the picker.
    pub display_name: String,
    /// formatted phone number (e.g. `"+919381882252"`), if known.
    pub phone: Option<String>,
    /// canonical non-AD JID in the group's addressing mode (`...@s.whatsapp.net` or `...@lid`).
    pub mention_jid: String,
    /// whether this member is pre-selected by default.
    pub default_selected: bool,
}

impl GroupMember {
    /// searchable text used by the fuzzy member filter.
    pub fn search_label(&self) -> String {
        match &self.phone {
            Some(phone) => format!("{} {phone}", self.display_name),
            None => self.display_name.clone(),
        }
    }

    /// `@<user>` token inserted into the message body so WhatsApp highlights
    /// and notifies this participant.
    pub fn mention_token(&self) -> String {
        let user = self
            .mention_jid
            .split('@')
            .next()
            .unwrap_or(&self.mention_jid);
        format!("@{user}")
    }
}

pub struct SentGroupMessage {
    pub group_name: String,
    pub mentioned_names: Vec<String>,
}

/// live WhatsApp session connected to the target tech group, holding the
/// resolved member list so sending one or more batches requires no reconnect.
pub struct GroupSession {
    pub group_name: String,
    pub members: Vec<GroupMember>,
    cmd_tx: Option<mpsc::UnboundedSender<SessionCommand>>,
    worker: Option<thread::JoinHandle<()>>,
}

enum SessionCommand {
    SendBatch {
        base_texts: Vec<String>,
        mentions: Vec<GroupMember>,
        reply_tx: std_mpsc::Sender<Result<SentGroupMessage>>,
    },
}

impl GroupSession {
    /// sends one message per entry in `base_texts` (appending a blank line and
    /// `@mentions` when non-empty) over the already-connected WhatsApp session,
    /// keeping the session alive for subsequent sends.
    pub fn send_batch(
        &self,
        base_texts: Vec<String>,
        mentions: Vec<GroupMember>,
    ) -> Result<SentGroupMessage> {
        let cmd_tx = self
            .cmd_tx
            .as_ref()
            .context("WhatsApp session is no longer active")?;
        let (reply_tx, reply_rx) = std_mpsc::channel();
        cmd_tx
            .send(SessionCommand::SendBatch {
                base_texts,
                mentions,
                reply_tx,
            })
            .map_err(|_| anyhow::anyhow!("WhatsApp session closed before sending"))?;

        reply_rx
            .recv()
            .context("WhatsApp session terminated before confirming send")?
    }
}

impl Drop for GroupSession {
    fn drop(&mut self) {
        // dropping `cmd_tx` wakes the parked worker so it flushes SQLite and exits cleanly.
        self.cmd_tx.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

pub fn run() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to initialize async runtime for WhatsApp login")?;

    runtime.block_on(run_async())
}

/// opens a live WhatsApp connection using the persisted session, locates
/// `target_group_name`, fetches and resolves its members' display names, and
/// returns a ready-to-send [`GroupSession`].
pub fn open_group_session(target_group_name: &str) -> Result<GroupSession> {
    let path = db_path()?;
    if !path.exists() {
        bail!("you're not authenticated with WhatsApp, run `vosh login whatsapp` first");
    }

    let target = target_group_name.to_string();
    let (init_tx, init_rx) = std_mpsc::channel::<Result<(String, Vec<GroupMember>)>>();
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<SessionCommand>();

    let worker = thread::spawn(move || {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                let _ = init_tx.send(
                    Err(error).context("failed to initialize async runtime for WhatsApp send"),
                );
                return;
            }
        };
        runtime.block_on(group_session_worker(path, target, init_tx, cmd_rx));
    });

    match init_rx
        .recv()
        .context("WhatsApp worker exited before loading group members")?
    {
        Ok((group_name, members)) => Ok(GroupSession {
            group_name,
            members,
            cmd_tx: Some(cmd_tx),
            worker: Some(worker),
        }),
        Err(error) => {
            drop(cmd_tx);
            let _ = worker.join();
            Err(error)
        }
    }
}

/// appends a blank line and space-separated `@<user>` mention tokens to
/// `base_text` when `mentions` is non-empty, returning `(message_text, mentioned_jids)`.
pub fn build_mention_message(base_text: &str, mentions: &[GroupMember]) -> (String, Vec<String>) {
    if mentions.is_empty() {
        return (base_text.to_string(), Vec::new());
    }

    let tokens: Vec<String> = mentions.iter().map(GroupMember::mention_token).collect();
    let jids: Vec<String> = mentions
        .iter()
        .map(|member| member.mention_jid.clone())
        .collect();

    (format!("{base_text}\n\n{}", tokens.join(" ")), jids)
}

/// decodes `%XX` hex escapes (such as `%20`) in a group name for display or
/// fallback matching against WhatsApp group subjects.
pub fn decode_group_name(name: &str) -> String {
    let bytes = name.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Some(hi) = hex_value(bytes[i + 1])
            && let Some(lo) = hex_value(bytes[i + 2])
        {
            decoded.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        decoded.push(bytes[i]);
        i += 1;
    }

    String::from_utf8(decoded).unwrap_or_else(|_| name.to_string())
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

pub(super) fn group_subject_matches(subject: &str, target_name: &str) -> bool {
    let decoded = decode_group_name(target_name);
    if subject == target_name || subject == decoded {
        return true;
    }
    let subject_norm = subject.trim().to_lowercase();
    subject_norm == target_name.trim().to_lowercase()
        || subject_norm == decoded.trim().to_lowercase()
}

fn find_matching_group(groups: &[GroupOverview], target_name: &str) -> Option<(Jid, String)> {
    let decoded = decode_group_name(target_name);

    // prefer exact matches first (raw literal, then percent-decoded), then
    // trimmed case-insensitive matches.
    for candidate in [target_name, decoded.as_str()] {
        if let Some(group) = groups
            .iter()
            .find(|group| group.subject.as_deref() == Some(candidate))
        {
            return Some((
                group.id.clone(),
                group
                    .subject
                    .clone()
                    .unwrap_or_else(|| candidate.to_string()),
            ));
        }
    }

    let raw_norm = target_name.trim().to_lowercase();
    let decoded_norm = decoded.trim().to_lowercase();
    groups.iter().find_map(|group| {
        let subject = group.subject.as_deref()?;
        let subject_norm = subject.trim().to_lowercase();
        (subject_norm == raw_norm || subject_norm == decoded_norm)
            .then(|| (group.id.clone(), subject.to_string()))
    })
}

async fn group_session_worker(
    path: PathBuf,
    target_group_name: String,
    init_tx: std_mpsc::Sender<Result<(String, Vec<GroupMember>)>>,
    mut cmd_rx: mpsc::UnboundedReceiver<SessionCommand>,
) {
    let store = match open_store(&path).await {
        Ok(store) => store,
        Err(error) => {
            let _ = init_tx.send(Err(error));
            return;
        }
    };

    match has_stored_session(&store).await {
        Ok(true) => {}
        Ok(false) => {
            let _ = init_tx.send(Err(anyhow::anyhow!(
                "you're not authenticated with WhatsApp, run `vosh login whatsapp` first"
            )));
            return;
        }
        Err(error) => {
            let _ = init_tx.send(Err(error));
            return;
        }
    }

    let contacts_path = contacts_path_for(&path);
    let contacts_cache = Arc::new(StdMutex::new(ContactCache::load(&contacts_path)));
    let messages_path = messages_path_for(&path);
    let message_store = Arc::new(StdMutex::new(MessageStore::load(&messages_path)));

    let (ready_tx, ready_rx) = oneshot::channel::<Result<()>>();
    let ready_tx = Arc::new(tokio::sync::Mutex::new(Some(ready_tx)));
    let (ack_tx, mut ack_rx) = mpsc::unbounded_channel::<ServerAck>();

    let tx_for_events = Arc::clone(&ready_tx);
    let hs_contacts = Arc::clone(&contacts_cache);
    let hs_messages = Arc::clone(&message_store);
    let hs_target_name = target_group_name.clone();
    let bot = match Bot::builder()
        .with_backend(store)
        .with_transport_factory(transport_factory())
        .with_event_handler(ContactCacheHandler::new(Arc::clone(&contacts_cache)))
        .with_event_handler(MessageCacheHandler::new(
            Arc::clone(&message_store),
            Arc::clone(&contacts_cache),
            None,
        ))
        .on_event_for(
            &[
                EventKind::Connected,
                EventKind::PairingQrCode,
                EventKind::LoggedOut,
                EventKind::ConnectFailure,
                EventKind::ServerAck,
                EventKind::HistorySync,
            ],
            move |event, _client| {
                let ready_holder = Arc::clone(&tx_for_events);
                let ack_tx = ack_tx.clone();
                let hs_contacts = Arc::clone(&hs_contacts);
                let hs_messages = Arc::clone(&hs_messages);
                let hs_target_name = hs_target_name.clone();
                async move {
                    match &*event {
                        Event::Connected(_) => {
                            if let Some(tx) = ready_holder.lock().await.take() {
                                let _ = tx.send(Ok(()));
                            }
                        }
                        Event::PairingQrCode(_) | Event::LoggedOut(_) => {
                            if let Some(tx) = ready_holder.lock().await.take() {
                                let _ = tx.send(Err(anyhow::anyhow!(
                                    "your WhatsApp session expired, run `vosh login whatsapp` again"
                                )));
                            }
                        }
                        Event::ConnectFailure(failure) => {
                            let error = match failure.reason {
                                ConnectFailureReason::LoggedOut
                                | ConnectFailureReason::UnknownLogout
                                | ConnectFailureReason::ClientUnknown
                                | ConnectFailureReason::NotFound => anyhow::anyhow!(
                                    "your WhatsApp session expired, run `vosh login whatsapp` again"
                                ),
                                other => {
                                    let detail = failure
                                        .message
                                        .as_deref()
                                        .map(|m| format!("{other:?}: {m}"))
                                        .unwrap_or_else(|| format!("{other:?}"));
                                    anyhow::anyhow!("failed to connect to WhatsApp ({detail})")
                                }
                            };
                            if let Some(tx) = ready_holder.lock().await.take() {
                                let _ = tx.send(Err(error));
                            }
                        }
                        Event::ServerAck(ack) => {
                            let _ = ack_tx.send(ack.clone());
                        }
                        Event::HistorySync(lazy) => {
                            ingest_history_sync(
                                lazy,
                                None,
                                &hs_target_name,
                                &hs_messages,
                                &hs_contacts,
                            );
                        }
                        _ => {}
                    }
                }
            },
        )
        .build()
        .await
        .context("failed to initialize WhatsApp client")
    {
        Ok(bot) => bot,
        Err(error) => {
            let _ = init_tx.send(Err(error));
            return;
        }
    };

    let client = bot.client();
    let store_release = client.store_release();
    let mut handle = bot.spawn();
    let mut handle_completed = false;

    let connect_result = tokio::select! {
        res = tokio::time::timeout(SEND_CONNECT_TIMEOUT, ready_rx) => {
            match res {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) => Err(anyhow::anyhow!("WhatsApp connection stopped unexpectedly")),
                Err(_) => Err(anyhow::anyhow!("timed out connecting to WhatsApp")),
            }
        }
        _ = &mut handle => {
            handle_completed = true;
            Err(anyhow::anyhow!("WhatsApp connection closed before connecting"))
        }
    };

    if let Err(error) = connect_result {
        save_contacts_best_effort(&contacts_cache, &contacts_path);
        save_messages_best_effort(&message_store, &messages_path);
        drop(client);
        shutdown_bot(handle, handle_completed, store_release).await;
        let _ = init_tx.send(Err(error));
        return;
    }

    let load_result = load_group_members(&client, &contacts_cache, &target_group_name).await;
    save_contacts_best_effort(&contacts_cache, &contacts_path);
    save_messages_best_effort(&message_store, &messages_path);

    let (group_jid, group_name) = match load_result {
        Ok((group_jid, group_name, _addressing_mode, members)) => {
            if init_tx.send(Ok((group_name.clone(), members))).is_err() {
                drop(client);
                shutdown_bot(handle, handle_completed, store_release).await;
                return;
            }
            (group_jid, group_name)
        }
        Err(error) => {
            drop(client);
            shutdown_bot(handle, handle_completed, store_release).await;
            let _ = init_tx.send(Err(error));
            return;
        }
    };

    // stay connected across one or more sends until the TUI exits and drops `cmd_tx`.
    loop {
        let command = tokio::select! {
            cmd = cmd_rx.recv() => cmd,
            _ = &mut handle => {
                handle_completed = true;
                None
            }
        };

        let Some(SessionCommand::SendBatch {
            base_texts,
            mentions,
            reply_tx,
        }) = command
        else {
            break;
        };

        let send_result = send_group_messages_with_mentions(
            &client,
            &mut ack_rx,
            &group_jid,
            &group_name,
            &base_texts,
            &mentions,
            &message_store,
        )
        .await;
        save_contacts_best_effort(&contacts_cache, &contacts_path);
        save_messages_best_effort(&message_store, &messages_path);
        let _ = reply_tx.send(send_result);
    }

    save_contacts_best_effort(&contacts_cache, &contacts_path);
    save_messages_best_effort(&message_store, &messages_path);
    drop(client);
    shutdown_bot(handle, handle_completed, store_release).await;
}

async fn load_group_members(
    client: &Arc<Client>,
    contacts_cache: &Arc<StdMutex<ContactCache>>,
    target_group_name: &str,
) -> Result<(Jid, String, AddressingMode, Vec<GroupMember>)> {
    // if we don't have a cached address book yet (e.g. session paired before
    // contact caching was added), ask WhatsApp for a snapshot of the contacts
    // app-state collection once. The inline ContactCacheHandler populates
    // `contacts_cache` synchronously as mutations dispatch.
    let cache_empty = contacts_cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .is_empty();
    if cache_empty {
        let _ = tokio::time::timeout(
            CONTACT_SYNC_TIMEOUT,
            client.resync_app_state(
                [WAPatchName::CriticalUnblockLow],
                AppStateResyncMode::Snapshot,
            ),
        )
        .await;
    }

    let groups = client
        .groups()
        .list_participating()
        .await
        .context("failed to list your joined WhatsApp groups")?;

    let Some((group_jid, group_name)) = find_matching_group(&groups, target_group_name) else {
        let decoded = decode_group_name(target_group_name);
        bail!(
            "WhatsApp group \"{decoded}\" was not found among your {} joined groups",
            groups.len()
        );
    };

    let mut metadata = client
        .groups()
        .fetch_metadata(&group_jid)
        .await
        .with_context(|| format!("failed to fetch members of WhatsApp group \"{group_name}\""))?;

    client
        .groups()
        .resolve_participant_addresses(&mut metadata)
        .await;

    // query usync `get_user_info` for participants missing a contact name or PN
    // so we can pick up verified business names, usernames, and PN/LID mappings.
    let query_jids: Vec<Jid> = {
        let cache = contacts_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        metadata
            .participants
            .iter()
            .filter(|participant| {
                let phone = participant_phone_digits(participant, &cache);
                let lid = participant_lid_user(participant);
                phone.is_none() || cache.name_for(phone.as_deref(), lid.as_deref()).is_none()
            })
            .map(|participant| {
                participant
                    .phone_number
                    .as_ref()
                    .unwrap_or(&participant.jid)
                    .to_non_ad()
            })
            .collect()
    };

    let user_info = if query_jids.is_empty() {
        HashMap::new()
    } else {
        tokio::time::timeout(
            USER_INFO_TIMEOUT,
            client.contacts().get_user_info(&query_jids),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default()
    };

    let self_pn = client.pn();
    let self_lid = client.lid();
    let self_push_name = client.push_name();

    let cache = contacts_cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let members = build_group_members(
        &metadata.participants,
        &cache,
        &user_info,
        self_pn.as_ref(),
        self_lid.as_ref(),
        &self_push_name,
    );

    Ok((group_jid, group_name, metadata.addressing_mode, members))
}

async fn send_group_messages_with_mentions(
    client: &Arc<Client>,
    ack_rx: &mut mpsc::UnboundedReceiver<ServerAck>,
    group_jid: &Jid,
    group_name: &str,
    base_texts: &[String],
    mentions: &[GroupMember],
    message_store: &Arc<StdMutex<MessageStore>>,
) -> Result<SentGroupMessage> {
    let chat_jid_str = group_jid.to_non_ad().to_string();
    let own_sender_jid = client
        .pn()
        .or_else(|| client.lid())
        .map(|jid| jid.to_non_ad().to_string());
    let own_push_name = {
        let name = client.push_name();
        let trimmed = name.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    };

    for base_text in base_texts {
        let (text, mentioned_jids) = build_mention_message(base_text, mentions);
        let message = if mentioned_jids.is_empty() {
            wa::Message::text(text.clone())
        } else {
            let mut context = wa::ContextInfo::default();
            context.mentioned_jid = mentioned_jids;
            wa::Message::text_with_context(text.clone(), context)
        };

        let sent = client
            .send_message(group_jid.clone(), message)
            .await
            .with_context(|| {
                format!("failed to send message to WhatsApp group \"{group_name}\"")
            })?;

        let sent_id = sent.message_id.as_str();
        let mut confirmed_ts = chrono::Utc::now().timestamp();
        if let Ok(ack_result) = tokio::time::timeout(SEND_ACK_TIMEOUT, async {
            while let Some(ack) = ack_rx.recv().await {
                if ack.id == sent_id {
                    if let Some(error_code) = ack.error {
                        return Err(anyhow::anyhow!(
                            "WhatsApp rejected the message to \"{group_name}\" (error {error_code})"
                        ));
                    }
                    if let Some(ts) = ack.timestamp {
                        confirmed_ts = ts.as_secs();
                    }
                    return Ok(());
                }
            }
            Ok(())
        })
        .await
        {
            ack_result?;
        }

        // record our own sent PR review message locally so `vosh review` sees it immediately.
        message_store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .upsert(StoredGroupMessage {
                id: sent_id.to_string(),
                chat_jid: chat_jid_str.clone(),
                sender_jid: own_sender_jid.clone(),
                sender_alt_jid: client.lid().map(|jid| jid.to_non_ad().to_string()),
                push_name: own_push_name.clone(),
                from_me: true,
                timestamp_secs: confirmed_ts,
                text,
                reply_to_id: None,
                quoted_text: None,
            });
    }

    let mentioned_names = mentions
        .iter()
        .map(|member| member.display_name.clone())
        .collect();
    Ok(SentGroupMessage {
        group_name: group_name.to_string(),
        mentioned_names,
    })
}

fn participant_lid_user(participant: &GroupParticipant) -> Option<String> {
    if let Some(lid) = &participant.lid
        && !lid.user.is_empty()
    {
        return Some(lid.user.to_string());
    }
    if participant.jid.server.is_lid_family() && !participant.jid.user.is_empty() {
        return Some(participant.jid.user.to_string());
    }
    None
}

fn participant_phone_digits(
    participant: &GroupParticipant,
    cache: &ContactCache,
) -> Option<String> {
    if let Some(pn) = &participant.phone_number
        && let Some(digits) = normalize_digits(&pn.user)
    {
        return Some(digits);
    }
    if participant.jid.server.is_pn_family()
        && let Some(digits) = normalize_digits(&participant.jid.user)
    {
        return Some(digits);
    }
    if let Some(lid) = participant_lid_user(participant)
        && let Some(phone) = cache.phone_for_lid(&lid)
    {
        return Some(phone.to_string());
    }
    None
}

fn default_reviewer_match(
    phone_digits: Option<&str>,
    display_name: Option<&str>,
) -> Option<(usize, &'static str)> {
    if let Some(digits) = phone_digits {
        for (rank, (name, suffix)) in DEFAULT_REVIEWERS.iter().enumerate() {
            if digits == *suffix || digits.ends_with(suffix) {
                return Some((rank, *name));
            }
        }
        // phone number is known and doesn't match any default reviewer; don't
        // falsely pre-select another colleague who happens to share a first name.
        return None;
    }

    // fallback only when WhatsApp hid the phone number behind a LID.
    let name = display_name?.trim().to_lowercase();
    for (rank, (default_name, _)) in DEFAULT_REVIEWERS.iter().enumerate() {
        let needle = default_name.to_lowercase();
        if name == needle
            || name.starts_with(&format!("{needle} "))
            || name.split_whitespace().any(|word| word == needle)
        {
            return Some((rank, *default_name));
        }
    }
    None
}

fn build_group_members(
    participants: &[GroupParticipant],
    cache: &ContactCache,
    user_info: &HashMap<Jid, UserInfo>,
    self_pn: Option<&Jid>,
    self_lid: Option<&Jid>,
    self_push_name: &str,
) -> Vec<GroupMember> {
    let self_pn_digits = self_pn.and_then(|jid| normalize_digits(&jid.user));
    let self_lid_user = self_lid.map(|jid| jid.user.as_str());

    let mut ranked: Vec<(Option<usize>, GroupMember)> = participants
        .iter()
        .map(|participant| {
            let mention_jid = participant.jid.to_non_ad();
            let lid_user = participant_lid_user(participant);

            let info = user_info
                .get(&mention_jid)
                .or_else(|| {
                    participant
                        .phone_number
                        .as_ref()
                        .and_then(|pn| user_info.get(&pn.to_non_ad()))
                })
                .or_else(|| {
                    participant
                        .lid
                        .as_ref()
                        .and_then(|lid| user_info.get(&lid.to_non_ad()))
                });

            let phone_digits = participant_phone_digits(participant, cache).or_else(|| {
                info.and_then(|u| u.pn_jid.as_ref())
                    .and_then(|pn| normalize_digits(&pn.user))
            });

            let is_self = (phone_digits.is_some() && phone_digits == self_pn_digits)
                || (lid_user.is_some() && lid_user.as_deref() == self_lid_user);

            let resolved_name = cache
                .name_for(phone_digits.as_deref(), lid_user.as_deref())
                .map(str::to_string)
                .or_else(|| {
                    participant
                        .details
                        .as_deref()
                        .and_then(|d| d.display_name.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                })
                .or_else(|| {
                    info.and_then(|u| u.verified_name.as_ref())
                        .and_then(|v| v.name.as_deref())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                })
                .or_else(|| {
                    is_self
                        .then(|| self_push_name.trim())
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                })
                .or_else(|| {
                    participant
                        .username
                        .as_deref()
                        .or_else(|| info.and_then(|u| u.username.as_deref()))
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|u| format!("@{u}"))
                });

            let default_match =
                default_reviewer_match(phone_digits.as_deref(), resolved_name.as_deref());
            let phone = phone_digits.map(|digits| format!("+{digits}"));

            let display_name = resolved_name
                .or_else(|| default_match.map(|(_, fallback_name)| fallback_name.to_string()))
                .or_else(|| phone.clone())
                .unwrap_or_else(|| format!("@{}", mention_jid.user));

            let member = GroupMember {
                display_name,
                phone,
                mention_jid: mention_jid.to_string(),
                default_selected: default_match.is_some(),
            };
            (default_match.map(|(rank, _)| rank), member)
        })
        .collect();

    // show pre-selected defaults first (Vasanth, Mayur), then everyone else
    // sorted alphabetically by display name.
    ranked.sort_by(|(rank_a, member_a), (rank_b, member_b)| {
        let group_a = rank_a.unwrap_or(usize::MAX);
        let group_b = rank_b.unwrap_or(usize::MAX);
        group_a
            .cmp(&group_b)
            .then_with(|| {
                member_a
                    .display_name
                    .to_lowercase()
                    .cmp(&member_b.display_name.to_lowercase())
            })
            .then_with(|| member_a.mention_jid.cmp(&member_b.mention_jid))
    });

    ranked.into_iter().map(|(_, member)| member).collect()
}

fn save_contacts_best_effort(cache: &Arc<StdMutex<ContactCache>>, path: &Path) {
    let mut guard = cache
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let _ = guard.save_if_dirty(path);
}

fn save_messages_best_effort(store: &Arc<StdMutex<MessageStore>>, path: &Path) {
    let mut guard = store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let _ = guard.save_if_dirty(path);
}

fn ingest_history_sync(
    lazy: &LazyHistorySync,
    target_chat_jid: Option<&str>,
    target_group_name: &str,
    message_store: &Arc<StdMutex<MessageStore>>,
    contacts_cache: &Arc<StdMutex<ContactCache>>,
) -> usize {
    let extracted = {
        let mut contacts = contacts_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        extract_from_history_sync(lazy, target_chat_jid, target_group_name, &mut contacts)
    };

    if extracted.is_empty() {
        return 0;
    }

    let mut store = message_store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let mut changed = 0;
    for message in extracted {
        if store.upsert(message) {
            changed += 1;
        }
    }
    changed
}

/// maps participant JIDs, phone numbers, and LIDs to human-readable display
/// names for resolving message authors in `vosh review`.
#[derive(Debug, Clone, Default)]
pub struct SenderDirectory {
    by_jid: HashMap<String, String>,
    by_phone: HashMap<String, String>,
    by_lid: HashMap<String, String>,
    self_name: Option<String>,
}

impl SenderDirectory {
    fn build(
        members: &[GroupMember],
        cache: &ContactCache,
        self_pn: Option<&Jid>,
        self_lid: Option<&Jid>,
        self_push_name: &str,
    ) -> Self {
        let mut dir = Self::default();

        for member in members {
            dir.by_jid
                .insert(member.mention_jid.clone(), member.display_name.clone());
            if let Some(phone) = member.phone.as_deref().and_then(normalize_digits) {
                dir.by_phone.insert(phone, member.display_name.clone());
            }
            if let Some((local, domain)) = member.mention_jid.split_once('@')
                && (domain == "lid" || domain == "hosted.lid")
            {
                dir.by_lid
                    .insert(local.to_string(), member.display_name.clone());
            }
        }

        let self_pn_digits = self_pn.and_then(|jid| normalize_digits(&jid.user));
        let self_lid_user = self_lid.map(|jid| jid.user.as_str());
        let resolved_self = cache
            .name_for(self_pn_digits.as_deref(), self_lid_user)
            .map(str::to_string)
            .or_else(|| {
                let trimmed = self_push_name.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_string())
            })
            .or_else(|| self_pn_digits.as_ref().map(|digits| format!("+{digits}")));
        dir.self_name = resolved_self;

        if let Some(name) = dir.self_name.clone() {
            if let Some(pn) = self_pn {
                dir.by_jid
                    .entry(pn.to_non_ad().to_string())
                    .or_insert_with(|| name.clone());
                if let Some(digits) = normalize_digits(&pn.user) {
                    dir.by_phone.entry(digits).or_insert_with(|| name.clone());
                }
            }
            if let Some(lid) = self_lid {
                dir.by_jid
                    .entry(lid.to_non_ad().to_string())
                    .or_insert_with(|| name.clone());
                dir.by_lid.entry(lid.user.to_string()).or_insert(name);
            }
        }

        dir
    }

    pub fn resolve(&self, message: &StoredGroupMessage) -> String {
        if let Some(jid) = &message.sender_jid
            && let Some(name) = self.lookup_jid_str(jid)
        {
            return name.to_string();
        }
        if let Some(alt) = &message.sender_alt_jid
            && let Some(name) = self.lookup_jid_str(alt)
        {
            return name.to_string();
        }
        if message.from_me
            && let Some(name) = &self.self_name
        {
            return name.clone();
        }
        if let Some(push) = message
            .push_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return push.to_string();
        }
        if let Some(jid) = message
            .sender_alt_jid
            .as_deref()
            .or(message.sender_jid.as_deref())
        {
            let local = jid.split('@').next().unwrap_or(jid);
            if jid.ends_with("@s.whatsapp.net") || jid.ends_with("@hosted") {
                return format!("+{local}");
            }
            return format!("@{local}");
        }
        if message.from_me {
            "You".to_string()
        } else {
            "Unknown".to_string()
        }
    }

    fn lookup_jid_str(&self, raw: &str) -> Option<&str> {
        if let Some(name) = self.by_jid.get(raw) {
            return Some(name.as_str());
        }
        let (local, domain) = raw.split_once('@')?;
        let base = local.split(':').next().unwrap_or(local);
        if domain == "lid" || domain == "hosted.lid" {
            return self.by_lid.get(base).map(String::as_str);
        }
        if let Some(digits) = normalize_digits(base) {
            if let Some(name) = self.by_phone.get(&digits) {
                return Some(name.as_str());
            }
            if digits.len() >= 10 {
                let tail = &digits[digits.len() - 10..];
                if let Some((_, name)) = self
                    .by_phone
                    .iter()
                    .find(|(stored, _)| stored.ends_with(tail) || tail.ends_with(stored.as_str()))
                {
                    return Some(name.as_str());
                }
            }
        }
        None
    }
}

/// snapshot of the tech group's messages and sender names for `vosh review`.
#[derive(Debug, Clone)]
pub struct ReviewSnapshot {
    pub group_name: String,
    pub messages: Vec<StoredGroupMessage>,
    pub senders: SenderDirectory,
}

/// one WhatsApp message that a quoted reply should target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplyTarget {
    pub message_id: String,
    pub sender_jid: Option<String>,
    pub from_me: bool,
    pub text: String,
}

/// parameters for sending a quoted WhatsApp reply. `targets` carries every
/// WhatsApp message for the same pull request, so duplicate review-request
/// posts all receive the same reply.
#[derive(Debug, Clone)]
pub struct ReplyRequest {
    pub targets: Vec<ReplyTarget>,
    pub reply_text: String,
}

/// builds a WhatsApp `ExtendedTextMessage` quoting `target_message_id` and
/// `target_text` so clients render a native swipe-reply bubble in the group.
pub fn build_reply_message(
    target_message_id: &str,
    participant_jid: Option<String>,
    target_text: &str,
    reply_text: &str,
) -> wa::Message {
    let mut context = wa::ContextInfo::default();
    context.stanza_id = Some(target_message_id.to_string());
    context.participant = participant_jid;
    context.quoted_message = whatsapp_rust::waproto::protobuf::MessageField::from_box(
        wa::Message::text(target_text).prepare_for_quote(),
    );
    wa::Message::text_with_context(reply_text, context)
}

enum ReviewCommand {
    Refresh {
        reply_tx: std_mpsc::Sender<Result<(ReviewSnapshot, usize)>>,
    },
    Reply {
        request: ReplyRequest,
        reply_tx: std_mpsc::Sender<Result<()>>,
    },
}

/// live WhatsApp session for `vosh review` that keeps streaming live messages
/// and history sync updates while supporting full refreshes and quoted replies.
pub struct ReviewSession {
    pub initial: ReviewSnapshot,
    pub updates_rx: std_mpsc::Receiver<ReviewSnapshot>,
    cmd_tx: Option<mpsc::UnboundedSender<ReviewCommand>>,
    worker: Option<thread::JoinHandle<()>>,
}

impl ReviewSession {
    /// pulls any additional messages from the primary phone via PDO
    /// `fetch_message_history` and returns a fresh [`ReviewSnapshot`] together
    /// with the number of newly added messages.
    pub fn refresh(&self) -> Result<(ReviewSnapshot, usize)> {
        let cmd_tx = self
            .cmd_tx
            .as_ref()
            .context("WhatsApp session is no longer active")?;
        let (reply_tx, reply_rx) = std_mpsc::channel();
        cmd_tx
            .send(ReviewCommand::Refresh { reply_tx })
            .map_err(|_| anyhow::anyhow!("WhatsApp session closed before refreshing"))?;

        reply_rx
            .recv()
            .context("WhatsApp session terminated while refreshing")?
    }

    /// sends a quoted reply to a PR review message in the tech group, waits for
    /// server confirmation, persists it locally, and emits a refreshed snapshot.
    pub fn reply_to_message(&self, request: ReplyRequest) -> Result<()> {
        let cmd_tx = self
            .cmd_tx
            .as_ref()
            .context("WhatsApp session is no longer active")?;
        let (reply_tx, reply_rx) = std_mpsc::channel();
        cmd_tx
            .send(ReviewCommand::Reply { request, reply_tx })
            .map_err(|_| anyhow::anyhow!("WhatsApp session closed before sending reply"))?;

        reply_rx
            .recv()
            .context("WhatsApp session terminated while sending reply")?
    }
}

impl Drop for ReviewSession {
    fn drop(&mut self) {
        self.cmd_tx.take();
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

/// connects to WhatsApp, drains offline/history messages for `target_group_name`,
/// resolves member display names, and returns a live [`ReviewSession`].
pub fn open_review_session(target_group_name: &str) -> Result<ReviewSession> {
    let path = db_path()?;
    if !path.exists() {
        bail!("you're not authenticated with WhatsApp, run `vosh login whatsapp` first");
    }

    let target = target_group_name.to_string();
    let (init_tx, init_rx) = std_mpsc::channel::<Result<ReviewSnapshot>>();
    let (updates_tx, updates_rx) = std_mpsc::channel::<ReviewSnapshot>();
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel::<ReviewCommand>();

    let worker = thread::spawn(move || {
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        {
            Ok(runtime) => runtime,
            Err(error) => {
                let _ = init_tx.send(
                    Err(error).context("failed to initialize async runtime for WhatsApp review"),
                );
                return;
            }
        };
        runtime.block_on(review_session_worker(
            path, target, init_tx, updates_tx, cmd_rx,
        ));
    });

    match init_rx
        .recv()
        .context("WhatsApp worker exited before loading tech group messages")?
    {
        Ok(initial) => Ok(ReviewSession {
            initial,
            updates_rx,
            cmd_tx: Some(cmd_tx),
            worker: Some(worker),
        }),
        Err(error) => {
            drop(cmd_tx);
            let _ = worker.join();
            Err(error)
        }
    }
}

async fn review_session_worker(
    path: PathBuf,
    target_group_name: String,
    init_tx: std_mpsc::Sender<Result<ReviewSnapshot>>,
    updates_tx: std_mpsc::Sender<ReviewSnapshot>,
    mut cmd_rx: mpsc::UnboundedReceiver<ReviewCommand>,
) {
    let store = match open_store(&path).await {
        Ok(store) => store,
        Err(error) => {
            let _ = init_tx.send(Err(error));
            return;
        }
    };

    match has_stored_session(&store).await {
        Ok(true) => {}
        Ok(false) => {
            let _ = init_tx.send(Err(anyhow::anyhow!(
                "you're not authenticated with WhatsApp, run `vosh login whatsapp` first"
            )));
            return;
        }
        Err(error) => {
            let _ = init_tx.send(Err(error));
            return;
        }
    }

    let contacts_path = contacts_path_for(&path);
    let contacts_cache = Arc::new(StdMutex::new(ContactCache::load(&contacts_path)));
    let messages_path = messages_path_for(&path);
    let message_store = Arc::new(StdMutex::new(MessageStore::load(&messages_path)));
    let resolved_group_jid: Arc<StdMutex<Option<String>>> = Arc::new(StdMutex::new(None));

    let (ready_tx, ready_rx) = oneshot::channel::<Result<()>>();
    let ready_tx = Arc::new(tokio::sync::Mutex::new(Some(ready_tx)));
    let (ack_tx, mut ack_rx) = mpsc::unbounded_channel::<ServerAck>();
    let (change_tx, mut change_rx) = mpsc::unbounded_channel::<()>();
    let (on_demand_tx, mut on_demand_rx) = mpsc::unbounded_channel::<Option<String>>();

    let notify_change: Arc<dyn Fn() + Send + Sync> = {
        let change_tx = change_tx.clone();
        Arc::new(move || {
            let _ = change_tx.send(());
        })
    };

    let tx_for_events = Arc::clone(&ready_tx);
    let hs_contacts = Arc::clone(&contacts_cache);
    let hs_messages = Arc::clone(&message_store);
    let hs_group_jid = Arc::clone(&resolved_group_jid);
    let hs_target_name = target_group_name.clone();
    let hs_change_tx = change_tx.clone();
    let hs_on_demand_tx = on_demand_tx.clone();

    let bot = match Bot::builder()
        .with_backend(store)
        .with_transport_factory(transport_factory())
        .with_event_handler(ContactCacheHandler::new(Arc::clone(&contacts_cache)))
        .with_event_handler(MessageCacheHandler::new(
            Arc::clone(&message_store),
            Arc::clone(&contacts_cache),
            Some(notify_change),
        ))
        .on_event_for(
            &[
                EventKind::Connected,
                EventKind::PairingQrCode,
                EventKind::LoggedOut,
                EventKind::ConnectFailure,
                EventKind::HistorySync,
                EventKind::ServerAck,
            ],
            move |event, _client| {
                let ready_holder = Arc::clone(&tx_for_events);
                let ack_tx = ack_tx.clone();
                let hs_contacts = Arc::clone(&hs_contacts);
                let hs_messages = Arc::clone(&hs_messages);
                let hs_group_jid = Arc::clone(&hs_group_jid);
                let hs_target_name = hs_target_name.clone();
                let hs_change_tx = hs_change_tx.clone();
                let hs_on_demand_tx = hs_on_demand_tx.clone();
                async move {
                    match &*event {
                        Event::Connected(_) => {
                            if let Some(tx) = ready_holder.lock().await.take() {
                                let _ = tx.send(Ok(()));
                            }
                        }
                        Event::PairingQrCode(_) | Event::LoggedOut(_) => {
                            if let Some(tx) = ready_holder.lock().await.take() {
                                let _ = tx.send(Err(anyhow::anyhow!(
                                    "your WhatsApp session expired, run `vosh login whatsapp` again"
                                )));
                            }
                        }
                        Event::ConnectFailure(failure) => {
                            let error = match failure.reason {
                                ConnectFailureReason::LoggedOut
                                | ConnectFailureReason::UnknownLogout
                                | ConnectFailureReason::ClientUnknown
                                | ConnectFailureReason::NotFound => anyhow::anyhow!(
                                    "your WhatsApp session expired, run `vosh login whatsapp` again"
                                ),
                                other => {
                                    let detail = failure
                                        .message
                                        .as_deref()
                                        .map(|m| format!("{other:?}: {m}"))
                                        .unwrap_or_else(|| format!("{other:?}"));
                                    anyhow::anyhow!("failed to connect to WhatsApp ({detail})")
                                }
                            };
                            if let Some(tx) = ready_holder.lock().await.take() {
                                let _ = tx.send(Err(error));
                            }
                        }
                        Event::ServerAck(ack) => {
                            let _ = ack_tx.send(ack.clone());
                        }
                        Event::HistorySync(lazy) => {
                            let expected_jid = hs_group_jid
                                .lock()
                                .unwrap_or_else(|poisoned| poisoned.into_inner())
                                .clone();
                            let session_id =
                                lazy.peer_data_request_session_id().map(str::to_string);
                            let added = ingest_history_sync(
                                lazy,
                                expected_jid.as_deref(),
                                &hs_target_name,
                                &hs_messages,
                                &hs_contacts,
                            );
                            if added > 0 {
                                let _ = hs_change_tx.send(());
                            }
                            if session_id.is_some()
                                || lazy.sync_type()
                                    == wa::history_sync::HistorySyncType::ON_DEMAND as i32
                            {
                                let _ = hs_on_demand_tx.send(session_id);
                            }
                        }
                        _ => {}
                    }
                }
            },
        )
        .build()
        .await
        .context("failed to initialize WhatsApp client")
    {
        Ok(bot) => bot,
        Err(error) => {
            let _ = init_tx.send(Err(error));
            return;
        }
    };

    let client = bot.client();
    let store_release = client.store_release();
    let mut handle = bot.spawn();
    let mut handle_completed = false;

    let connect_result = tokio::select! {
        res = tokio::time::timeout(SEND_CONNECT_TIMEOUT, ready_rx) => {
            match res {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) => Err(anyhow::anyhow!("WhatsApp connection stopped unexpectedly")),
                Err(_) => Err(anyhow::anyhow!("timed out connecting to WhatsApp")),
            }
        }
        _ = &mut handle => {
            handle_completed = true;
            Err(anyhow::anyhow!("WhatsApp connection closed before connecting"))
        }
    };

    if let Err(error) = connect_result {
        save_contacts_best_effort(&contacts_cache, &contacts_path);
        save_messages_best_effort(&message_store, &messages_path);
        drop(client);
        shutdown_bot(handle, handle_completed, store_release).await;
        let _ = init_tx.send(Err(error));
        return;
    }

    // wait briefly for offline message drain so recent messages arrive before
    // building the initial list.
    let _ = client.wait_for_session_ready(SESSION_READY_TIMEOUT).await;

    let load_result = load_group_members(&client, &contacts_cache, &target_group_name).await;
    let (group_jid, group_name, addressing_mode, members) = match load_result {
        Ok(tuple) => tuple,
        Err(error) => {
            save_contacts_best_effort(&contacts_cache, &contacts_path);
            save_messages_best_effort(&message_store, &messages_path);
            drop(client);
            shutdown_bot(handle, handle_completed, store_release).await;
            let _ = init_tx.send(Err(error));
            return;
        }
    };

    let group_jid_str = group_jid.to_non_ad().to_string();
    *resolved_group_jid
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(group_jid_str.clone());

    // fill any recent gap in the local history from the primary phone so PR
    // posts & replies that were missed while relinking are loaded automatically.
    let mut attempted_history_gap: Option<(String, String)> = None;
    let _ = pull_recent_history_gap(
        &client,
        &group_jid,
        &group_jid_str,
        &message_store,
        &mut on_demand_rx,
        &mut attempted_history_gap,
    )
    .await;

    let build_snapshot = |members: &[GroupMember]| -> ReviewSnapshot {
        let cache = contacts_cache
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let senders = SenderDirectory::build(
            members,
            &cache,
            client.pn().as_ref(),
            client.lid().as_ref(),
            &client.push_name(),
        );
        drop(cache);

        let messages = message_store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .messages_for_chat(&group_jid_str);
        ReviewSnapshot {
            group_name: group_name.clone(),
            messages,
            senders,
        }
    };

    save_contacts_best_effort(&contacts_cache, &contacts_path);
    save_messages_best_effort(&message_store, &messages_path);

    if init_tx.send(Ok(build_snapshot(&members))).is_err() {
        drop(client);
        shutdown_bot(handle, handle_completed, store_release).await;
        return;
    }

    loop {
        tokio::select! {
            cmd = cmd_rx.recv() => {
                match cmd {
                    Some(ReviewCommand::Refresh { reply_tx }) => {
                        let result = pull_recent_history_gap(
                            &client,
                            &group_jid,
                            &group_jid_str,
                            &message_store,
                            &mut on_demand_rx,
                            &mut attempted_history_gap,
                        )
                        .await;
                        save_contacts_best_effort(&contacts_cache, &contacts_path);
                        save_messages_best_effort(&message_store, &messages_path);
                        let response = result.map(|added| (build_snapshot(&members), added));
                        let _ = reply_tx.send(response);
                    }
                    Some(ReviewCommand::Reply { request, reply_tx }) => {
                        let result = send_group_quoted_reply(
                            &client,
                            &mut ack_rx,
                            &group_jid,
                            &group_name,
                            addressing_mode,
                            &request,
                            &message_store,
                        )
                        .await;
                        save_contacts_best_effort(&contacts_cache, &contacts_path);
                        save_messages_best_effort(&message_store, &messages_path);
                        if result.is_ok() {
                            let _ = updates_tx.send(build_snapshot(&members));
                        }
                        let _ = reply_tx.send(result);
                    }
                    None => break,
                }
            }
            changed = change_rx.recv() => {
                if changed.is_none() {
                    break;
                }
                // coalesce rapid bursts of live/history messages before pushing.
                while change_rx.try_recv().is_ok() {}
                save_contacts_best_effort(&contacts_cache, &contacts_path);
                save_messages_best_effort(&message_store, &messages_path);
                let _ = updates_tx.send(build_snapshot(&members));
            }
            _ = &mut handle => {
                handle_completed = true;
                break;
            }
        }
    }

    save_contacts_best_effort(&contacts_cache, &contacts_path);
    save_messages_best_effort(&message_store, &messages_path);
    drop(client);
    shutdown_bot(handle, handle_completed, store_release).await;
}

/// backfills the newest large gap in the stored group history (for example a
/// stretch lost when a session was re-linked) by paging backwards from the
/// first message after the gap. Normal runs have no such gap and skip this.
async fn pull_recent_history_gap(
    client: &Arc<Client>,
    group_jid: &Jid,
    group_jid_str: &str,
    message_store: &Arc<StdMutex<MessageStore>>,
    on_demand_rx: &mut mpsc::UnboundedReceiver<Option<String>>,
    attempted_gap: &mut Option<(String, String)>,
) -> Result<usize> {
    let Some((older, mut anchor)) = ({
        let store = message_store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        store.recent_gap(group_jid_str, HISTORY_GAP_THRESHOLD.as_secs() as i64)
    }) else {
        return Ok(0);
    };

    // a gap the phone could not fill is not retried on every manual refresh.
    let gap_key = (older.id.clone(), anchor.id.clone());
    if attempted_gap.as_ref() == Some(&gap_key) {
        return Ok(0);
    }
    *attempted_gap = Some(gap_key);

    let deadline = tokio::time::Instant::now() + HISTORY_GAP_BUDGET;
    let mut total_added = 0;
    for _ in 0..MAX_HISTORY_GAP_PAGES {
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        let before_ids: std::collections::HashSet<String> = {
            let store = message_store
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            store
                .messages_for_chat(group_jid_str)
                .into_iter()
                .map(|message| message.id)
                .collect()
        };

        // drain any stale on-demand notifications before issuing a fresh request.
        while on_demand_rx.try_recv().is_ok() {}

        let send_deadline =
            (tokio::time::Instant::now() + ON_DEMAND_HISTORY_SEND_TIMEOUT).min(deadline);
        let request_id = tokio::time::timeout_at(
            send_deadline,
            client.fetch_message_history(
                group_jid,
                &anchor.id,
                anchor.from_me,
                anchor.timestamp_secs.saturating_mul(1000),
                ON_DEMAND_HISTORY_BATCH,
            ),
        )
        .await
        .context("timed out requesting older messages from your phone")?
        .context("failed to request older messages from your phone")?;

        let wait_deadline = (tokio::time::Instant::now() + ON_DEMAND_HISTORY_WAIT).min(deadline);
        let _ = tokio::time::timeout_at(wait_deadline, async {
            while let Some(session_id) = on_demand_rx.recv().await {
                if session_id.as_deref().is_none()
                    || session_id.as_deref() == Some(request_id.as_str())
                {
                    break;
                }
            }
        })
        .await;

        let added: Vec<StoredGroupMessage> = {
            let store = message_store
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            store
                .messages_for_chat(group_jid_str)
                .into_iter()
                .filter(|message| !before_ids.contains(&message.id))
                .collect()
        };
        if added.is_empty() {
            break;
        }
        total_added += added.len();

        let Some(oldest_added) = added.into_iter().min_by(|a, b| {
            a.timestamp_secs
                .cmp(&b.timestamp_secs)
                .then_with(|| a.id.cmp(&b.id))
        }) else {
            break;
        };
        if oldest_added.timestamp_secs <= older.timestamp_secs {
            break;
        }
        anchor = oldest_added;
    }

    Ok(total_added)
}

async fn send_group_quoted_reply(
    client: &Arc<Client>,
    ack_rx: &mut mpsc::UnboundedReceiver<ServerAck>,
    group_jid: &Jid,
    group_name: &str,
    addressing_mode: AddressingMode,
    request: &ReplyRequest,
    message_store: &Arc<StdMutex<MessageStore>>,
) -> Result<()> {
    let own_jid_for_mode = match addressing_mode {
        AddressingMode::Lid => client.lid().or_else(|| client.pn()),
        AddressingMode::Pn => client.pn().or_else(|| client.lid()),
    }
    .map(|jid| jid.to_non_ad().to_string());

    let own_push_name = {
        let name = client.push_name();
        let trimmed = name.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    };

    // reply once per WhatsApp message so duplicate review-request posts for the
    // same pull request all receive the same decision.
    let mut first_error = None;
    for target in &request.targets {
        if let Err(error) = send_single_quoted_reply(
            client,
            ack_rx,
            group_jid,
            group_name,
            request,
            target,
            own_jid_for_mode.as_deref(),
            own_push_name.as_deref(),
            message_store,
        )
        .await
            && first_error.is_none()
        {
            first_error = Some(error);
        }
    }

    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_single_quoted_reply(
    client: &Arc<Client>,
    ack_rx: &mut mpsc::UnboundedReceiver<ServerAck>,
    group_jid: &Jid,
    group_name: &str,
    request: &ReplyRequest,
    target: &ReplyTarget,
    own_jid_for_mode: Option<&str>,
    own_push_name: Option<&str>,
    message_store: &Arc<StdMutex<MessageStore>>,
) -> Result<()> {
    let participant = target.sender_jid.clone().or_else(|| {
        target
            .from_me
            .then(|| own_jid_for_mode.map(str::to_string))
            .flatten()
    });

    let message = build_reply_message(
        &target.message_id,
        participant,
        &target.text,
        &request.reply_text,
    );

    let sent = client
        .send_message(group_jid.clone(), message)
        .await
        .with_context(|| format!("failed to send reply in WhatsApp group \"{group_name}\""))?;

    let sent_id = sent.message_id.as_str();
    let mut confirmed_ts = chrono::Utc::now().timestamp();
    if let Ok(ack_result) = tokio::time::timeout(SEND_ACK_TIMEOUT, async {
        while let Some(ack) = ack_rx.recv().await {
            if ack.id == sent_id {
                if let Some(error_code) = ack.error {
                    return Err(anyhow::anyhow!(
                        "WhatsApp rejected the reply in \"{group_name}\" (error {error_code})"
                    ));
                }
                if let Some(ts) = ack.timestamp {
                    confirmed_ts = ts.as_secs();
                }
                return Ok(());
            }
        }
        Ok(())
    })
    .await
    {
        ack_result?;
    }

    // persist our reply locally so `vosh review` reclassifies the PR immediately.
    message_store
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .upsert(StoredGroupMessage {
            id: sent_id.to_string(),
            chat_jid: group_jid.to_non_ad().to_string(),
            sender_jid: own_jid_for_mode.map(str::to_string),
            sender_alt_jid: client.pn().map(|jid| jid.to_non_ad().to_string()),
            push_name: own_push_name.map(str::to_string),
            from_me: true,
            timestamp_secs: confirmed_ts,
            text: request.reply_text.clone(),
            reply_to_id: Some(target.message_id.clone()),
            quoted_text: Some(target.text.clone()),
        });

    Ok(())
}

/// racy dialer that connects to every resolved address concurrently and takes
/// the first success. Some networks blackhole WhatsApp's IPv6 addresses, which
/// otherwise makes the default sequential dialer stall until the transport
/// timeout and never reach the pairing handshake.
struct AnyAddressDialer;

#[async_trait]
impl StreamDialer for AnyAddressDialer {
    async fn dial(&self, host: &str, port: u16) -> Result<BoxedStream, TokioTransportError> {
        let addresses: Vec<SocketAddr> = tokio::net::lookup_host((host, port))
            .await
            .map_err(TokioTransportError::Io)?
            .collect();
        if addresses.is_empty() {
            return Err(TokioTransportError::CannotResolveHost);
        }

        let mut connections = tokio::task::JoinSet::new();
        for address in addresses {
            connections.spawn(async move { TcpStream::connect(address).await });
        }
        while let Some(result) = connections.join_next().await {
            if let Ok(Ok(stream)) = result {
                connections.abort_all();
                return Ok(Box::new(stream));
            }
        }
        Err(TokioTransportError::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "could not connect to any resolved WhatsApp address",
        )))
    }
}

fn transport_factory() -> TokioWebSocketTransportFactory {
    TokioWebSocketTransportFactory::new().with_dialer(AnyAddressDialer)
}

/// returns the persistent SQLite database path used to store the WhatsApp session.
pub fn db_path() -> Result<PathBuf> {
    let base = dirs::data_local_dir()
        .or_else(dirs::data_dir)
        .context("could not determine a local data directory for WhatsApp session storage")?;
    Ok(base.join(APP_DIR_NAME).join(DB_FILE_NAME))
}

async fn run_async() -> Result<()> {
    let path = db_path()?;
    ensure_storage_dir(&path)?;

    // a corrupt or unreadable local store must not block a fresh login.
    let store = match open_store(&path).await {
        Ok(store) => store,
        Err(error) => {
            cliclack::log::warning(format!(
                "could not open the stored WhatsApp session ({error:#}), starting a fresh login"
            ))?;
            reset_stored_session(&path)?;
            open_store(&path).await?
        }
    };

    let has_session = match has_stored_session(&store).await {
        Ok(has_session) => has_session,
        Err(error) => {
            drop(store);
            cliclack::log::warning(format!(
                "could not inspect the stored WhatsApp session ({error:#}), starting a fresh login"
            ))?;
            reset_stored_session(&path)?;
            return login_with_qr(open_store(&path).await?, &path).await;
        }
    };

    let store = if has_session {
        match verify_existing_session(store, &path).await {
            SessionCheck::Authenticated(account) => {
                println!("you're already authenticated with WhatsApp as {account}");
                return Ok(());
            }
            SessionCheck::Cancelled => bail!("WhatsApp login cancelled"),
            SessionCheck::Expired => {
                reset_stored_session(&path)?;
                open_store(&path).await?
            }
            SessionCheck::Unavailable(reason) => {
                // a timeout, connection drop, or server failure must not trap the
                // user on a broken stored session: clear it and fall back to a
                // fresh QR login instead of exiting with an error.
                cliclack::log::warning(format!(
                    "could not verify your WhatsApp session ({reason}), starting a fresh login"
                ))?;
                reset_stored_session(&path)?;
                open_store(&path).await?
            }
        }
    } else {
        store
    };

    login_with_qr(store, &path).await
}

/// removes the stored WhatsApp session and its local caches so a fresh QR login
/// can pair a new device without inheriting broken state.
fn reset_stored_session(db_path: &Path) -> Result<()> {
    remove_db_files(db_path)?;
    contacts::remove_contacts_file(db_path);
    remove_messages_file(db_path);
    Ok(())
}

async fn open_store(path: &Path) -> Result<SqliteStore> {
    let path_str = path
        .to_str()
        .context("WhatsApp session database path is not valid UTF-8")?;
    SqliteStore::open(path_str).await.with_context(|| {
        format!(
            "failed to open WhatsApp session store at {}",
            path.display()
        )
    })
}

async fn has_stored_session(store: &SqliteStore) -> Result<bool> {
    let device = store
        .load()
        .await
        .context("failed to inspect stored WhatsApp session")?;
    Ok(device.is_some_and(|d| d.pn.is_some() && d.account.is_some()))
}

enum SessionCheck {
    Authenticated(String),
    Expired,
    /// the stored session could not be verified (timeout, connection drop,
    /// corrupt state, ...): fall back to a fresh QR login rather than aborting.
    Unavailable(String),
    Cancelled,
}

async fn verify_existing_session(store: SqliteStore, db_path: &Path) -> SessionCheck {
    let spinner = cliclack::spinner();
    spinner.start("checking your WhatsApp session");

    let contacts_path = contacts_path_for(db_path);
    let contacts_cache = Arc::new(StdMutex::new(ContactCache::load(&contacts_path)));

    let (result_tx, result_rx) = oneshot::channel::<SessionCheck>();
    let result_tx = Arc::new(tokio::sync::Mutex::new(Some(result_tx)));

    let tx_for_events = Arc::clone(&result_tx);
    let bot = match Bot::builder()
        .with_backend(store)
        .with_transport_factory(transport_factory())
        .skip_history_sync()
        .with_event_handler(ContactCacheHandler::new(Arc::clone(&contacts_cache)))
        .on_event_for(
            &[
                EventKind::Connected,
                EventKind::PairingQrCode,
                EventKind::LoggedOut,
                EventKind::ConnectFailure,
            ],
            move |event, client| {
                let tx_holder = Arc::clone(&tx_for_events);
                async move {
                    let outcome = match &*event {
                        Event::Connected(_) => {
                            let account = format_account(client.pn().as_ref(), &client.push_name());
                            Some(SessionCheck::Authenticated(account))
                        }
                        Event::PairingQrCode(_) | Event::LoggedOut(_) => {
                            Some(SessionCheck::Expired)
                        }
                        Event::ConnectFailure(failure) => Some(match failure.reason {
                            ConnectFailureReason::LoggedOut
                            | ConnectFailureReason::UnknownLogout
                            | ConnectFailureReason::ClientUnknown
                            | ConnectFailureReason::NotFound => SessionCheck::Expired,
                            other => {
                                let detail = failure
                                    .message
                                    .as_deref()
                                    .map(|m| format!("{other:?}: {m}"))
                                    .unwrap_or_else(|| format!("{other:?}"));
                                SessionCheck::Unavailable(format!(
                                    "failed to verify WhatsApp session ({detail})"
                                ))
                            }
                        }),
                        _ => None,
                    };

                    if let Some(outcome) = outcome
                        && let Some(tx) = tx_holder.lock().await.take()
                    {
                        let _ = tx.send(outcome);
                    }
                }
            },
        )
        .build()
        .await
    {
        Ok(bot) => bot,
        Err(error) => {
            spinner.error("failed to verify your WhatsApp session");
            return SessionCheck::Unavailable(format!(
                "failed to initialize WhatsApp client: {error:#}"
            ));
        }
    };

    let store_release = bot.client().store_release();
    let mut handle = bot.spawn();
    let mut handle_completed = false;

    let check_result = tokio::select! {
        res = tokio::time::timeout(EXISTING_SESSION_TIMEOUT, result_rx) => {
            match res {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) => SessionCheck::Unavailable(
                    "WhatsApp session check ended unexpectedly".to_string(),
                ),
                Err(_) => SessionCheck::Unavailable(
                    "timed out verifying your WhatsApp session".to_string(),
                ),
            }
        }
        _ = &mut handle => {
            handle_completed = true;
            SessionCheck::Unavailable(
                "WhatsApp connection closed while checking your session".to_string(),
            )
        }
        _ = tokio::signal::ctrl_c() => {
            SessionCheck::Cancelled
        }
    };

    save_contacts_best_effort(&contacts_cache, &contacts_path);
    shutdown_bot(handle, handle_completed, store_release).await;

    match &check_result {
        SessionCheck::Authenticated(_) => {
            spinner.stop("verified your WhatsApp session");
        }
        SessionCheck::Expired => {
            spinner.stop("stored WhatsApp session expired, starting a new login");
        }
        SessionCheck::Unavailable(_) => {
            spinner.error("failed to verify your WhatsApp session");
        }
        SessionCheck::Cancelled => {
            spinner.stop("WhatsApp login cancelled");
        }
    }

    check_result
}

enum LoginOutcome {
    Authenticated(String),
    Failed(String),
}

async fn login_with_qr(store: SqliteStore, db_path: &Path) -> Result<()> {
    let mut qr_server = QrServer::start().await?;
    let url = qr_server.url();
    let publisher = qr_server.publisher();

    let contacts_path = contacts_path_for(db_path);
    let contacts_cache = Arc::new(StdMutex::new(ContactCache::load(&contacts_path)));
    let messages_path = messages_path_for(db_path);
    let message_store = Arc::new(StdMutex::new(MessageStore::load(&messages_path)));

    let (outcome_tx, outcome_rx) = oneshot::channel::<LoginOutcome>();
    let outcome_tx = Arc::new(tokio::sync::Mutex::new(Some(outcome_tx)));

    let tx_for_events = Arc::clone(&outcome_tx);
    let hs_contacts = Arc::clone(&contacts_cache);
    let hs_messages = Arc::clone(&message_store);
    let qr_seen = Arc::new(AtomicBool::new(false));
    let qr_seen_for_events = Arc::clone(&qr_seen);
    let bot = Bot::builder()
        .with_backend(store)
        .with_transport_factory(transport_factory())
        .with_event_handler(ContactCacheHandler::new(Arc::clone(&contacts_cache)))
        .with_event_handler(MessageCacheHandler::new(
            Arc::clone(&message_store),
            Arc::clone(&contacts_cache),
            None,
        ))
        .with_device_props(
            DevicePropsOverride::new()
                .with_os(device_os_name())
                .with_platform_type(wa::device_props::PlatformType::CHROME),
        )
        .on_event_for(
            &[
                EventKind::PairingQrCode,
                EventKind::PairSuccess,
                EventKind::PairError,
                EventKind::PairingQrCodesExhausted,
                EventKind::Connected,
                EventKind::LoggedOut,
                EventKind::ConnectFailure,
                EventKind::HistorySync,
            ],
            move |event, client| {
                let tx_holder = Arc::clone(&tx_for_events);
                let publisher = publisher.clone();
                let hs_contacts = Arc::clone(&hs_contacts);
                let hs_messages = Arc::clone(&hs_messages);
                let qr_seen_for_events = Arc::clone(&qr_seen_for_events);
                async move {
                    match &*event {
                        Event::PairingQrCode(qr) => {
                            qr_seen_for_events.store(true, Ordering::SeqCst);
                            if let Err(error) = publisher
                                .publish_qr(&qr.code, qr.timeout.as_secs().max(1))
                                .await
                            {
                                send_outcome(&tx_holder, LoginOutcome::Failed(error.to_string()))
                                    .await;
                            }
                        }
                        Event::PairSuccess(info) => {
                            let account = format_account(Some(&info.id), &info.business_name);
                            publisher.publish_pairing(Some(account)).await;
                        }
                        Event::PairError(err) => {
                            send_outcome(
                                &tx_holder,
                                LoginOutcome::Failed(format!(
                                    "WhatsApp pairing failed: {}",
                                    err.error
                                )),
                            )
                            .await;
                        }
                        Event::PairingQrCodesExhausted(exhausted) if exhausted.disconnected => {
                            send_outcome(
                                &tx_holder,
                                LoginOutcome::Failed(
                                    "the WhatsApp QR code expired, please run `vosh login whatsapp` again"
                                        .to_string(),
                                ),
                            )
                            .await;
                        }
                        Event::Connected(_) => {
                            let account = format_account(client.pn().as_ref(), &client.push_name());
                            send_outcome(&tx_holder, LoginOutcome::Authenticated(account)).await;
                        }
                        Event::HistorySync(lazy) => {
                            ingest_history_sync(
                                lazy,
                                None,
                                TARGET_TECH_GROUP,
                                &hs_messages,
                                &hs_contacts,
                            );
                        }
                        Event::LoggedOut(info) => {
                            send_outcome(
                                &tx_holder,
                                LoginOutcome::Failed(format!(
                                    "WhatsApp session logged out ({:?})",
                                    info.reason
                                )),
                            )
                            .await;
                        }
                        Event::ConnectFailure(failure) => {
                            let detail = failure
                                .message
                                .as_deref()
                                .map(|m| format!("{:?}: {m}", failure.reason))
                                .unwrap_or_else(|| format!("{:?}", failure.reason));
                            send_outcome(
                                &tx_holder,
                                LoginOutcome::Failed(format!(
                                    "WhatsApp connection failed ({detail})"
                                )),
                            )
                            .await;
                        }
                        _ => {}
                    }
                }
            },
        )
        .build()
        .await
        .context("failed to initialize WhatsApp client")?;

    let store_release = bot.client().store_release();
    let mut handle = bot.spawn();
    let mut handle_completed = false;

    println!(
        "\nin case the browser did not automatically open, visit {url}\n\
         and scan the QR code with WhatsApp on your phone.\n"
    );

    if let Err(error) = open::that(&url) {
        eprintln!("could not open your browser automatically: {error}");
    }

    println!("Waiting for WhatsApp to confirm authentication...");

    let first_qr_deadline = tokio::time::sleep(FIRST_QR_TIMEOUT);
    tokio::pin!(first_qr_deadline);

    let final_result = tokio::select! {
        outcome = outcome_rx => {
            match outcome {
                Ok(LoginOutcome::Authenticated(account)) => {
                    // flush contacts/messages and release the SQLite store before signalling
                    // the browser and exiting so the session is durable.
                    save_contacts_best_effort(&contacts_cache, &contacts_path);
                    save_messages_best_effort(&message_store, &messages_path);
                    shutdown_bot(handle, false, store_release).await;
                    qr_server.publish_authenticated(account.clone()).await;
                    qr_server.shutdown().await;
                    println!("\n✅ Logged in to WhatsApp as {account}");
                    return Ok(());
                }
                Ok(LoginOutcome::Failed(message)) => {
                    qr_server.publish_error(message.clone()).await;
                    Err(anyhow::anyhow!(message))
                }
                Err(_) => {
                    let message = "WhatsApp login stopped unexpectedly".to_string();
                    qr_server.publish_error(message.clone()).await;
                    Err(anyhow::anyhow!(message))
                }
            }
        }
        _ = qr_server.wait_for_page_closed() => {
            Err(anyhow::anyhow!(
                "WhatsApp login cancelled (browser page was closed)"
            ))
        }
        _ = &mut first_qr_deadline, if !qr_seen.load(Ordering::SeqCst) => {
            // prevent an endless browser loader when WhatsApp never issues a
            // pairing QR (connect failures are retried silently by the client).
            let message =
                "timed out waiting for WhatsApp to issue a login QR code, please check your network and run `vosh login whatsapp` again"
                    .to_string();
            qr_server.publish_error(message.clone()).await;
            Err(anyhow::anyhow!(message))
        }
        _ = &mut handle => {
            handle_completed = true;
            let message = "WhatsApp connection closed before login completed".to_string();
            qr_server.publish_error(message.clone()).await;
            Err(anyhow::anyhow!(message))
        }
        _ = tokio::signal::ctrl_c() => {
            qr_server.publish_cancelled().await;
            Err(anyhow::anyhow!("WhatsApp login cancelled"))
        }
    };

    qr_server.shutdown().await;
    save_contacts_best_effort(&contacts_cache, &contacts_path);
    save_messages_best_effort(&message_store, &messages_path);
    shutdown_bot(handle, handle_completed, store_release).await;
    final_result
}

async fn send_outcome(
    holder: &Arc<tokio::sync::Mutex<Option<oneshot::Sender<LoginOutcome>>>>,
    outcome: LoginOutcome,
) {
    if let Some(tx) = holder.lock().await.take() {
        let _ = tx.send(outcome);
    }
}

async fn shutdown_bot(handle: BotHandle, handle_completed: bool, store_release: StoreRelease) {
    if handle_completed {
        let client = handle.client();
        drop(handle);
        let _ = client.shutdown().await;
        drop(client);
    } else {
        let _ = handle.shutdown().await;
    }
    let _ = tokio::time::timeout(STORE_RELEASE_TIMEOUT, store_release.wait()).await;
}

fn ensure_storage_dir(db_path: &Path) -> Result<()> {
    let Some(parent) = db_path.parent() else {
        return Ok(());
    };
    fs::create_dir_all(parent).with_context(|| {
        format!(
            "failed to create WhatsApp session directory at {}",
            parent.display()
        )
    })?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(parent, fs::Permissions::from_mode(0o700));
    }

    Ok(())
}

fn remove_db_files(db_path: &Path) -> Result<()> {
    let base = db_path.to_string_lossy();
    for candidate in [
        db_path.to_path_buf(),
        PathBuf::from(format!("{base}-wal")),
        PathBuf::from(format!("{base}-shm")),
    ] {
        match fs::remove_file(&candidate) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error).with_context(|| {
                    format!(
                        "failed to remove stale WhatsApp session file {}",
                        candidate.display()
                    )
                });
            }
        }
    }
    Ok(())
}

fn format_account(pn: Option<&Jid>, push_name: &str) -> String {
    let phone = pn
        .map(|jid| jid.user.trim())
        .filter(|user| !user.is_empty())
        .map(|user| format!("+{user}"));
    let name = push_name.trim();

    match (phone, !name.is_empty()) {
        (Some(phone), true) => format!("{phone} ({name})"),
        (Some(phone), false) => phone,
        (None, true) => name.to_string(),
        (None, false) => "WhatsApp account".to_string(),
    }
}

fn device_os_name() -> &'static str {
    match std::env::consts::OS {
        "macos" => "macOS",
        "windows" => "Windows",
        _ => "Linux",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_account_from_jid_and_push_name() {
        let jid: Jid = "15551234567@s.whatsapp.net".parse().unwrap();
        assert_eq!(
            format_account(Some(&jid), "Vasanth"),
            "+15551234567 (Vasanth)"
        );
        assert_eq!(format_account(Some(&jid), "   "), "+15551234567");
        assert_eq!(format_account(None, "Vasanth"), "Vasanth");
        assert_eq!(format_account(None, ""), "WhatsApp account");
    }

    #[test]
    fn db_path_targets_vosh_whatsapp_db() {
        let path = db_path().unwrap();
        assert_eq!(
            path.file_name().and_then(|n| n.to_str()),
            Some("whatsapp.db")
        );
        assert_eq!(
            path.parent()
                .and_then(|p| p.file_name())
                .and_then(|n| n.to_str()),
            Some("vosh")
        );
    }

    #[test]
    fn remove_db_files_cleans_main_and_wal_sidecars() {
        let dir = std::env::temp_dir().join(format!("vosh-wa-test-{}", rand::random::<u64>()));
        fs::create_dir_all(&dir).unwrap();
        let db = dir.join("whatsapp.db");
        let wal = dir.join("whatsapp.db-wal");
        let shm = dir.join("whatsapp.db-shm");
        fs::write(&db, b"db").unwrap();
        fs::write(&wal, b"wal").unwrap();
        fs::write(&shm, b"shm").unwrap();

        remove_db_files(&db).unwrap();
        assert!(!db.exists());
        assert!(!wal.exists());
        assert!(!shm.exists());

        // calling again when files are already gone should succeed.
        remove_db_files(&db).unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn opens_sqlite_store_and_detects_unpaired_session() {
        let dir = std::env::temp_dir().join(format!("vosh-wa-sqlite-{}", rand::random::<u64>()));
        fs::create_dir_all(&dir).unwrap();
        let db = dir.join("whatsapp.db");

        let store = open_store(&db).await.expect("sqlite store should open");
        assert!(
            !has_stored_session(&store).await.unwrap(),
            "fresh database should not report an authenticated session"
        );
        drop(store);

        remove_db_files(&db).unwrap();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn decodes_percent_encoded_group_names() {
        assert_eq!(
            decode_group_name("INT:%20Introbot%20Tech%20Team"),
            "INT: Introbot Tech Team"
        );
        assert_eq!(
            decode_group_name("INT: Introbot Tech Team"),
            "INT: Introbot Tech Team"
        );
        assert_eq!(decode_group_name("100% legit %ZZ"), "100% legit %ZZ");
    }

    fn overview(jid: &str, subject: Option<&str>) -> GroupOverview {
        let mut metadata = whatsapp_rust::GroupMetadata::new(jid.parse().unwrap());
        metadata.subject = subject.map(str::to_string);
        GroupOverview::from(&metadata)
    }

    #[test]
    fn matches_group_by_decoded_or_literal_name() {
        let target = "INT:%20Introbot%20Tech%20Team";
        let groups = vec![
            overview("111@g.us", Some("Random Chat")),
            overview("222@g.us", Some("INT: Introbot Tech Team")),
        ];

        let (jid, name) = find_matching_group(&groups, target).expect("should find decoded group");
        assert_eq!(jid.to_string(), "222@g.us");
        assert_eq!(name, "INT: Introbot Tech Team");

        let literal_groups = vec![overview("333@g.us", Some("INT:%20Introbot%20Tech%20Team"))];
        let (jid, name) =
            find_matching_group(&literal_groups, target).expect("should find literal group");
        assert_eq!(jid.to_string(), "333@g.us");
        assert_eq!(name, "INT:%20Introbot%20Tech%20Team");

        let other = vec![overview("444@g.us", Some("Another Group"))];
        assert!(find_matching_group(&other, target).is_none());
    }

    #[test]
    fn builds_mention_message_with_blank_line_and_at_tokens() {
        let base = "*REQUEST FOR PR REVIEW*\n\n*surveys-page*\n\nhttps://github.com/introbotai/surveys-page/pull/11";

        let (plain, jids) = build_mention_message(base, &[]);
        assert_eq!(plain, base);
        assert!(jids.is_empty());

        let mentions = vec![
            GroupMember {
                display_name: "Vasanth".to_string(),
                phone: Some("+919381882252".to_string()),
                mention_jid: "919381882252@s.whatsapp.net".to_string(),
                default_selected: true,
            },
            GroupMember {
                display_name: "Mayur".to_string(),
                phone: Some("+919921318237".to_string()),
                mention_jid: "183082158141655@lid".to_string(),
                default_selected: true,
            },
        ];

        let (text, jids) = build_mention_message(base, &mentions);
        assert_eq!(text, format!("{base}\n\n@919381882252 @183082158141655"));
        assert_eq!(
            jids,
            vec![
                "919381882252@s.whatsapp.net".to_string(),
                "183082158141655@lid".to_string()
            ]
        );
    }

    #[test]
    fn preselects_vasanth_and_mayur_and_sorts_them_first() {
        let mut cache = ContactCache::default();
        let mut mayur_action = wa::sync_action_value::ContactAction::default();
        mayur_action.full_name = Some("Mayur Patel".to_string());
        mayur_action.pn_jid = Some("919921318237@s.whatsapp.net".to_string());
        cache.apply_contact_update(
            &whatsapp_rust::wacore::types::events::ContactUpdate::builder()
                .jid("919921318237@s.whatsapp.net".parse().unwrap())
                .timestamp(whatsapp_rust::Timestamp::UNIX_EPOCH)
                .action(Box::new(mayur_action))
                .from_full_sync(true)
                .build(),
        );

        let mut alice_action = wa::sync_action_value::ContactAction::default();
        alice_action.full_name = Some("Alice".to_string());
        cache.apply_contact_update(
            &whatsapp_rust::wacore::types::events::ContactUpdate::builder()
                .jid("911234567890@s.whatsapp.net".parse().unwrap())
                .timestamp(whatsapp_rust::Timestamp::UNIX_EPOCH)
                .action(Box::new(alice_action))
                .from_full_sync(true)
                .build(),
        );

        // Vasanth as a LID participant with resolved phone_number and no cached
        // contact name yet (should fall back to "Vasanth" and be pre-selected).
        let mut vasanth = GroupParticipant::new("100001@lid".parse().unwrap());
        vasanth.phone_number = Some("919381882252@s.whatsapp.net".parse().unwrap());

        let mayur = GroupParticipant::new("919921318237@s.whatsapp.net".parse().unwrap());
        let alice = GroupParticipant::new("911234567890@s.whatsapp.net".parse().unwrap());

        let members = build_group_members(
            &[alice, mayur, vasanth],
            &cache,
            &HashMap::new(),
            None,
            None,
            "",
        );

        assert_eq!(members.len(), 3);
        assert_eq!(members[0].display_name, "Vasanth");
        assert!(members[0].default_selected);
        assert_eq!(members[0].mention_jid, "100001@lid");

        assert_eq!(members[1].display_name, "Mayur Patel");
        assert!(members[1].default_selected);
        assert_eq!(members[1].mention_jid, "919921318237@s.whatsapp.net");

        assert_eq!(members[2].display_name, "Alice");
        assert!(!members[2].default_selected);
    }

    #[test]
    fn reset_stored_session_removes_session_contacts_and_messages() {
        let dir = std::env::temp_dir().join(format!("vosh-reset-{}", rand::random::<u64>()));
        fs::create_dir_all(&dir).unwrap();
        let db = dir.join("whatsapp.db");
        fs::write(&db, b"db").unwrap();
        fs::write(dir.join("whatsapp.db-wal"), b"wal").unwrap();
        fs::write(dir.join("whatsapp.db-shm"), b"shm").unwrap();
        fs::write(dir.join("contacts.json"), b"{}").unwrap();
        fs::write(dir.join("group_messages.json"), b"{}").unwrap();

        reset_stored_session(&db).unwrap();

        assert!(!db.exists());
        assert!(!dir.join("whatsapp.db-wal").exists());
        assert!(!dir.join("whatsapp.db-shm").exists());
        assert!(!dir.join("contacts.json").exists());
        assert!(!dir.join("group_messages.json").exists());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn builds_quoted_reply_message_with_stanza_id_and_participant() {
        let original =
            "*REQUEST FOR PR REVIEW*\n\n*vosh*\n\nhttps://github.com/introbotai/vosh/pull/1";
        let reply = build_reply_message(
            "ORIG_MSG_ID",
            Some("919381882252@s.whatsapp.net".to_string()),
            original,
            "Cleared for merging ✅",
        );

        assert_eq!(reply.text_content(), Some("Cleared for merging ✅"));
        let ctx = reply.context_info().expect("reply should have ContextInfo");
        assert_eq!(ctx.stanza_id.as_deref(), Some("ORIG_MSG_ID"));
        assert_eq!(
            ctx.participant.as_deref(),
            Some("919381882252@s.whatsapp.net")
        );
        assert_eq!(
            ctx.quoted_message
                .as_option()
                .and_then(|q| q.text_content()),
            Some(original)
        );
    }
}
