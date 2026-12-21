// persistent local message store for WhatsApp group messages.
//
// `whatsapp-rust` does not persist chat message bodies in `whatsapp.db`; this
// module captures group text messages from live/offline `Event::Messages`,
// `Event::HistorySync` chunks (initial, recent, full, and on-demand PDO), and
// messages sent by `vosh send`, storing them in `group_messages.json` alongside
// `whatsapp.db`.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use whatsapp_rust::prelude::*;
use whatsapp_rust::wacore::types::events::LazyHistorySync;
use whatsapp_rust::wacore_binary::JidExt;

use super::contacts::ContactCache;
use super::group_subject_matches;

const MESSAGES_FILE_NAME: &str = "group_messages.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredGroupMessage {
    pub id: String,
    pub chat_jid: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_jid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender_alt_jid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub push_name: Option<String>,
    #[serde(default)]
    pub from_me: bool,
    pub timestamp_secs: i64,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quoted_text: Option<String>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct MessageStore {
    #[serde(default)]
    messages: HashMap<String, StoredGroupMessage>,
    #[serde(skip)]
    dirty: bool,
}

impl MessageStore {
    pub fn load(path: &Path) -> Self {
        let Ok(raw) = fs::read_to_string(path) else {
            return Self::default();
        };
        serde_json::from_str(&raw).unwrap_or_default()
    }

    pub fn save_if_dirty(&mut self, path: &Path) -> Result<()> {
        if !self.dirty {
            return Ok(());
        }
        self.save(path)
    }

    pub fn save(&mut self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).with_context(|| {
                format!(
                    "failed to create WhatsApp message store directory at {}",
                    parent.display()
                )
            })?;
        }

        let payload = serde_json::to_string_pretty(self)
            .context("failed to serialize WhatsApp message store")?;
        fs::write(path, payload).with_context(|| {
            format!(
                "failed to write WhatsApp message store at {}",
                path.display()
            )
        })?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
        }

        self.dirty = false;
        Ok(())
    }

    pub fn upsert(&mut self, mut message: StoredGroupMessage) -> bool {
        let key = storage_key(&message.chat_jid, &message.id);
        if let Some(existing) = self.messages.get(&key) {
            // preserve richer metadata if a later update omits it (e.g. edits).
            if message.sender_jid.is_none() {
                message.sender_jid = existing.sender_jid.clone();
            }
            if message.sender_alt_jid.is_none() {
                message.sender_alt_jid = existing.sender_alt_jid.clone();
            }
            if message.push_name.is_none() {
                message.push_name = existing.push_name.clone();
            }
            if message.reply_to_id.is_none() {
                message.reply_to_id = existing.reply_to_id.clone();
            }
            if message.quoted_text.is_none() {
                message.quoted_text = existing.quoted_text.clone();
            }
            if existing == &message {
                return false;
            }
        }
        self.messages.insert(key, message);
        self.dirty = true;
        true
    }

    pub fn apply_edit(&mut self, chat_jid: &str, target_id: &str, new_text: String) -> bool {
        let key = storage_key(chat_jid, target_id);
        if let Some(existing) = self.messages.get_mut(&key)
            && existing.text != new_text
        {
            existing.text = new_text;
            self.dirty = true;
            return true;
        }
        false
    }

    pub fn remove_message(&mut self, chat_jid: &str, target_id: &str) -> bool {
        let key = storage_key(chat_jid, target_id);
        if self.messages.remove(&key).is_some() {
            self.dirty = true;
            return true;
        }
        false
    }

    pub fn messages_for_chat(&self, chat_jid: &str) -> Vec<StoredGroupMessage> {
        let mut items: Vec<StoredGroupMessage> = self
            .messages
            .values()
            .filter(|msg| msg.chat_jid == chat_jid)
            .cloned()
            .collect();
        items.sort_by(|a, b| {
            a.timestamp_secs
                .cmp(&b.timestamp_secs)
                .then_with(|| a.id.cmp(&b.id))
        });
        items
    }

    /// The newest pair of consecutive messages whose timestamps are more than
    /// `threshold_secs` apart, returned as `(older, newer)`. Used to request the
    /// messages missing from a recent gap from the primary phone.
    pub fn recent_gap(
        &self,
        chat_jid: &str,
        threshold_secs: i64,
    ) -> Option<(StoredGroupMessage, StoredGroupMessage)> {
        let messages: Vec<StoredGroupMessage> = self
            .messages_for_chat(chat_jid)
            .into_iter()
            .filter(|message| message.timestamp_secs > 0 && !message.id.is_empty())
            .collect();
        messages.windows(2).rev().find_map(|pair| {
            let gap = pair[1]
                .timestamp_secs
                .saturating_sub(pair[0].timestamp_secs);
            (gap > threshold_secs).then(|| (pair[0].clone(), pair[1].clone()))
        })
    }
}

fn storage_key(chat_jid: &str, message_id: &str) -> String {
    format!("{chat_jid}:{message_id}")
}

pub fn messages_path_for(db_path: &Path) -> PathBuf {
    db_path.with_file_name(MESSAGES_FILE_NAME)
}

pub fn remove_messages_file(db_path: &Path) {
    let _ = fs::remove_file(messages_path_for(db_path));
}

pub enum MessageMutation {
    Upsert(StoredGroupMessage),
    Edit {
        chat_jid: String,
        target_id: String,
        new_text: String,
    },
    Revoke {
        chat_jid: String,
        target_id: String,
    },
}

pub fn extract_mutation_from_inbound(inbound: &InboundMessage) -> Option<MessageMutation> {
    if !inbound.info.source.chat.is_group() {
        return None;
    }

    let chat_jid = inbound.info.source.chat.to_non_ad().to_string();
    let base = inbound.message.get_base_message();

    // handle protocol message edits and revokes on existing group messages.
    if let Some(proto) = base.protocol_message.as_option() {
        if proto.r#type == Some(wa::message::protocol_message::Type::MessageEdit)
            && let Some(target_id) = proto.key.as_option().and_then(|k| k.id.clone())
            && let Some(edited_text) = proto
                .edited_message
                .as_option()
                .and_then(|msg| msg.text_content())
        {
            return Some(MessageMutation::Edit {
                chat_jid,
                target_id,
                new_text: edited_text.to_string(),
            });
        }
        if proto.r#type == Some(wa::message::protocol_message::Type::Revoke)
            && let Some(target_id) = proto.key.as_option().and_then(|k| k.id.clone())
        {
            return Some(MessageMutation::Revoke {
                chat_jid,
                target_id,
            });
        }
    }

    let text = inbound.message.text_content()?.to_string();
    let (reply_to_id, quoted_text) = extract_reply_context(&inbound.message);

    let sender_jid = {
        let non_ad = inbound.info.source.sender.to_non_ad();
        (!non_ad.user.is_empty()).then(|| non_ad.to_string())
    };
    let sender_alt_jid = inbound
        .info
        .source
        .sender_alt
        .as_ref()
        .map(|jid| jid.to_non_ad().to_string());
    let push_name = {
        let trimmed = inbound.info.push_name.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    };

    Some(MessageMutation::Upsert(StoredGroupMessage {
        id: inbound.info.id.to_string(),
        chat_jid,
        sender_jid,
        sender_alt_jid,
        push_name,
        from_me: inbound.info.source.is_from_me,
        timestamp_secs: inbound.info.timestamp.as_secs(),
        text,
        reply_to_id,
        quoted_text,
    }))
}

pub fn extract_from_history_sync(
    lazy: &LazyHistorySync,
    target_chat_jid: Option<&str>,
    target_group_name: &str,
    contacts: &mut ContactCache,
) -> Vec<StoredGroupMessage> {
    let mut extracted = Vec::new();
    let mut stream = lazy.stream();
    let mut conversation = wa::Conversation::default();

    while let Ok(true) = stream.next_conversation_into(&mut conversation) {
        let conv_id = conversation.id.trim();
        let is_target_group = match target_chat_jid {
            Some(expected_jid) => conv_id == expected_jid,
            None => conversation
                .name
                .as_deref()
                .is_some_and(|subject| group_subject_matches(subject, target_group_name)),
        };

        if is_target_group {
            for history_msg in &conversation.messages {
                if let Some(web_msg) = history_msg.message.as_option()
                    && let Some(stored) = extract_from_web_message_info(conv_id, web_msg)
                {
                    extracted.push(stored);
                }
            }
        }
        conversation.clear();
    }

    if let Ok(remainder) = stream.remainder() {
        for entry in &remainder.pushnames {
            if let (Some(id), Some(pushname)) = (entry.id.as_deref(), entry.pushname.as_deref()) {
                contacts.apply_pushname(id, pushname);
            }
        }
    }

    extracted
}

fn extract_from_web_message_info(
    chat_jid: &str,
    info: &wa::WebMessageInfo,
) -> Option<StoredGroupMessage> {
    let key = info.key.as_option()?;
    let id = key.id.as_deref()?.trim();
    if id.is_empty() {
        return None;
    }

    let message = info.message.as_option()?;
    let text = message.text_content()?.to_string();
    let (reply_to_id, quoted_text) = extract_reply_context(message);

    let raw_sender = info
        .participant
        .as_deref()
        .or(key.participant.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let sender_jid = raw_sender.map(|raw| {
        raw.parse::<Jid>()
            .map(|jid| jid.to_non_ad().to_string())
            .unwrap_or_else(|_| raw.to_string())
    });

    let push_name = info
        .push_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let timestamp_secs = info
        .message_timestamp
        .map(|ts| ts as i64)
        .unwrap_or_default();

    Some(StoredGroupMessage {
        id: id.to_string(),
        chat_jid: chat_jid.to_string(),
        sender_jid,
        sender_alt_jid: None,
        push_name,
        from_me: key.from_me.unwrap_or(false),
        timestamp_secs,
        text,
        reply_to_id,
        quoted_text,
    })
}

fn extract_reply_context(message: &wa::Message) -> (Option<String>, Option<String>) {
    let Some(context) = message.context_info() else {
        return (None, None);
    };
    let reply_to_id = context
        .stanza_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let quoted_text = context
        .quoted_message
        .as_option()
        .and_then(|quoted| quoted.text_content())
        .map(str::to_string);
    (reply_to_id, quoted_text)
}

/// inline `EventHandler` that records group messages synchronously from live
/// traffic and offline drain batches without dropping under burst load.
pub struct MessageCacheHandler {
    store: Arc<Mutex<MessageStore>>,
    contacts: Arc<Mutex<ContactCache>>,
    on_change: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl MessageCacheHandler {
    pub fn new(
        store: Arc<Mutex<MessageStore>>,
        contacts: Arc<Mutex<ContactCache>>,
        on_change: Option<Arc<dyn Fn() + Send + Sync>>,
    ) -> Self {
        Self {
            store,
            contacts,
            on_change,
        }
    }
}

impl EventHandler for MessageCacheHandler {
    fn handle_event(&self, event: Arc<Event>) {
        let Event::Messages(batch) = &*event else {
            return;
        };

        let mut changed = false;
        let mut store = self
            .store
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut contacts = self
            .contacts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        for inbound in batch.iter() {
            let push_name = inbound.info.push_name.trim();
            if !push_name.is_empty() {
                let sender_non_ad = inbound.info.source.sender.to_non_ad().to_string();
                contacts.apply_pushname(&sender_non_ad, push_name);
                if let Some(alt) = &inbound.info.source.sender_alt {
                    contacts.apply_pushname(&alt.to_non_ad().to_string(), push_name);
                }
            }

            if let Some(mutation) = extract_mutation_from_inbound(inbound) {
                let applied = match mutation {
                    MessageMutation::Upsert(msg) => store.upsert(msg),
                    MessageMutation::Edit {
                        chat_jid,
                        target_id,
                        new_text,
                    } => store.apply_edit(&chat_jid, &target_id, new_text),
                    MessageMutation::Revoke {
                        chat_jid,
                        target_id,
                    } => store.remove_message(&chat_jid, &target_id),
                };
                changed |= applied;
            }
        }
        drop(contacts);
        drop(store);

        if changed && let Some(notify) = &self.on_change {
            notify();
        }
    }

    fn interest(&self) -> EventInterest {
        EventInterest::of(&[EventKind::Messages])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_message(id: &str, ts: i64, text: &str, reply_to: Option<&str>) -> StoredGroupMessage {
        StoredGroupMessage {
            id: id.to_string(),
            chat_jid: "1203630001@g.us".to_string(),
            sender_jid: Some("919381882252@s.whatsapp.net".to_string()),
            sender_alt_jid: None,
            push_name: Some("Vasanth".to_string()),
            from_me: false,
            timestamp_secs: ts,
            text: text.to_string(),
            reply_to_id: reply_to.map(str::to_string),
            quoted_text: None,
        }
    }

    #[test]
    fn message_store_round_trips_edits_and_detects_recent_gaps() {
        let dir = std::env::temp_dir().join(format!("vosh-msgs-test-{}", rand::random::<u64>()));
        let path = dir.join("group_messages.json");

        let mut store = MessageStore::default();
        assert!(store.upsert(sample_message("m2", 200, "second", None)));
        assert!(store.upsert(sample_message("m1", 100, "first", None)));
        assert!(store.upsert(sample_message("m3", 500, "third", None)));
        assert!(store.apply_edit("1203630001@g.us", "m2", "second edited".to_string()));
        store.save_if_dirty(&path).unwrap();

        let reloaded = MessageStore::load(&path);
        let list = reloaded.messages_for_chat("1203630001@g.us");
        assert_eq!(list.len(), 3);
        assert_eq!(list[0].id, "m1");
        assert_eq!(list[1].text, "second edited");
        assert_eq!(list[2].id, "m3");

        let (older, newer) = reloaded
            .recent_gap("1203630001@g.us", 50)
            .expect("the newest gap between consecutive messages is detected");
        assert_eq!(older.id, "m2");
        assert_eq!(newer.id, "m3");
        assert!(reloaded.recent_gap("1203630001@g.us", 400).is_none());

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn extracts_reply_stanza_id_and_quoted_text_from_extended_text() {
        let mut ctx = wa::ContextInfo::default();
        ctx.stanza_id = Some("PR_MSG_1".to_string());
        ctx.quoted_message =
            whatsapp_rust::waproto::protobuf::MessageField::some(wa::Message::text(
                "*REQUEST FOR PR REVIEW*\n\n*vosh*\n\nhttps://github.com/introbotai/vosh/pull/1",
            ));
        let msg = wa::Message::text_with_context("Cleared for merging ✅", ctx);
        let (reply_to, quoted) = extract_reply_context(&msg);

        assert_eq!(reply_to.as_deref(), Some("PR_MSG_1"));
        assert!(quoted.unwrap().contains("REQUEST FOR PR REVIEW"));
    }
}
