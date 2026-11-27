// WhatsApp companion-device login via `whatsapp-rust`.
//
// Persists the authenticated session in a per-user SQLite store so subsequent
// runs reuse the session without re-scanning. When no valid session exists,
// starts a local HTTP server on a random 5-digit port, opens a QR login page
// in the browser, and exits as soon as either authentication completes (also
// closing the page via JS) or the user closes the page.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::oneshot;
use whatsapp_rust::prelude::*;
use whatsapp_rust::wacore::store::DevicePropsOverride;
use whatsapp_rust::wacore::store::traits::DeviceStore;
use whatsapp_rust::wacore::types::events::ConnectFailureReason;

mod server;

use server::QrServer;

const APP_DIR_NAME: &str = "vosh";
const DB_FILE_NAME: &str = "whatsapp.db";
const EXISTING_SESSION_TIMEOUT: Duration = Duration::from_secs(20);
const STORE_RELEASE_TIMEOUT: Duration = Duration::from_secs(5);

pub fn run() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("failed to initialize async runtime for WhatsApp login")?;

    runtime.block_on(run_async())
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

    let store = open_store(&path).await?;
    let store = if has_stored_session(&store).await? {
        match verify_existing_session(store).await? {
            SessionCheck::Authenticated(account) => {
                println!("you're already authenticated with WhatsApp as {account}");
                return Ok(());
            }
            SessionCheck::Expired => {
                remove_db_files(&path)?;
                open_store(&path).await?
            }
        }
    } else {
        store
    };

    login_with_qr(store).await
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
}

async fn verify_existing_session(store: SqliteStore) -> Result<SessionCheck> {
    let spinner = cliclack::spinner();
    spinner.start("checking your WhatsApp session");

    let (result_tx, result_rx) = oneshot::channel::<Result<SessionCheck>>();
    let result_tx = Arc::new(tokio::sync::Mutex::new(Some(result_tx)));

    let tx_for_events = Arc::clone(&result_tx);
    let bot = Bot::builder()
        .with_backend(store)
        .skip_history_sync()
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
                            Some(Ok(SessionCheck::Authenticated(account)))
                        }
                        Event::PairingQrCode(_) | Event::LoggedOut(_) => {
                            Some(Ok(SessionCheck::Expired))
                        }
                        Event::ConnectFailure(failure) => match failure.reason {
                            ConnectFailureReason::LoggedOut
                            | ConnectFailureReason::UnknownLogout
                            | ConnectFailureReason::ClientUnknown
                            | ConnectFailureReason::NotFound => Some(Ok(SessionCheck::Expired)),
                            other => {
                                let detail = failure
                                    .message
                                    .as_deref()
                                    .map(|m| format!("{other:?}: {m}"))
                                    .unwrap_or_else(|| format!("{other:?}"));
                                Some(Err(anyhow::anyhow!(
                                    "failed to verify WhatsApp session ({detail})"
                                )))
                            }
                        },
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
        .context("failed to initialize WhatsApp client")?;

    let store_release = bot.client().store_release();
    let mut handle = bot.spawn();
    let mut handle_completed = false;

    let check_result = tokio::select! {
        res = tokio::time::timeout(EXISTING_SESSION_TIMEOUT, result_rx) => {
            match res {
                Ok(Ok(outcome)) => outcome,
                Ok(Err(_)) => Err(anyhow::anyhow!("WhatsApp session check ended unexpectedly")),
                Err(_) => Err(anyhow::anyhow!("timed out verifying your WhatsApp session")),
            }
        }
        _ = &mut handle => {
            handle_completed = true;
            Err(anyhow::anyhow!("WhatsApp connection closed while checking your session"))
        }
        _ = tokio::signal::ctrl_c() => {
            Err(anyhow::anyhow!("WhatsApp login cancelled"))
        }
    };

    shutdown_bot(handle, handle_completed, store_release).await;

    match &check_result {
        Ok(SessionCheck::Authenticated(_)) => {
            spinner.stop("verified your WhatsApp session");
        }
        Ok(SessionCheck::Expired) => {
            spinner.stop("stored WhatsApp session expired, starting a new login");
        }
        Err(_) => {
            spinner.error("failed to verify your WhatsApp session");
        }
    }

    check_result
}

enum LoginOutcome {
    Authenticated(String),
    Failed(String),
}

async fn login_with_qr(store: SqliteStore) -> Result<()> {
    let mut qr_server = QrServer::start().await?;
    let url = qr_server.url();
    let publisher = qr_server.publisher();

    let (outcome_tx, outcome_rx) = oneshot::channel::<LoginOutcome>();
    let outcome_tx = Arc::new(tokio::sync::Mutex::new(Some(outcome_tx)));

    let tx_for_events = Arc::clone(&outcome_tx);
    let bot = Bot::builder()
        .with_backend(store)
        .skip_history_sync()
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
            ],
            move |event, client| {
                let tx_holder = Arc::clone(&tx_for_events);
                let publisher = publisher.clone();
                async move {
                    match &*event {
                        Event::PairingQrCode(qr) => {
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

    let final_result = tokio::select! {
        outcome = outcome_rx => {
            match outcome {
                Ok(LoginOutcome::Authenticated(account)) => {
                    // flush and release the SQLite store before signalling
                    // the browser and exiting so the session is durable.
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
}
