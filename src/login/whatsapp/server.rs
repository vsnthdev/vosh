// local HTTP + Server-Sent Events (SSE) server used by `vosh login whatsapp`.
//
// binds to a random 5-digit port on 127.0.0.1, serves a self-contained HTML
// page displaying the WhatsApp pairing QR code as inline SVG, updates the page
// live over SSE as QR codes rotate or authentication completes, and detects
// when the user closes the browser tab so the CLI can stop immediately.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use qrcode::{QrCode, render::svg};
use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, broadcast, watch};
use tokio::task::JoinHandle;

const MIN_FIVE_DIGIT_PORT: u16 = 10_000;
const MAX_FIVE_DIGIT_PORT: u16 = 65_535;
const MAX_BIND_ATTEMPTS: usize = 64;
const MAX_HEADER_BYTES: usize = 16 * 1024;
const DEFAULT_CLOSE_GRACE: Duration = Duration::from_millis(400);
const AUTH_ACK_TIMEOUT: Duration = Duration::from_millis(800);
const SSE_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ServerEvent {
    Qr { svg: String, timeout_secs: u64 },
    Pairing { account: Option<String> },
    Authenticated { account: String },
    Error { message: String },
    Cancelled,
}

impl ServerEvent {
    fn event_name(&self) -> &'static str {
        match self {
            Self::Qr { .. } => "qr",
            Self::Pairing { .. } => "pairing",
            Self::Authenticated { .. } => "authenticated",
            Self::Error { .. } => "wa_error",
            Self::Cancelled => "cancelled",
        }
    }

    fn to_sse_frame(&self) -> Result<String> {
        let payload = serde_json::to_string(self).context("failed to serialize SSE payload")?;
        Ok(format!("event: {}\ndata: {payload}\n\n", self.event_name()))
    }
}

struct SharedState {
    latest_event: Mutex<Option<ServerEvent>>,
    events_tx: broadcast::Sender<ServerEvent>,
    active_sse_clients: AtomicUsize,
    ever_connected: AtomicBool,
    pairing_in_progress: AtomicBool,
    finished: AtomicBool,
    close_generation: AtomicU64,
    close_grace: Duration,
    page_closed_tx: watch::Sender<bool>,
    done_ack_tx: watch::Sender<bool>,
}

impl SharedState {
    fn new(close_grace: Duration) -> (Self, watch::Receiver<bool>) {
        let (events_tx, _) = broadcast::channel(32);
        let (page_closed_tx, page_closed_rx) = watch::channel(false);
        let (done_ack_tx, _) = watch::channel(false);
        let state = Self {
            latest_event: Mutex::new(None),
            events_tx,
            active_sse_clients: AtomicUsize::new(0),
            ever_connected: AtomicBool::new(false),
            pairing_in_progress: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            close_generation: AtomicU64::new(0),
            close_grace,
            page_closed_tx,
            done_ack_tx,
        };
        (state, page_closed_rx)
    }

    async fn publish(&self, event: ServerEvent) {
        *self.latest_event.lock().await = Some(event.clone());
        let _ = self.events_tx.send(event);
    }

    fn on_sse_connected(&self) {
        self.ever_connected.store(true, Ordering::SeqCst);
        self.active_sse_clients.fetch_add(1, Ordering::SeqCst);
        self.close_generation.fetch_add(1, Ordering::SeqCst);
    }

    fn on_sse_disconnected(self: &Arc<Self>) {
        let previous = self.active_sse_clients.fetch_sub(1, Ordering::SeqCst);
        if previous <= 1 {
            self.schedule_close_check();
        }
    }

    fn on_closed_beacon(self: &Arc<Self>) {
        if self.finished.load(Ordering::SeqCst) || self.pairing_in_progress.load(Ordering::SeqCst) {
            return;
        }
        self.ever_connected.store(true, Ordering::SeqCst);
        self.schedule_close_check();
    }

    fn schedule_close_check(self: &Arc<Self>) {
        if self.finished.load(Ordering::SeqCst) || self.pairing_in_progress.load(Ordering::SeqCst) {
            return;
        }

        let generation = self.close_generation.fetch_add(1, Ordering::SeqCst) + 1;
        let state = Arc::clone(self);
        tokio::spawn(async move {
            tokio::time::sleep(state.close_grace).await;
            if state.close_generation.load(Ordering::SeqCst) == generation
                && state.ever_connected.load(Ordering::SeqCst)
                && state.active_sse_clients.load(Ordering::SeqCst) == 0
                && !state.finished.load(Ordering::SeqCst)
                && !state.pairing_in_progress.load(Ordering::SeqCst)
            {
                let _ = state.page_closed_tx.send(true);
            }
        });
    }
}

#[derive(Clone)]
pub struct QrPublisher {
    state: Arc<SharedState>,
}

impl QrPublisher {
    pub async fn publish_qr(&self, raw_code: &str, timeout_secs: u64) -> Result<()> {
        let svg = render_qr_svg(raw_code)?;
        self.state
            .publish(ServerEvent::Qr { svg, timeout_secs })
            .await;
        Ok(())
    }

    pub async fn publish_pairing(&self, account: Option<String>) {
        self.state.pairing_in_progress.store(true, Ordering::SeqCst);
        self.state.publish(ServerEvent::Pairing { account }).await;
    }
}

pub struct QrServer {
    port: u16,
    state: Arc<SharedState>,
    page_closed_rx: watch::Receiver<bool>,
    shutdown_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl QrServer {
    pub async fn start() -> Result<Self> {
        Self::start_with_close_grace(DEFAULT_CLOSE_GRACE).await
    }

    async fn start_with_close_grace(close_grace: Duration) -> Result<Self> {
        let (listener, port) = bind_random_five_digit_port().await?;
        let (state, page_closed_rx) = SharedState::new(close_grace);
        let state = Arc::new(state);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let accept_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                let conn_state = Arc::clone(&accept_state);
                                let conn_shutdown = shutdown_rx.clone();
                                tokio::spawn(async move {
                                    handle_connection(stream, conn_state, conn_shutdown).await;
                                });
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
        });

        Ok(Self {
            port,
            state,
            page_closed_rx,
            shutdown_tx,
            task,
        })
    }

    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    pub fn publisher(&self) -> QrPublisher {
        QrPublisher {
            state: Arc::clone(&self.state),
        }
    }

    pub async fn publish_authenticated(&self, account: String) {
        self.state.finished.store(true, Ordering::SeqCst);
        let has_client = self.state.active_sse_clients.load(Ordering::SeqCst) > 0;
        let mut done_rx = self.state.done_ack_tx.subscribe();
        self.state
            .publish(ServerEvent::Authenticated { account })
            .await;

        if has_client {
            let _ = tokio::time::timeout(AUTH_ACK_TIMEOUT, async {
                while !*done_rx.borrow() {
                    if done_rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
        }
    }

    pub async fn publish_error(&self, message: String) {
        self.state.finished.store(true, Ordering::SeqCst);
        let has_client = self.state.active_sse_clients.load(Ordering::SeqCst) > 0;
        self.state.publish(ServerEvent::Error { message }).await;
        if has_client {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }

    pub async fn publish_cancelled(&self) {
        self.state.finished.store(true, Ordering::SeqCst);
        let has_client = self.state.active_sse_clients.load(Ordering::SeqCst) > 0;
        self.state.publish(ServerEvent::Cancelled).await;
        if has_client {
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    }

    pub async fn wait_for_page_closed(&mut self) {
        while !*self.page_closed_rx.borrow() {
            if self.page_closed_rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    pub async fn shutdown(self) {
        self.state.finished.store(true, Ordering::SeqCst);
        let _ = self.shutdown_tx.send(true);
        let _ = self.task.await;
    }
}

async fn bind_random_five_digit_port() -> Result<(TcpListener, u16)> {
    let mut last_error = None;
    for _ in 0..MAX_BIND_ATTEMPTS {
        let port = rand::random_range(MIN_FIVE_DIGIT_PORT..=MAX_FIVE_DIGIT_PORT);
        match TcpListener::bind(("127.0.0.1", port)).await {
            Ok(listener) => return Ok((listener, port)),
            Err(error) => last_error = Some(error),
        }
    }

    match last_error {
        Some(error) => {
            Err(error).context("failed to bind a 5-digit local port for WhatsApp QR login")
        }
        None => bail!("failed to bind a 5-digit local port for WhatsApp QR login"),
    }
}

pub fn render_qr_svg(payload: &str) -> Result<String> {
    let qr = QrCode::new(payload).context("failed to encode WhatsApp QR payload")?;
    let raw = qr
        .render::<svg::Color<'_>>()
        .min_dimensions(280, 280)
        .quiet_zone(true)
        .dark_color(svg::Color("#111827"))
        .light_color(svg::Color("#ffffff"))
        .build();

    // strip the leading `<?xml ...?>` declaration so the SVG embeds cleanly in HTML5.
    let stripped = match raw.find("<svg") {
        Some(idx) => &raw[idx..],
        None => raw.as_str(),
    };
    Ok(stripped.to_string())
}

async fn handle_connection(
    mut stream: TcpStream,
    state: Arc<SharedState>,
    shutdown_rx: watch::Receiver<bool>,
) {
    let Some((method, path)) = read_request_line(&mut stream).await else {
        return;
    };

    match (method.as_str(), path.as_str()) {
        ("GET", "/") => {
            let _ = write_response(
                &mut stream,
                "200 OK",
                "text/html; charset=utf-8",
                LOGIN_PAGE_HTML.as_bytes(),
            )
            .await;
        }
        ("GET", "/events") => {
            handle_sse(stream, state, shutdown_rx).await;
        }
        ("POST", "/closed") => {
            state.on_closed_beacon();
            let _ = write_empty_response(&mut stream, "204 No Content").await;
        }
        ("POST", "/done") => {
            state.finished.store(true, Ordering::SeqCst);
            let _ = state.done_ack_tx.send(true);
            let _ = write_empty_response(&mut stream, "204 No Content").await;
        }
        ("GET", "/favicon.ico") | ("OPTIONS", _) => {
            let _ = write_empty_response(&mut stream, "204 No Content").await;
        }
        _ => {
            let _ = write_response(
                &mut stream,
                "404 Not Found",
                "text/plain; charset=utf-8",
                b"not found",
            )
            .await;
        }
    }
}

async fn read_request_line(stream: &mut TcpStream) -> Option<(String, String)> {
    let mut buffer = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];

    let read_result = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let n = stream.read(&mut chunk).await.ok()?;
            if n == 0 {
                return None;
            }
            buffer.extend_from_slice(&chunk[..n]);
            if buffer.windows(4).any(|w| w == b"\r\n\r\n") {
                return Some(());
            }
            if buffer.len() >= MAX_HEADER_BYTES {
                return None;
            }
        }
    })
    .await
    .ok()
    .flatten();

    read_result?;

    let text = std::str::from_utf8(&buffer).ok()?;
    let first_line = text.lines().next()?;
    let mut parts = first_line.split_whitespace();
    let method = parts.next()?.to_string();
    let target = parts.next()?;
    let path = target.split('?').next().unwrap_or(target).to_string();
    Some((method, path))
}

async fn write_response(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
) -> std::io::Result<()> {
    let headers = format!(
        "HTTP/1.1 {status}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Cache-Control: no-cache, no-store\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(headers.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await
}

async fn write_empty_response(stream: &mut TcpStream, status: &str) -> std::io::Result<()> {
    let response = format!(
        "HTTP/1.1 {status}\r\n\
         Content-Length: 0\r\n\
         Cache-Control: no-cache, no-store\r\n\
         Connection: close\r\n\r\n"
    );
    stream.write_all(response.as_bytes()).await?;
    stream.flush().await
}

async fn handle_sse(
    stream: TcpStream,
    state: Arc<SharedState>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let (mut reader, mut writer) = stream.into_split();

    let headers = "HTTP/1.1 200 OK\r\n\
                   Content-Type: text/event-stream\r\n\
                   Cache-Control: no-cache, no-store\r\n\
                   Connection: keep-alive\r\n\
                   X-Accel-Buffering: no\r\n\r\n";
    if writer.write_all(headers.as_bytes()).await.is_err() || writer.flush().await.is_err() {
        return;
    }

    // subscribe before reading `latest_event` so no event is missed between
    // the snapshot and the live stream.
    let mut events_rx = state.events_tx.subscribe();
    state.on_sse_connected();

    let latest = state.latest_event.lock().await.clone();
    if let Some(event) = latest
        && let Ok(frame) = event.to_sse_frame()
        && (writer.write_all(frame.as_bytes()).await.is_err() || writer.flush().await.is_err())
    {
        state.on_sse_disconnected();
        return;
    }

    let mut keepalive = tokio::time::interval(SSE_KEEPALIVE_INTERVAL);
    keepalive.tick().await;
    let mut read_buf = [0u8; 64];

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
            }
            read = reader.read(&mut read_buf) => {
                match read {
                    Ok(0) | Err(_) => break,
                    Ok(_) => {}
                }
            }
            received = events_rx.recv() => {
                match received {
                    Ok(event) => {
                        if let Ok(frame) = event.to_sse_frame()
                            && (writer.write_all(frame.as_bytes()).await.is_err()
                                || writer.flush().await.is_err())
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if let Some(event) = state.latest_event.lock().await.clone()
                            && let Ok(frame) = event.to_sse_frame()
                            && (writer.write_all(frame.as_bytes()).await.is_err()
                                || writer.flush().await.is_err())
                        {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            _ = keepalive.tick() => {
                if writer.write_all(b": keepalive\n\n").await.is_err()
                    || writer.flush().await.is_err()
                {
                    break;
                }
            }
        }
    }

    state.on_sse_disconnected();
}

const LOGIN_PAGE_HTML: &str = r#"<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>vosh — WhatsApp Login</title>
  <style>
    :root {
      color-scheme: light dark;
      --bg: #0b0f14;
      --card: #111821;
      --border: rgba(255, 255, 255, 0.08);
      --text: #f3f4f6;
      --muted: #9ca3af;
      --accent: #25d366;
      --danger: #f87171;
    }
    @media (prefers-color-scheme: light) {
      :root {
        --bg: #f3f5f8;
        --card: #ffffff;
        --border: rgba(15, 23, 42, 0.09);
        --text: #111827;
        --muted: #6b7280;
        --accent: #16a34a;
        --danger: #dc2626;
      }
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      min-height: 100vh;
      display: grid;
      place-items: center;
      padding: 24px;
      background: var(--bg);
      color: var(--text);
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
    }
    .card {
      width: 100%;
      max-width: 420px;
      background: var(--card);
      border: 1px solid var(--border);
      border-radius: 18px;
      padding: 32px 28px;
      text-align: center;
      box-shadow: 0 20px 50px rgba(0, 0, 0, 0.25);
    }
    .badge {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      font-size: 12px;
      font-weight: 600;
      letter-spacing: 0.06em;
      text-transform: uppercase;
      color: var(--accent);
      margin-bottom: 10px;
    }
    .dot {
      width: 8px;
      height: 8px;
      border-radius: 999px;
      background: var(--accent);
    }
    h1 {
      margin: 0 0 8px;
      font-size: 22px;
      font-weight: 650;
      letter-spacing: -0.02em;
    }
    .subtitle {
      margin: 0 0 24px;
      font-size: 14px;
      color: var(--muted);
      line-height: 1.5;
    }
    .qr-frame {
      width: 304px;
      height: 304px;
      margin: 0 auto 20px;
      border-radius: 14px;
      background: #ffffff;
      padding: 12px;
      display: grid;
      place-items: center;
      border: 1px solid rgba(0, 0, 0, 0.08);
    }
    .qr-frame svg {
      width: 100%;
      height: 100%;
      display: block;
    }
    .spinner {
      width: 36px;
      height: 36px;
      border: 3px solid rgba(17, 24, 39, 0.15);
      border-top-color: #16a34a;
      border-radius: 50%;
      animation: spin 0.8s linear infinite;
    }
    @keyframes spin {
      to { transform: rotate(360deg); }
    }
    .status {
      font-size: 13px;
      color: var(--muted);
      min-height: 20px;
      margin-bottom: 20px;
    }
    .status.success { color: var(--accent); font-weight: 600; }
    .status.error { color: var(--danger); font-weight: 600; }
    ol {
      margin: 0;
      padding: 16px 0 0 20px;
      border-top: 1px solid var(--border);
      text-align: left;
      font-size: 13px;
      color: var(--muted);
      line-height: 1.7;
    }
    ol strong { color: var(--text); font-weight: 600; }
    .check {
      width: 56px;
      height: 56px;
      border-radius: 50%;
      background: rgba(37, 211, 102, 0.14);
      color: #16a34a;
      display: grid;
      place-items: center;
      font-size: 28px;
      font-weight: 700;
    }
  </style>
</head>
<body>
  <main class="card">
    <div class="badge"><span class="dot"></span> vosh</div>
    <h1 id="title">Link WhatsApp</h1>
    <p class="subtitle" id="subtitle">Scan the QR code below with WhatsApp on your phone. Closing this page cancels login.</p>
    <div class="qr-frame" id="qr-frame">
      <div class="spinner" aria-label="Loading QR code"></div>
    </div>
    <div class="status" id="status">Connecting to WhatsApp…</div>
    <ol id="steps">
      <li>Open <strong>WhatsApp</strong> on your phone</li>
      <li>Go to <strong>Settings → Linked Devices</strong></li>
      <li>Tap <strong>Link a Device</strong> and scan this QR code</li>
    </ol>
  </main>

  <script>
    (() => {
      const qrFrame = document.getElementById("qr-frame");
      const statusEl = document.getElementById("status");
      const titleEl = document.getElementById("title");
      const subtitleEl = document.getElementById("subtitle");
      const stepsEl = document.getElementById("steps");

      let finished = false;
      let countdownTimer = null;
      let expiresAt = 0;

      const eventSource = new EventSource("/events");

      function stopCountdown() {
        if (countdownTimer !== null) {
          clearInterval(countdownTimer);
          countdownTimer = null;
        }
      }

      function updateCountdown() {
        const remaining = Math.max(0, Math.ceil((expiresAt - Date.now()) / 1000));
        statusEl.className = "status";
        statusEl.textContent = remaining > 0
          ? `QR code refreshes in ${remaining}s`
          : "Refreshing QR code…";
      }

      eventSource.addEventListener("qr", (event) => {
        const data = JSON.parse(event.data);
        qrFrame.innerHTML = data.svg;
        expiresAt = Date.now() + (data.timeout_secs || 20) * 1000;
        stopCountdown();
        updateCountdown();
        countdownTimer = setInterval(updateCountdown, 1000);
      });

      eventSource.addEventListener("pairing", (event) => {
        stopCountdown();
        const data = JSON.parse(event.data);
        qrFrame.innerHTML = '<div class="spinner" aria-label="Finishing login"></div>';
        statusEl.className = "status success";
        statusEl.textContent = data.account
          ? `QR scanned (${data.account}) — finishing sign-in…`
          : "QR scanned — finishing sign-in…";
      });

      eventSource.addEventListener("authenticated", (event) => {
        finished = true;
        stopCountdown();
        eventSource.close();

        const data = JSON.parse(event.data);
        titleEl.textContent = "WhatsApp Connected";
        subtitleEl.textContent = data.account
          ? `Signed in as ${data.account}. You can close this tab.`
          : "Your WhatsApp session is saved. You can close this tab.";
        qrFrame.innerHTML = '<div class="check" aria-hidden="true">✓</div>';
        statusEl.className = "status success";
        statusEl.textContent = "Authentication complete — closing window…";
        stepsEl.style.display = "none";

        try {
          navigator.sendBeacon("/done");
        } catch (_) {}

        setTimeout(() => {
          try {
            window.open("", "_self");
            window.close();
          } catch (_) {}
        }, 120);
      });

      eventSource.addEventListener("wa_error", (event) => {
        finished = true;
        stopCountdown();
        eventSource.close();
        const data = JSON.parse(event.data);
        titleEl.textContent = "Login Failed";
        subtitleEl.textContent = "You can close this tab and try again from the CLI.";
        qrFrame.innerHTML = "";
        statusEl.className = "status error";
        statusEl.textContent = data.message || "WhatsApp login failed.";
        stepsEl.style.display = "none";
      });

      eventSource.addEventListener("cancelled", () => {
        finished = true;
        stopCountdown();
        eventSource.close();
        titleEl.textContent = "Login Cancelled";
        subtitleEl.textContent = "The CLI stopped the login session. You can close this tab.";
        qrFrame.innerHTML = "";
        statusEl.className = "status";
        statusEl.textContent = "Cancelled";
        stepsEl.style.display = "none";
      });

      function notifyClose() {
        if (finished) return;
        finished = true;
        stopCountdown();
        eventSource.close();
        try {
          navigator.sendBeacon("/closed");
        } catch (_) {}
      }

      window.addEventListener("pagehide", notifyClose);
      window.addEventListener("beforeunload", notifyClose);
    })();
  </script>
</body>
</html>
"#;

#[cfg(test)]
mod tests {
    use super::*;

    async fn http_request(port: u16, request: &str) -> String {
        let mut stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .expect("should connect to local server");
        stream
            .write_all(request.as_bytes())
            .await
            .expect("should send request");
        stream.flush().await.expect("should flush request");

        let mut response = Vec::new();
        stream
            .read_to_end(&mut response)
            .await
            .expect("should read response");
        String::from_utf8_lossy(&response).into_owned()
    }

    async fn read_sse_until(stream: &mut TcpStream, needle: &str) -> String {
        let mut collected = String::new();
        let mut buf = [0u8; 4096];
        tokio::time::timeout(Duration::from_secs(2), async {
            while !collected.contains(needle) {
                let n = stream
                    .read(&mut buf)
                    .await
                    .expect("SSE read should succeed");
                assert!(n > 0, "SSE stream closed before receiving {needle:?}");
                collected.push_str(&String::from_utf8_lossy(&buf[..n]));
            }
        })
        .await
        .expect("timed out waiting for SSE payload");
        collected
    }

    #[test]
    fn renders_clean_inline_svg_qr_code() {
        let svg = render_qr_svg("2@test-ref,noise,identity,secret,1").unwrap();
        assert!(svg.starts_with("<svg"), "expected inline <svg>, got: {svg}");
        assert!(svg.trim_end().ends_with("</svg>"));
    }

    #[tokio::test]
    async fn binds_a_five_digit_port_and_serves_login_html() {
        let server = QrServer::start_with_close_grace(Duration::from_millis(60))
            .await
            .unwrap();
        assert!(
            (MIN_FIVE_DIGIT_PORT..=MAX_FIVE_DIGIT_PORT).contains(&server.port),
            "port {} must be a 5-digit number",
            server.port
        );

        let response = http_request(
            server.port,
            "GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
        )
        .await;
        assert!(response.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(response.contains("text/html"));
        assert!(response.contains("new EventSource(\"/events\")"));
        assert!(response.contains("window.close()"));

        server.shutdown().await;
    }

    #[tokio::test]
    async fn streams_cached_and_rotated_qr_events_and_closes_on_authenticated() {
        let server = QrServer::start_with_close_grace(Duration::from_millis(60))
            .await
            .unwrap();

        // publish before SSE connects to verify late-join snapshot delivery.
        let publisher = server.publisher();
        publisher
            .publish_qr("2@first-ref,noise,identity,secret,1", 60)
            .await
            .unwrap();

        let mut sse = TcpStream::connect(("127.0.0.1", server.port))
            .await
            .unwrap();
        sse.write_all(b"GET /events HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();

        let initial = read_sse_until(&mut sse, "\n\n").await;
        assert!(initial.contains("HTTP/1.1 200 OK"));
        let first_qr = if initial.contains("event: qr") {
            initial
        } else {
            read_sse_until(&mut sse, "event: qr").await
        };
        assert!(first_qr.contains("event: qr"));

        // rotate QR while connected.
        publisher
            .publish_qr("2@second-ref,noise,identity,secret,1", 20)
            .await
            .unwrap();
        let rotated = read_sse_until(&mut sse, "\"timeout_secs\":20").await;
        assert!(rotated.contains("<svg"));

        // publish authenticated while browser acknowledges via POST /done.
        let port = server.port;
        let ack_task = tokio::spawn(async move {
            let auth_event = read_sse_until(&mut sse, "event: authenticated").await;
            assert!(auth_event.contains("+15551234567"));
            let ack = http_request(
                port,
                "POST /done HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\n\r\n",
            )
            .await;
            assert!(ack.starts_with("HTTP/1.1 204 No Content"));
        });

        server
            .publish_authenticated("+15551234567".to_string())
            .await;
        ack_task.await.unwrap();

        let port = server.port;
        server.shutdown().await;

        assert!(
            TcpStream::connect(("127.0.0.1", port)).await.is_err(),
            "server should stop accepting connections after shutdown"
        );
    }

    #[tokio::test]
    async fn detects_browser_page_close_and_ignores_quick_reload() {
        let mut server = QrServer::start_with_close_grace(Duration::from_millis(80))
            .await
            .unwrap();

        // connect first SSE client, then drop it and immediately reconnect (reload).
        let mut first = TcpStream::connect(("127.0.0.1", server.port))
            .await
            .unwrap();
        first
            .write_all(b"GET /events HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        let _ = read_sse_until(&mut first, "\r\n\r\n").await;
        drop(first);

        let mut reloaded = TcpStream::connect(("127.0.0.1", server.port))
            .await
            .unwrap();
        reloaded
            .write_all(b"GET /events HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        let _ = read_sse_until(&mut reloaded, "\r\n\r\n").await;

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(
            !*server.page_closed_rx.borrow(),
            "quick page reload must not trigger page-closed exit"
        );

        // now close the page permanently.
        drop(reloaded);
        let closed_resp = http_request(
            server.port,
            "POST /closed HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\n\r\n",
        )
        .await;
        assert!(closed_resp.starts_with("HTTP/1.1 204 No Content"));

        tokio::time::timeout(Duration::from_secs(2), server.wait_for_page_closed())
            .await
            .expect("closing the browser page should signal wait_for_page_closed");

        server.shutdown().await;
    }

    #[tokio::test]
    async fn closing_page_after_qr_scan_does_not_cancel_in_progress_pairing() {
        let server = QrServer::start_with_close_grace(Duration::from_millis(60))
            .await
            .unwrap();
        let publisher = server.publisher();

        let mut sse = TcpStream::connect(("127.0.0.1", server.port))
            .await
            .unwrap();
        sse.write_all(b"GET /events HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n")
            .await
            .unwrap();
        let _ = read_sse_until(&mut sse, "\r\n\r\n").await;

        publisher
            .publish_pairing(Some("+15551234567".to_string()))
            .await;
        let _ = read_sse_until(&mut sse, "event: pairing").await;

        drop(sse);
        let _ = http_request(
            server.port,
            "POST /closed HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 0\r\n\r\n",
        )
        .await;

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(
            !*server.page_closed_rx.borrow(),
            "closing the tab after PairSuccess must not abort login completion"
        );

        server.shutdown().await;
    }
}
