//! Server-side account browser layer (CDP Chromium).
//!
//! Desktop builds host one native webview per account; the browser build hosts
//! that view on the VPS: one Chromium profile per account (user-data-dir under
//! `<data_dir>/browser-profiles/<uuid>`), driven over the Chrome DevTools
//! Protocol. This module owns the account-browser lifecycle and feeds the same
//! `MobileSessionEvent` stream the Android/iOS plugin uses:
//! `PageCommitVisible`, `IdentityDetected`, `SessionFailed`, `ActivityClosed`.
//!
//! Browsers stay warm after switching away (like the desktop warm pool) up to
//! `MAAM_WARM_MAX` (default 2) processes; the least recently used one is
//! reaped. The page is streamed to the browser UI as JPEG frames over the event
//! websocket (`maam-frame`) and accepts mouse/keyboard input back.

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tauri::ipc::{Channel, InvokeResponseBody};
use tauri::{AppHandle, Manager};
use tokio::sync::{mpsc, oneshot};

use crate::server_mobile::{emit_session_event, MobileSessionEvent, OpenMobileAccountPayload};

// ---------------------------------------------------------------------------
// event channel (MobileSessionEvent sink)
// ---------------------------------------------------------------------------

static EVENT_CHANNEL: OnceLock<Mutex<Option<Channel<Value>>>> = OnceLock::new();

fn channel_slot() -> &'static Mutex<Option<Channel<Value>>> {
  EVENT_CHANNEL.get_or_init(|| Mutex::new(None))
}

pub fn set_event_channel(ch: Channel<Value>) {
  *channel_slot().lock().unwrap_or_else(|e| e.into_inner()) = Some(ch);
}

pub fn send_event_json(raw: String) {
  if let Some(ch) = channel_slot()
    .lock()
    .unwrap_or_else(|e| e.into_inner())
    .clone()
  {
    let _ = ch.send(InvokeResponseBody::Json(raw));
  }
}

pub fn emit_event(evt: &MobileSessionEvent) {
  if let Ok(json) = serde_json::to_string(evt) {
    send_event_json(json);
  }
}

pub fn broadcast_open_url(app: &AppHandle, url: &str) {
  app.broadcast_event("maam-open-url", json!({ "url": url }));
}

// ---------------------------------------------------------------------------
// minimal CDP client (JSON-RPC over websocket)
// ---------------------------------------------------------------------------

pub struct Cdp {
  out_tx: mpsc::UnboundedSender<String>,
  pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>>,
  next_id: AtomicU64,
}

impl Cdp {
  /// Connect to a page/browser websocket. All non-response messages are pushed
  /// into `events`.
  async fn connect(
    ws_url: &str,
    events: mpsc::UnboundedSender<Value>,
  ) -> Result<Arc<Cdp>, String> {
    let (stream, _resp) = tokio_tungstenite::connect_async(ws_url)
      .await
      .map_err(|e| format!("连接浏览器 CDP 失败: {e}"))?;
    let (mut sink, mut source) = stream.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();
    let pending: Arc<Mutex<HashMap<u64, oneshot::Sender<Result<Value, String>>>>> =
      Arc::new(Mutex::new(HashMap::new()));

    let pending_writer = Arc::clone(&pending);
    tokio::spawn(async move {
      while let Some(msg) = out_rx.recv().await {
        if sink
          .send(tokio_tungstenite::tungstenite::Message::Text(msg.into()))
          .await
          .is_err()
        {
          break;
        }
      }
      let mut map = pending_writer.lock().unwrap_or_else(|e| e.into_inner());
      for (_, tx) in map.drain() {
        let _ = tx.send(Err("浏览器连接已断开".to_string()));
      }
    });

    let pending_reader = Arc::clone(&pending);
    tokio::spawn(async move {
      while let Some(Ok(msg)) = source.next().await {
        let text = match msg {
          tokio_tungstenite::tungstenite::Message::Text(t) => t.to_string(),
          tokio_tungstenite::tungstenite::Message::Close(_) => break,
          _ => continue,
        };
        let Ok(val) = serde_json::from_str::<Value>(&text) else {
          continue;
        };
        if let Some(id) = val.get("id").and_then(|v| v.as_u64()) {
          let tx = pending_reader
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id);
          if let Some(tx) = tx {
            if let Some(err) = val.get("error") {
              let _ = tx.send(Err(format!("CDP 错误: {err}")));
            } else {
              let _ = tx.send(Ok(val.get("result").cloned().unwrap_or(Value::Null)));
            }
          }
        } else if val.get("method").is_some() {
          let _ = events.send(val);
        }
      }
      let mut map = pending_reader.lock().unwrap_or_else(|e| e.into_inner());
      for (_, tx) in map.drain() {
        let _ = tx.send(Err("浏览器连接已关闭".to_string()));
      }
    });

    Ok(Arc::new(Cdp {
      out_tx,
      pending,
      next_id: AtomicU64::new(1),
    }))
  }

  pub async fn call(&self, method: &str, params: Value) -> Result<Value, String> {
    let id = self.next_id.fetch_add(1, Ordering::SeqCst);
    let (tx, rx) = oneshot::channel();
    self
      .pending
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .insert(id, tx);
    let payload = json!({ "id": id, "method": method, "params": params }).to_string();
    if self.out_tx.send(payload).is_err() {
      return Err("浏览器连接已断开".to_string());
    }
    match tokio::time::timeout(Duration::from_secs(20), rx).await {
      Ok(Ok(res)) => res,
      Ok(Err(_)) => Err("浏览器 CDP 调用被取消".to_string()),
      Err(_) => {
        self
          .pending
          .lock()
          .unwrap_or_else(|e| e.into_inner())
          .remove(&id);
        Err(format!("CDP 调用超时: {method}"))
      }
    }
  }

  pub async fn eval(&self, expression: &str) -> Result<Value, String> {
    let res = self
      .call(
        "Runtime.evaluate",
        json!({
          "expression": expression,
          "returnByValue": true,
          "awaitPromise": true,
          "userGesture": true,
        }),
      )
      .await?;
    if let Some(exc) = res
      .get("exceptionDetails")
      .and_then(|v| v.get("text"))
      .and_then(|v| v.as_str())
    {
      return Err(format!("页面脚本异常: {exc}"));
    }
    Ok(
      res
        .get("result")
        .and_then(|r| r.get("value"))
        .cloned()
        .unwrap_or(Value::Null),
    )
  }
}

// ---------------------------------------------------------------------------
// state
// ---------------------------------------------------------------------------

struct BrowserProc {
  child: Child,
  port: u16,
  proxy: Option<String>,
}

struct AccountSession {
  uuid: String,
  provider_id: String,
  port: u16,
  page_ws: String,
  switch_seq: AtomicU64,
  view_instance_id: AtomicU64,
  cdp: Arc<Cdp>,
  url: Mutex<String>,
  entry_url: Mutex<String>,
  last_used: AtomicU64,
  /// Evicted / deleted: pump & probe loops exit.
  stopped: AtomicBool,
  /// last screencast viewport size (deviceWidth, deviceHeight)
  viewport: Mutex<(u32, u32)>,
  /// download guid -> suggested filename (from Browser.downloadWillBegin)
  downloads: Mutex<HashMap<String, String>>,
}

struct BrowserState {
  procs: HashMap<String, BrowserProc>,
  sessions: HashMap<String, Arc<AccountSession>>,
  active_uuid: Option<String>,
}

static BROWSER: OnceLock<Mutex<BrowserState>> = OnceLock::new();

fn state() -> &'static Mutex<BrowserState> {
  BROWSER.get_or_init(|| {
    Mutex::new(BrowserState {
      procs: HashMap::new(),
      sessions: HashMap::new(),
      active_uuid: None,
    })
  })
}

// ---------------------------------------------------------------------------
// frame streaming gate: only stream while a viewer is connected & visible
// ---------------------------------------------------------------------------

static VIEWERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
static STREAM_VISIBLE: AtomicBool = AtomicBool::new(true);

pub fn on_ws_opened() {
  let n = VIEWERS.fetch_add(1, Ordering::SeqCst) + 1;
  if n == 1 && STREAM_VISIBLE.load(Ordering::SeqCst) {
    if let Some(sess) = active_session() {
      start_screencast(&sess);
    }
  }
}

pub fn on_ws_closed() {
  let prev = VIEWERS.fetch_sub(1, Ordering::SeqCst);
  if prev <= 1 {
    if let Some(sess) = active_session() {
      stop_screencast(&sess);
    }
  }
}

fn maybe_start_screencast(sess: &AccountSession) {
  if VIEWERS.load(Ordering::SeqCst) > 0 && STREAM_VISIBLE.load(Ordering::SeqCst) {
    start_screencast(sess);
  }
}

fn data_dir(app: &AppHandle) -> PathBuf {
  app
    .path()
    .app_data_dir()
    .unwrap_or_else(|_| PathBuf::from("maam-data"))
}

fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_millis() as u64)
    .unwrap_or(0)
}

fn warm_max() -> usize {
  std::env::var("MAAM_WARM_MAX")
    .ok()
    .and_then(|v| v.trim().parse::<usize>().ok())
    .filter(|n| *n >= 1)
    .unwrap_or(2)
}

fn chrome_binary() -> Result<String, String> {
  if let Ok(p) = std::env::var("MAAM_CHROME_BIN") {
    if !p.trim().is_empty() && std::path::Path::new(&p).exists() {
      return Ok(p);
    }
  }
  let candidates = [
    "/opt/kernels/fp150/chrome",
    "/root/.hermes/tools/chromium-1208/chrome-linux64/chrome",
    "/usr/bin/chromium",
    "/usr/bin/chromium-browser",
    "/usr/bin/google-chrome",
  ];
  for c in candidates {
    if std::path::Path::new(c).exists() {
      return Ok(c.to_string());
    }
  }
  Err("未找到 Chromium 可执行文件（可用 MAAM_CHROME_BIN 指定）".to_string())
}

fn pick_free_port() -> u16 {
  std::net::TcpListener::bind(("127.0.0.1", 0))
    .and_then(|l| l.local_addr())
    .map(|a| a.port())
    .unwrap_or(0)
}

async fn get_json(url: String) -> Result<Value, String> {
  let client = crate::platform::new_reqwest_client_builder_insecure_http1()
    .timeout(Duration::from_secs(3))
    .build()
    .map_err(|e| e.to_string())?;
  let resp = client.get(&url).send().await.map_err(|e| e.to_string())?;
  resp.json::<Value>().await.map_err(|e| e.to_string())
}

fn profile_dir(app: &AppHandle, uuid: &str) -> PathBuf {
  data_dir(app).join("browser-profiles").join(uuid)
}

fn downloads_dir(app: &AppHandle, uuid: &str) -> PathBuf {
  data_dir(app).join("downloads").join(uuid)
}

/// Kill any leftover Chromium still holding this profile directory (e.g. from a
/// previous server process that was restarted).
fn kill_stale_profile_chrome(dir: &std::path::Path) {
  let needle = format!("--user-data-dir={}", dir.display());
  let Ok(entries) = std::fs::read_dir("/proc") else {
    return;
  };
  let mut killed = false;
  for e in entries.flatten() {
    let name = e.file_name();
    let name_s = name.to_string_lossy();
    if !name_s.chars().all(|c| c.is_ascii_digit()) {
      continue;
    }
    let pid: i32 = match name_s.parse() {
      Ok(p) if p > 1 => p,
      _ => continue,
    };
    let Ok(cmd) = std::fs::read(e.path().join("cmdline")) else {
      continue;
    };
    let cmd = String::from_utf8_lossy(&cmd);
    if cmd.contains(&needle) && !cmd.contains("--type=") {
      unsafe {
        libc::kill(pid, libc::SIGKILL);
      }
      killed = true;
    }
  }
  if killed {
    std::thread::sleep(Duration::from_millis(400));
  }
}

/// Kill Chromium processes left over from a previous server run (they still
/// hold our profile directories). Called once at server start-up.
pub fn reap_orphan_browsers(app: &AppHandle) {
  let root = data_dir(app).join("browser-profiles");
  let needle = format!("--user-data-dir={}", root.display());
  let my_pid = std::process::id() as i32;
  let Ok(entries) = std::fs::read_dir("/proc") else {
    return;
  };
  for e in entries.flatten() {
    let name = e.file_name();
    let name_s = name.to_string_lossy();
    if !name_s.chars().all(|c| c.is_ascii_digit()) {
      continue;
    }
    let pid: i32 = match name_s.parse() {
      Ok(p) if p > 1 && p != my_pid => p,
      _ => continue,
    };
    let Ok(cmd) = std::fs::read(e.path().join("cmdline")) else {
      continue;
    };
    let cmd = String::from_utf8_lossy(&cmd);
    if cmd.contains(&needle) && !cmd.contains("--type=") {
      unsafe {
        libc::kill(pid, libc::SIGKILL);
      }
    }
  }
}

fn kill_proc(uuid: &str) {
  let mut guard = state().lock().unwrap_or_else(|e| e.into_inner());
  if let Some(sess) = guard.sessions.remove(uuid) {
    sess.stopped.store(true, Ordering::SeqCst);
  }
  if let Some(mut proc) = guard.procs.remove(uuid) {
    let _ = proc.child.kill();
    let _ = proc.child.wait();
  }
  if guard.active_uuid.as_deref() == Some(uuid) {
    guard.active_uuid = None;
  }
}

fn ensure_proc(app: &AppHandle, uuid: &str, proxy: Option<&str>) -> Result<u16, String> {
  let mut guard = state().lock().unwrap_or_else(|e| e.into_inner());
  if let Some(proc) = guard.procs.get_mut(uuid) {
    let alive = matches!(proc.child.try_wait(), Ok(None));
    if alive && proc.proxy.as_deref() == proxy {
      return Ok(proc.port);
    }
    let _ = proc.child.kill();
    let _ = proc.child.wait();
    guard.procs.remove(uuid);
  }
  let binary = chrome_binary()?;
  let dir = profile_dir(app, uuid);
  std::fs::create_dir_all(&dir).map_err(|e| format!("创建账号浏览器目录失败: {e}"))?;
  kill_stale_profile_chrome(&dir);
  let port = pick_free_port();
  if port == 0 {
    return Err("无法分配调试端口".to_string());
  }
  let headless = std::env::var("MAAM_CHROME_HEADLESS")
    .map(|v| v != "0")
    .unwrap_or_else(|_| std::env::var("DISPLAY").is_err());
  let log_path = dir.join("browser.log");
  let log = std::fs::OpenOptions::new()
    .create(true)
    .append(true)
    .open(&log_path)
    .ok();
  let stderr = log
    .as_ref()
    .and_then(|f| f.try_clone().ok())
    .map(Stdio::from)
    .unwrap_or_else(Stdio::null);
  let stdout = log
    .as_ref()
    .and_then(|f| f.try_clone().ok())
    .map(Stdio::from)
    .unwrap_or_else(Stdio::null);

  let mut args: Vec<String> = vec![
    "--no-sandbox".into(),
    "--disable-dev-shm-usage".into(),
    "--use-gl=angle".into(),
    "--use-angle=swiftshader".into(),
    "--disable-gpu".into(),
    "--enable-unsafe-swiftshader".into(),
    "--disable-background-timer-throttling".into(),
    "--disable-renderer-backgrounding".into(),
    "--disable-backgrounding-occluded-windows".into(),
    "--disable-features=Translate,BackForwardCache,MediaRouter".into(),
    "--no-first-run".into(),
    "--no-default-browser-check".into(),
    "--password-store=basic".into(),
    format!("--user-data-dir={}", dir.display()),
    format!("--remote-debugging-port={port}"),
    "--remote-allow-origins=*".into(),
    "--window-size=1440,900".into(),
    "--window-position=0,0".into(),
    "about:blank".into(),
  ];
  if headless {
    args.insert(0, "--headless=new".into());
  }
  if let Some(proxy) = proxy {
    if !proxy.trim().is_empty() {
      args.insert(0, "--proxy-bypass-list=localhost;127.0.0.1".into());
      args.insert(0, format!("--proxy-server={proxy}"));
    }
  }
  let child = Command::new(&binary)
    .args(&args)
    .stdin(Stdio::null())
    .stdout(stdout)
    .stderr(stderr)
    .spawn()
    .map_err(|e| format!("启动 Chromium 失败: {e}"))?;
  guard.procs.insert(
    uuid.to_string(),
    BrowserProc {
      child,
      port,
      proxy: proxy.map(|s| s.to_string()),
    },
  );
  Ok(port)
}

const SAME_PAGE_OPEN_JS: &str = r#"(() => {
  try {
    const origOpen = window.open;
    window.open = function (url) {
      try {
        if (url) { window.location.href = String(url); return null; }
      } catch (e) {}
      return origOpen ? origOpen.call(window, '', '_blank') : null;
    };
    document.addEventListener('click', function (e) {
      try {
        const a = e.target && e.target.closest && e.target.closest('a[target="_blank"]');
        if (a && a.href) { e.preventDefault(); window.location.href = a.href; }
      } catch (err) {}
    }, true);
    document.addEventListener('submit', function (e) {
      try {
        const f = e.target;
        if (f && f.tagName === 'FORM' && (f.target === '_blank' || f.getAttribute('target') === '_blank')) {
          f.target = '_self';
        }
      } catch (err) {}
    }, true);
  } catch (e) {}
})();"#;

/// If the page managed to spawn real extra tabs/popups (window.open from a
/// frame, target=_blank on dynamically created links...), adopt the first one
/// into the main page and close the rest so the single streamed page stays in
/// sync with what the user sees.
async fn sweep_extra_tabs(sess: &Arc<AccountSession>) {
  let Ok(list) = get_json(format!("http://127.0.0.1:{}/json/list", sess.port)).await else {
    return;
  };
  let Some(arr) = list.as_array() else {
    return;
  };
  let mut adopted = false;
  for t in arr {
    if t.get("type").and_then(|v| v.as_str()) != Some("page") {
      continue;
    }
    let ws = t.get("webSocketDebuggerUrl").and_then(|v| v.as_str()).unwrap_or("");
    if ws == sess.page_ws {
      continue;
    }
    let url = t.get("url").and_then(|v| v.as_str()).unwrap_or("");
    let id = t.get("id").and_then(|v| v.as_str()).unwrap_or("");
    if !adopted && (url.starts_with("http://") || url.starts_with("https://")) && url != "about:blank" {
      adopted = true;
      let _ = sess.cdp.call("Page.navigate", json!({ "url": url })).await;
    }
    if !id.is_empty() {
      if let Ok(client) = crate::platform::new_reqwest_client_builder_insecure_http1()
        .timeout(Duration::from_secs(3))
        .build()
      {
        let _ = client
          .get(format!("http://127.0.0.1:{}/json/close/{id}", sess.port))
          .send()
          .await;
      }
    }
  }
}

// ---------------------------------------------------------------------------
// identity probe
// ---------------------------------------------------------------------------

struct ProbeResult {
  auth: bool,
  logged_out: bool,
  email: String,
  typed: String,
  display_name: String,
  avatar: String,
  quota_text: String,
  quota_pct: Option<u8>,
  quota_detail: Option<Value>,
}

fn parse_probe(raw: &str) -> Option<ProbeResult> {
  let v: Value = serde_json::from_str(raw).ok()?;
  let s = |k: &str| {
    v.get(k)
      .and_then(|x| x.as_str())
      .unwrap_or("")
      .trim()
      .to_string()
  };
  Some(ProbeResult {
    auth: v.get("auth").and_then(|x| x.as_bool()).unwrap_or(false),
    logged_out: v.get("loggedOut").and_then(|x| x.as_bool()).unwrap_or(false),
    email: s("email"),
    typed: s("typed"),
    display_name: s("displayName"),
    avatar: s("avatar"),
    quota_text: s("quotaText"),
    quota_pct: v.get("quotaPct").and_then(|x| x.as_u64()).map(|n| n.min(100) as u8),
    quota_detail: v.get("quotaDetail").filter(|x| !x.is_null()).cloned(),
  })
}

// ---------------------------------------------------------------------------
// session helpers
// ---------------------------------------------------------------------------

fn stop_screencast(sess: &AccountSession) {
  let cdp = Arc::clone(&sess.cdp);
  tokio::spawn(async move {
    let _ = cdp.call("Page.stopScreencast", json!({})).await;
  });
}

fn start_screencast(sess: &AccountSession) {
  let cdp = Arc::clone(&sess.cdp);
  tokio::spawn(async move {
    let _ = cdp
      .call(
        "Page.startScreencast",
        json!({ "format": "jpeg", "quality": 60, "maxWidth": 1440, "maxHeight": 900, "everyNthFrame": 2 }),
      )
      .await;
  });
}

fn active_session() -> Option<Arc<AccountSession>> {
  let guard = state().lock().unwrap_or_else(|e| e.into_inner());
  guard
    .active_uuid
    .as_ref()
    .and_then(|u| guard.sessions.get(u).cloned())
}

fn session_by_uuid(uuid: &str) -> Option<Arc<AccountSession>> {
  let guard = state().lock().unwrap_or_else(|e| e.into_inner());
  guard.sessions.get(uuid).cloned()
}

fn evict_warm_sessions(keep_uuid: &str) {
  let max = warm_max();
  let mut guard = state().lock().unwrap_or_else(|e| e.into_inner());
  loop {
    if guard.sessions.len() <= max {
      break;
    }
    let victim = guard
      .sessions
      .iter()
      .filter(|(k, _)| k.as_str() != keep_uuid && Some(k.as_str()) != guard.active_uuid.as_deref())
      .min_by_key(|(_, s)| s.last_used.load(Ordering::SeqCst))
      .map(|(k, _)| k.clone());
    let Some(v) = victim else {
      break;
    };
    if let Some(sess) = guard.sessions.remove(&v) {
      sess.stopped.store(true, Ordering::SeqCst);
    }
    if let Some(mut proc) = guard.procs.remove(&v) {
      let _ = proc.child.kill();
      let _ = proc.child.wait();
    }
  }
}

fn emit_session_failed(switch_seq: u64, view_instance_id: u64, reason: &str) {
  emit_session_event(&MobileSessionEvent::SessionFailed {
    switch_seq,
    view_instance_id,
    reason: reason.to_string(),
  });
}

// ---------------------------------------------------------------------------
// session open / close (with warm reuse)
// ---------------------------------------------------------------------------

pub async fn open_account_session(
  app: &AppHandle,
  payload: OpenMobileAccountPayload,
) -> Result<(), String> {
  let uuid = payload.uuid.clone();
  let proxy = payload.proxy_url.clone();

  // ---- warm reuse -------------------------------------------------------
  if let Some(sess) = session_by_uuid(&uuid) {
    let proc_alive = {
      let mut guard = state().lock().unwrap_or_else(|e| e.into_inner());
      match guard.procs.get_mut(&uuid) {
        Some(p) => {
          matches!(p.child.try_wait(), Ok(None)) && p.proxy.as_deref() == proxy.as_deref()
        }
        None => false,
      }
    };
    if proc_alive && !sess.stopped.load(Ordering::SeqCst) {
      // stop the previously visible session's frame stream
      let prev_active = {
        let mut guard = state().lock().unwrap_or_else(|e| e.into_inner());
        guard.active_uuid.replace(uuid.clone())
      };
      if let Some(prev) = prev_active {
        if prev != uuid {
          if let Some(ps) = session_by_uuid(&prev) {
            stop_screencast(&ps);
          }
        }
      }
      sess.switch_seq.store(payload.switch_seq, Ordering::SeqCst);
      sess.view_instance_id.store(payload.view_instance_id, Ordering::SeqCst);
      sess.last_used.store(now_ms(), Ordering::SeqCst);
      let existing_url = sess.url.lock().unwrap_or_else(|e| e.into_inner()).clone();
      let entry = payload.entry_url.trim().to_string();
      let entry_changed = entry != *sess.entry_url.lock().unwrap_or_else(|e| e.into_inner());
      if existing_url.is_empty() || entry_changed {
        if !entry.is_empty() {
          *sess.entry_url.lock().unwrap_or_else(|e| e.into_inner()) = entry.clone();
        }
        let url_to_open = if entry.is_empty() { "about:blank".to_string() } else { entry };
        if let Err(err) = sess
          .cdp
          .call("Page.navigate", json!({ "url": url_to_open }))
          .await
        {
          emit_session_failed(
            payload.switch_seq,
            payload.view_instance_id,
            &format!("打开账号页面失败: {err}"),
          );
          return Err(format!("打开账号页面失败: {err}"));
        }
      } else {
        // page is still loaded: tell the manager this session is committed
        emit_session_event(&MobileSessionEvent::PageCommitVisible {
          provider_id: payload.provider_id.clone(),
          uuid: uuid.clone(),
          switch_seq: payload.switch_seq,
          view_instance_id: payload.view_instance_id,
          url: existing_url,
        });
      }
      maybe_start_screencast(&sess);
      evict_warm_sessions(&uuid);
      return Ok(());
    }
    // stale warm session -> drop it and open fresh
    kill_proc(&uuid);
  }

  // ---- fresh open -------------------------------------------------------
  let app_c = app.clone();
  let uuid_c = uuid.clone();
  let proxy_c = proxy.clone();
  let port = tokio::task::spawn_blocking(move || ensure_proc(&app_c, &uuid_c, proxy_c.as_deref()))
    .await
    .map_err(|e| e.to_string())??;

  // wait for the devtools endpoint to come up
  let mut ready = false;
  for _ in 0..80 {
    if get_json(format!("http://127.0.0.1:{port}/json/version")).await.is_ok() {
      ready = true;
      break;
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
  }
  if !ready {
    return Err(format!("账号浏览器启动超时（端口 {port}）"));
  }

  // find an existing page target (browser process reused after a restart) or
  // create one
  let list = get_json(format!("http://127.0.0.1:{port}/json/list")).await?;
  let mut page_info: Option<(String, String)> = None; // (ws_url, current url)
  if let Some(arr) = list.as_array() {
    for t in arr {
      if t.get("type").and_then(|v| v.as_str()) == Some("page") {
        if let Some(ws) = t.get("webSocketDebuggerUrl").and_then(|v| v.as_str()) {
          let cur = t.get("url").and_then(|v| v.as_str()).unwrap_or("").to_string();
          page_info = Some((ws.to_string(), cur));
          break;
        }
      }
    }
  }
  let (page_ws, page_url) = match page_info {
    Some(v) => v,
    None => {
      let client = crate::platform::new_reqwest_client_builder_insecure_http1()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| e.to_string())?;
      let _ = client
        .put(format!("http://127.0.0.1:{port}/json/new?about:blank"))
        .send()
        .await;
      let list = get_json(format!("http://127.0.0.1:{port}/json/list")).await?;
      let found = list.as_array().and_then(|arr| {
        arr
          .iter()
          .find(|t| t.get("type").and_then(|v| v.as_str()) == Some("page"))
          .and_then(|t| {
            t.get("webSocketDebuggerUrl")
              .and_then(|v| v.as_str())
              .map(|ws| (ws.to_string(), String::new()))
          })
      });
      found.ok_or_else(|| "未能创建账号浏览器页面".to_string())?
    }
  };

  let (evt_tx, mut evt_rx) = mpsc::unbounded_channel::<Value>();
  let cdp = Cdp::connect(&page_ws, evt_tx).await?;
  cdp.call("Page.enable", json!({})).await?;
  cdp.call("Runtime.enable", json!({})).await?;
  let _ = cdp.call("Network.enable", json!({})).await;
  let _ = cdp.call("Page.bringToFront", json!({})).await;

  // downloads from inside the account page go to <data>/downloads/<uuid>
  let dl_dir = downloads_dir(app, &uuid);
  let _ = std::fs::create_dir_all(&dl_dir);
  let _ = cdp
    .call(
      "Browser.setDownloadBehavior",
      json!({
        "behavior": "allow",
        "downloadPath": dl_dir.to_string_lossy(),
        "eventsEnabled": true,
      }),
    )
    .await;

  // Seed the browser profile with cookies imported earlier (cookie jar).
  for c in crate::server_mobile::jar_cdp_set_cookies(app, &uuid) {
    let _ = cdp.call("Network.setCookie", c).await;
  }

  if let Some(tz) = payload.timezone.as_deref() {
    if !tz.trim().is_empty() {
      let _ = cdp
        .call("Emulation.setTimezoneOverride", json!({ "timezoneId": tz.trim() }))
        .await;
    }
  }
  // Keep popups / target=_blank inside the same page so OAuth flows and links
  // stay visible in the streamed view (like a mobile webview).
  let _ = cdp
    .call(
      "Page.addScriptToEvaluateOnNewDocument",
      json!({ "source": SAME_PAGE_OPEN_JS }),
    )
    .await;
  for script in [&payload.timezone_init_script, &payload.desktop_bridge_script] {
    if let Some(s) = script {
      if !s.trim().is_empty() {
        let _ = cdp
          .call(
            "Page.addScriptToEvaluateOnNewDocument",
            json!({ "source": s }),
          )
          .await;
      }
    }
  }

  let mut init_viewport = (0u32, 0u32);
  if let Ok(Value::String(dims)) = cdp.eval("JSON.stringify([innerWidth, innerHeight])").await {
    if let Ok(arr) = serde_json::from_str::<Vec<u32>>(&dims) {
      if arr.len() == 2 && arr[0] > 0 && arr[1] > 0 {
        init_viewport = (arr[0], arr[1]);
      }
    }
  }

  let page_is_real = page_url.starts_with("http://") || page_url.starts_with("https://");
  let session = Arc::new(AccountSession {
    uuid: uuid.clone(),
    provider_id: payload.provider_id.clone(),
    port,
    page_ws: page_ws.clone(),
    switch_seq: AtomicU64::new(payload.switch_seq),
    view_instance_id: AtomicU64::new(payload.view_instance_id),
    cdp: Arc::clone(&cdp),
    url: Mutex::new(if page_is_real { page_url.clone() } else { String::new() }),
    entry_url: Mutex::new(payload.entry_url.trim().to_string()),
    last_used: AtomicU64::new(now_ms()),
    stopped: AtomicBool::new(false),
    viewport: Mutex::new(init_viewport),
    downloads: Mutex::new(HashMap::new()),
  });

  {
    let mut guard = state().lock().unwrap_or_else(|e| e.into_inner());
    let prev = guard.active_uuid.replace(uuid.clone());
    if let Some(prev) = prev {
      if prev != uuid {
        if let Some(ps) = guard.sessions.get(&prev).cloned() {
          stop_screencast(&ps);
        }
      }
    }
    guard.sessions.insert(uuid.clone(), Arc::clone(&session));
  }

  // ---- event pump ---------------------------------------------------------
  let app_evt = app.clone();
  let sess_evt = Arc::clone(&session);
  tokio::spawn(async move {
    let mut last_custom_scheme_url = String::new();
    while let Some(msg) = evt_rx.recv().await {
      if sess_evt.stopped.load(Ordering::SeqCst) {
        break;
      }
      let method = msg.get("method").and_then(|v| v.as_str()).unwrap_or("");
      let params = msg.get("params").cloned().unwrap_or(Value::Null);
      match method {
        "Page.frameNavigated" => {
          let frame = params.get("frame");
          let is_main = frame.map(|f| f.get("parentId").is_none()).unwrap_or(false);
          if is_main {
            let url = frame
              .and_then(|f| f.get("url"))
              .and_then(|v| v.as_str())
              .unwrap_or("")
              .to_string();
            if !url.is_empty() && url != "about:blank" {
              *sess_evt.url.lock().unwrap_or_else(|e| e.into_inner()) = url.clone();
              emit_session_event(&MobileSessionEvent::PageCommitVisible {
                provider_id: sess_evt.provider_id.clone(),
                uuid: sess_evt.uuid.clone(),
                switch_seq: sess_evt.switch_seq.load(Ordering::SeqCst),
                view_instance_id: sess_evt.view_instance_id.load(Ordering::SeqCst),
                url,
              });
            }
          }
        }
        "Page.frameRequestedNavigation" | "Network.requestWillBeSent" => {
          let url = if method == "Page.frameRequestedNavigation" {
            params.get("url").and_then(|v| v.as_str()).unwrap_or("")
          } else {
            params
              .get("request")
              .and_then(|r| r.get("url"))
              .and_then(|v| v.as_str())
              .unwrap_or("")
          };
          if let Some((scheme, _)) = url.split_once(':') {
            let scheme = scheme.to_ascii_lowercase();
            let is_web = matches!(
              scheme.as_str(),
              "http" | "https" | "about" | "data" | "blob" | "file" | "view-source" | "javascript"
                | "ws" | "wss" | "chrome" | "chrome-extension" | "chrome-devtools" | "devtools"
                | "mailto" | "tel"
            );
            if !is_web && url.len() > scheme.len() + 2 && url != last_custom_scheme_url {
              last_custom_scheme_url = url.to_string();
              emit_session_event(&MobileSessionEvent::OAuthCallback {
                url: url.to_string(),
              });
            }
          }
        }
        "Page.javascriptDialogOpening" => {
          let accept = params
            .get("type")
            .and_then(|v| v.as_str())
            .map(|t| t == "beforeunload" || t == "alert" || t == "confirm")
            .unwrap_or(false);
          let _ = sess_evt
            .cdp
            .call("Page.handleJavaScriptDialog", json!({ "accept": accept }))
            .await;
        }
        "Page.screencastFrame" => {
          let frame_data = params.get("data").and_then(|v| v.as_str()).unwrap_or("");
          let sid = params.get("sessionId").and_then(|v| v.as_u64()).unwrap_or(0);
          let _ = sess_evt
            .cdp
            .call("Page.screencastFrameAck", json!({ "sessionId": sid }))
            .await;
          let is_active = {
            let guard = state().lock().unwrap_or_else(|e| e.into_inner());
            guard.active_uuid.as_deref() == Some(sess_evt.uuid.as_str())
          };
          if is_active && !frame_data.is_empty() {
            let meta = params.get("metadata").cloned().unwrap_or(Value::Null);
            {
              let fw = meta.get("deviceWidth").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
              let fh = meta.get("deviceHeight").and_then(|v| v.as_u64()).unwrap_or(0) as u32;
              if fw > 0 && fh > 0 {
                *sess_evt.viewport.lock().unwrap_or_else(|e| e.into_inner()) = (fw, fh);
              }
            }
            app_evt.broadcast_event(
              "maam-frame",
              json!({
                "uuid": sess_evt.uuid,
                "seq": sess_evt.switch_seq.load(Ordering::SeqCst),
                "data": frame_data,
                "w": meta.get("deviceWidth").cloned().unwrap_or(json!(0)),
                "h": meta.get("deviceHeight").cloned().unwrap_or(json!(0)),
                "ts": now_ms(),
              }),
            );
          }
        }
        "Browser.downloadWillBegin" => {
          if let Some(guid) = params.get("guid").and_then(|v| v.as_str()) {
            let name = params
              .get("suggestedFilename")
              .and_then(|v| v.as_str())
              .unwrap_or("download.bin")
              .to_string();
            sess_evt
              .downloads
              .lock()
              .unwrap_or_else(|e| e.into_inner())
              .insert(guid.to_string(), name);
          }
        }
        "Browser.downloadProgress" => {
          let state_str = params.get("state").and_then(|v| v.as_str()).unwrap_or("");
          if state_str == "completed" {
            if let Some(guid) = params.get("guid").and_then(|v| v.as_str()) {
              let name = sess_evt
                .downloads
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(guid);
              let dir = downloads_dir(&app_evt, &sess_evt.uuid);
              let filename = name.unwrap_or_else(|| "download.bin".to_string());
              let path = dir.join(&filename);
              if path.exists() {
                let url = crate::server_rt::dl::register(path, Some(&filename));
                app_evt.broadcast_event(
                  "maam-download",
                  json!({ "filename": filename, "url": url }),
                );
              }
            }
          }
        }
        _ => {}
      }
    }
  });

  // ---- probe loop: identity / quota detection ------------------------------
  let sess_probe = Arc::clone(&session);
  tokio::spawn(async move {
    let mut last_sent = String::new();
    let mut tick: u32 = 0;
    loop {
      if sess_probe.stopped.load(Ordering::SeqCst) {
        break;
      }
      tick += 1;
      let delay = if tick <= 5 {
        700
      } else if tick <= 12 {
        1500
      } else {
        5000
      };
      tokio::time::sleep(Duration::from_millis(delay)).await;
      if sess_probe.stopped.load(Ordering::SeqCst) {
        break;
      }
      if tick > 12 && tick % 4 == 0 {
        sweep_extra_tabs(&sess_probe).await;
      }
      let raw = match sess_probe
        .cdp
        .eval(crate::session_manager::SERVER_IDENTITY_PROBE_JS)
        .await
      {
        Ok(Value::String(s)) => s,
        _ => continue,
      };
      let Some(probe) = parse_probe(&raw) else {
        continue;
      };
      if !probe.auth {
        continue;
      }
      let identity = if !probe.email.is_empty() {
        probe.email.clone()
      } else if !probe.typed.is_empty() {
        probe.typed.clone()
      } else {
        probe.display_name.clone()
      };
      let detail_json = probe.quota_detail.as_ref().map(|v| v.to_string());
      let sig = format!(
        "{}|{}|{}|{:?}|{}",
        identity,
        probe.avatar,
        probe.quota_text,
        probe.quota_pct,
        detail_json.clone().unwrap_or_default()
      );
      if sig == last_sent {
        continue;
      }
      last_sent = sig;
      emit_session_event(&MobileSessionEvent::IdentityDetected {
        provider_id: sess_probe.provider_id.clone(),
        uuid: sess_probe.uuid.clone(),
        switch_seq: sess_probe.switch_seq.load(Ordering::SeqCst),
        view_instance_id: sess_probe.view_instance_id.load(Ordering::SeqCst),
        identity,
        avatar_url: if probe.avatar.is_empty() {
          None
        } else {
          Some(probe.avatar.clone())
        },
        quota_text: if probe.quota_text.is_empty() {
          None
        } else {
          Some(probe.quota_text.clone())
        },
        quota_percent: probe.quota_pct,
        quota_detail_json: detail_json,
      });
    }
  });

  maybe_start_screencast(&session);
  evict_warm_sessions(&uuid);

  if page_is_real {
    // browser process survived a restart with the page still loaded
    emit_session_event(&MobileSessionEvent::PageCommitVisible {
      provider_id: payload.provider_id.clone(),
      uuid: uuid.clone(),
      switch_seq: payload.switch_seq,
      view_instance_id: payload.view_instance_id,
      url: page_url,
    });
    return Ok(());
  }

  let entry = payload.entry_url.trim().to_string();
  let url_to_open = if entry.is_empty() {
    "about:blank".to_string()
  } else {
    entry
  };
  if let Err(err) = cdp
    .call("Page.navigate", json!({ "url": url_to_open }))
    .await
  {
    emit_session_failed(
      payload.switch_seq,
      payload.view_instance_id,
      &format!("打开账号页面失败: {err}"),
    );
    return Err(format!("打开账号页面失败: {err}"));
  }
  Ok(())
}

pub fn update_account_title(_app: &AppHandle, _switch_seq: u64, _title: &str) {}

/// Navigate the active account browser to `url` (used for OAuth flows that
/// must hit localhost callbacks on the server). Returns false when no account
/// browser session is active.
pub fn navigate_active(url: &str) -> bool {
  let Some(sess) = active_session() else {
    return false;
  };
  let target = url.to_string();
  tokio::spawn(async move {
    let _ = sess
      .cdp
      .call("Page.navigate", json!({ "url": target }))
      .await;
  });
  true
}

pub async fn eval_active_webview_js(
  _app: &AppHandle,
  switch_seq: u64,
  script: &str,
) -> Result<(), String> {
  let Some(session) = active_session() else {
    return Err("当前没有活动的账号浏览器会话".to_string());
  };
  if switch_seq != 0 && session.switch_seq.load(Ordering::SeqCst) != switch_seq {
    return Err("账号浏览器会话已切换".to_string());
  }
  session.cdp.eval(script).await.map(|_| ())
}

pub async fn close_active_session(_app: &AppHandle, _switch_seq: u64) {
  let uuid = {
    let mut guard = state().lock().unwrap_or_else(|e| e.into_inner());
    guard.active_uuid.take()
  };
  let Some(uuid) = uuid else {
    return;
  };
  let Some(sess) = session_by_uuid(&uuid) else {
    return;
  };
  stop_screencast(&sess);
  emit_session_event(&MobileSessionEvent::ActivityClosed {
    switch_seq: sess.switch_seq.load(Ordering::SeqCst),
    view_instance_id: sess.view_instance_id.load(Ordering::SeqCst),
  });
}

pub async fn delete_profile(app: &AppHandle, uuid: &str) {
  kill_proc(uuid);
  let dir = profile_dir(app, uuid);
  let dl = downloads_dir(app, uuid);
  let _ = tokio::task::spawn_blocking(move || {
    let _ = std::fs::remove_dir_all(dir);
    let _ = std::fs::remove_dir_all(dl);
  })
  .await;
}

// ---------------------------------------------------------------------------
// live cookie access via CDP (used by server_mobile export/import)
// ---------------------------------------------------------------------------

pub async fn live_cookies(app: &AppHandle, uuid: &str) -> Option<Vec<Value>> {
  let _ = app;
  let session = active_session()
    .filter(|s| s.uuid == uuid)
    .or_else(|| session_by_uuid(uuid))?;
  let res = session.cdp.call("Network.getAllCookies", json!({})).await.ok()?;
  let arr = res.get("cookies")?.as_array()?.clone();
  let now = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_secs_f64())
    .unwrap_or(0.0);
  Some(
    arr
      .into_iter()
      .filter(|c| {
        c.get("session")
          .and_then(|v| v.as_bool())
          .unwrap_or(false)
          || c.get("expires")
            .and_then(|v| v.as_f64())
            .map(|e| e < 0.0 || e > now)
            .unwrap_or(true)
      })
      .collect(),
  )
}

pub async fn set_live_cookies(app: &AppHandle, uuid: &str, cookies: Vec<Value>) -> bool {
  let _ = app;
  let Some(session) = session_by_uuid(uuid) else {
    return false;
  };
  for c in cookies {
    let _ = session.cdp.call("Network.setCookie", c).await;
  }
  true
}

pub async fn clear_live_cookies(app: &AppHandle, uuid: &str, hosts: Vec<String>) -> bool {
  let _ = app;
  let Some(session) = session_by_uuid(uuid) else {
    return false;
  };
  if let Ok(res) = session.cdp.call("Network.getAllCookies", json!({})).await {
    if let Some(arr) = res.get("cookies").and_then(|v| v.as_array()) {
      for c in arr {
        let domain = c.get("domain").and_then(|v| v.as_str()).unwrap_or("");
        let matches = hosts.iter().any(|h| {
          let hd = h.trim_start_matches('.').to_ascii_lowercase();
          let d = domain.trim_start_matches('.').to_ascii_lowercase();
          d == hd || d.ends_with(&format!(".{hd}")) || hd.ends_with(&format!(".{d}"))
        });
        if matches {
          if let Some(name) = c.get("name").and_then(|v| v.as_str()) {
            let _ = session
              .cdp
              .call(
                "Network.deleteCookies",
                json!({
                  "name": name,
                  "domain": domain,
                  "path": c.get("path").and_then(|v| v.as_str()).unwrap_or("/"),
                }),
              )
              .await;
          }
        }
      }
    }
  }
  true
}

// ---------------------------------------------------------------------------
// inbound websocket messages from the browser UI (input / navigation)
// ---------------------------------------------------------------------------

pub async fn handle_client_message(app: &AppHandle, text: &str) {
  let _ = app;
  let Ok(msg) = serde_json::from_str::<Value>(text) else {
    return;
  };
  let kind = msg.get("type").and_then(|v| v.as_str()).unwrap_or("");
  let Some(session) = active_session() else {
    return;
  };
  match kind {
    "mouse" => {
      let x = msg.get("x").and_then(|v| v.as_f64()).unwrap_or(0.0);
      let y = msg.get("y").and_then(|v| v.as_f64()).unwrap_or(0.0);
      let action = msg.get("action").and_then(|v| v.as_str()).unwrap_or("");
      let button = msg.get("button").and_then(|v| v.as_str()).unwrap_or("left");
      let (ev_type, buttons, click_count) = match action {
        "down" => ("mousePressed", 1, 1),
        "up" => ("mouseReleased", 0, 1),
        "move" => ("mouseMoved", 0, 0),
        _ => return,
      };
      let _ = session
        .cdp
        .call(
          "Input.dispatchMouseEvent",
          json!({
            "type": ev_type, "x": x, "y": y, "button": button,
            "clickCount": click_count, "buttons": buttons,
          }),
        )
        .await;
    }
    "wheel" => {
      let x = msg.get("x").and_then(|v| v.as_f64()).unwrap_or(0.0);
      let y = msg.get("y").and_then(|v| v.as_f64()).unwrap_or(0.0);
      let dy = msg.get("dy").and_then(|v| v.as_f64()).unwrap_or(0.0);
      let dx = msg.get("dx").and_then(|v| v.as_f64()).unwrap_or(0.0);
      let _ = session
        .cdp
        .call(
          "Input.dispatchMouseEvent",
          json!({ "type": "mouseWheel", "x": x, "y": y, "deltaX": dx, "deltaY": dy }),
        )
        .await;
    }
    "text" => {
      let t = msg.get("text").and_then(|v| v.as_str()).unwrap_or("");
      if !t.is_empty() {
        let _ = session.cdp.call("Input.insertText", json!({ "text": t })).await;
      }
    }
    "key" => {
      let key = msg.get("key").and_then(|v| v.as_str()).unwrap_or("");
      let code = msg.get("code").and_then(|v| v.as_str()).unwrap_or("");
      let vk = msg.get("keyCode").and_then(|v| v.as_u64()).unwrap_or(0);
      let modifiers = msg.get("modifiers").and_then(|v| v.as_u64()).unwrap_or(0);
      for ev_type in ["rawKeyDown", "keyUp"] {
        let _ = session
          .cdp
          .call(
            "Input.dispatchKeyEvent",
            json!({
              "type": ev_type, "key": key, "code": code,
              "windowsVirtualKeyCode": vk, "nativeVirtualKeyCode": vk,
              "modifiers": modifiers,
            }),
          )
          .await;
      }
    }
    "vis" => {
      let visible = msg.get("visible").and_then(|v| v.as_bool()).unwrap_or(true);
      STREAM_VISIBLE.store(visible, Ordering::SeqCst);
      if visible {
        maybe_start_screencast(&session);
      } else {
        stop_screencast(&session);
      }
    }
    "nav" => {
      if let Some(url) = msg.get("url").and_then(|v| v.as_str()) {
        if url.starts_with("http://") || url.starts_with("https://") {
          let _ = session.cdp.call("Page.navigate", json!({ "url": url })).await;
        }
      }
    }
    "back" => {
      let _ = session
        .cdp
        .call("Runtime.evaluate", json!({ "expression": "history.back()" }))
        .await;
    }
    "reload" => {
      let _ = session.cdp.call("Page.reload", json!({})).await;
    }
    _ => {}
  }
}

// ---------------------------------------------------------------------------
// read-only helpers for the HTTP layer (screenshot / state probes)
// ---------------------------------------------------------------------------

pub async fn capture_screenshot() -> Result<(String, String), String> {
  let Some(session) = active_session() else {
    return Err("当前没有活动的账号浏览器会话".to_string());
  };
  let title = session
    .cdp
    .eval("document.title")
    .await
    .ok()
    .and_then(|v| v.as_str().map(|s| s.to_string()))
    .unwrap_or_default();
  let res = session
    .cdp
    .call(
      "Page.captureScreenshot",
      json!({ "format": "jpeg", "quality": 70, "captureBeyondViewport": false }),
    )
    .await
    .map_err(|e| format!("截图失败: {e}"))?;
  let data = res
    .get("data")
    .and_then(|v| v.as_str())
    .ok_or_else(|| "截图数据为空".to_string())?
    .to_string();
  Ok((data, title))
}

pub fn active_state() -> Value {
  let guard = state().lock().unwrap_or_else(|e| e.into_inner());
  let warm = guard.sessions.len();
  match guard
    .active_uuid
    .as_ref()
    .and_then(|u| guard.sessions.get(u))
  {
    Some(s) => {
      let (vw, vh) = *s.viewport.lock().unwrap_or_else(|e| e.into_inner());
      json!({
        "active": true,
        "uuid": s.uuid,
        "providerId": s.provider_id,
        "seq": s.switch_seq.load(Ordering::SeqCst),
        "viewInstanceId": s.view_instance_id.load(Ordering::SeqCst),
        "url": s.url.lock().unwrap_or_else(|e| e.into_inner()).clone(),
        "w": vw,
        "h": vh,
        "warm": warm,
      })
    }
    None => json!({ "active": false, "warm": warm }),
  }
}
