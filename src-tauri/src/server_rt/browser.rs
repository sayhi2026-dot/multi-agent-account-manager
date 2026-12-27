//! Server-side account browser layer (CDP Chromium).
//!
//! Desktop builds host one native webview per account; the browser build hosts
//! that view on the VPS: one Chromium profile per account (user-data-dir under
//! `<data_dir>/browser-profiles/<uuid>`), driven over the Chrome DevTools
//! Protocol. This module owns the account-browser lifecycle and feeds the same
//! `MobileSessionEvent` stream the Android/iOS plugin uses:
//! `PageCommitVisible`, `IdentityDetected`, `SessionFailed`, `ActivityClosed`.
//!
//! The page is streamed to the browser UI as JPEG frames over the event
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
// browser process management
// ---------------------------------------------------------------------------

struct BrowserProc {
  child: Child,
  port: u16,
  proxy: Option<String>,
}

struct ActiveSession {
  uuid: String,
  provider_id: String,
  switch_seq: u64,
  view_instance_id: u64,
  cdp: Arc<Cdp>,
  url: Mutex<String>,
  title: Mutex<String>,
  alive: AtomicBool,
}

struct BrowserState {
  procs: HashMap<String, BrowserProc>,
  active: Option<Arc<ActiveSession>>,
}

static BROWSER: OnceLock<Mutex<BrowserState>> = OnceLock::new();

fn state() -> &'static Mutex<BrowserState> {
  BROWSER.get_or_init(|| {
    Mutex::new(BrowserState {
      procs: HashMap::new(),
      active: None,
    })
  })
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

async fn get_json_blocking(url: String) -> Result<Value, String> {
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
// session open / close
// ---------------------------------------------------------------------------

pub async fn open_account_session(
  app: &AppHandle,
  payload: OpenMobileAccountPayload,
) -> Result<(), String> {
  let uuid = payload.uuid.clone();
  let proxy = payload.proxy_url.clone();
  let port = {
    let app_c = app.clone();
    let uuid_c = uuid.clone();
    tokio::task::spawn_blocking(move || ensure_proc(&app_c, &uuid_c, proxy.as_deref()))
      .await
      .map_err(|e| e.to_string())??
  };

  // wait for the devtools endpoint to come up
  let mut ready = false;
  for _ in 0..80 {
    if get_json_blocking(format!("http://127.0.0.1:{port}/json/version"))
      .await
      .is_ok()
    {
      ready = true;
      break;
    }
    tokio::time::sleep(Duration::from_millis(250)).await;
  }
  if !ready {
    return Err(format!("账号浏览器启动超时（端口 {port}）"));
  }

  // find or create a page target
  let list = get_json_blocking(format!("http://127.0.0.1:{port}/json/list")).await?;
  let mut page_ws: Option<String> = None;
  if let Some(arr) = list.as_array() {
    for t in arr {
      if t.get("type").and_then(|v| v.as_str()) == Some("page") {
        page_ws = t
          .get("webSocketDebuggerUrl")
          .and_then(|v| v.as_str())
          .map(|s| s.to_string());
        if page_ws.is_some() {
          break;
        }
      }
    }
  }
  let page_ws = match page_ws {
    Some(w) => w,
    None => {
      let client = crate::platform::new_reqwest_client_builder_insecure_http1()
        .timeout(Duration::from_secs(5))
        .build()
        .map_err(|e| e.to_string())?;
      let _ = client
        .put(format!("http://127.0.0.1:{port}/json/new?about:blank"))
        .send()
        .await;
      let list = get_json_blocking(format!("http://127.0.0.1:{port}/json/list")).await?;
      list
        .as_array()
        .and_then(|arr| {
          arr
            .iter()
            .find(|t| t.get("type").and_then(|v| v.as_str()) == Some("page"))
            .and_then(|t| t.get("webSocketDebuggerUrl"))
            .and_then(|v| v.as_str())
            .map(|s| s.to_string())
        })
        .ok_or_else(|| "未能创建账号浏览器页面".to_string())?
    }
  };

  let (evt_tx, mut evt_rx) = mpsc::unbounded_channel::<Value>();
  let cdp = Cdp::connect(&page_ws, evt_tx).await?;
  cdp.call("Page.enable", json!({})).await?;
  cdp.call("Runtime.enable", json!({})).await?;
  let _ = cdp.call("Network.enable", json!({})).await;
  let _ = cdp.call("Page.bringToFront", json!({})).await;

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

  let session = Arc::new(ActiveSession {
    uuid: uuid.clone(),
    provider_id: payload.provider_id.clone(),
    switch_seq: payload.switch_seq,
    view_instance_id: payload.view_instance_id,
    cdp: Arc::clone(&cdp),
    url: Mutex::new(String::new()),
    title: Mutex::new(String::new()),
    alive: AtomicBool::new(true),
  });

  {
    let mut guard = state().lock().unwrap_or_else(|e| e.into_inner());
    if let Some(prev) = guard.active.take() {
      prev.alive.store(false, Ordering::SeqCst);
    }
    guard.active = Some(Arc::clone(&session));
  }

  // event pump: navigation commits + dialogs + screencast frames
  let app_evt = app.clone();
  let sess_evt = Arc::clone(&session);
  tokio::spawn(async move {
    while let Some(msg) = evt_rx.recv().await {
      if !sess_evt.alive.load(Ordering::SeqCst) {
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
                switch_seq: sess_evt.switch_seq,
                view_instance_id: sess_evt.view_instance_id,
                url,
              });
            }
          }
        }
        "Page.javascriptDialogOpening" => {
          let _ = sess_evt
            .cdp
            .call("Page.handleJavaScriptDialog", json!({ "accept": false }))
            .await;
        }
        "Page.screencastFrame" => {
          let frame_data = params.get("data").and_then(|v| v.as_str()).unwrap_or("");
          let sid = params.get("sessionId").and_then(|v| v.as_u64()).unwrap_or(0);
          let _ = sess_evt
            .cdp
            .call("Page.screencastFrameAck", json!({ "sessionId": sid }))
            .await;
          if !frame_data.is_empty() {
            let meta = params.get("metadata").cloned().unwrap_or(Value::Null);
            app_evt.broadcast_event(
              "maam-frame",
              json!({
                "uuid": sess_evt.uuid,
                "seq": sess_evt.switch_seq,
                "data": frame_data,
                "w": meta.get("deviceWidth").cloned().unwrap_or(json!(0)),
                "h": meta.get("deviceHeight").cloned().unwrap_or(json!(0)),
                "ts": now_ms(),
              }),
            );
          }
        }
        _ => {}
      }
    }
  });

  // probe loop: detect identity/quota on the loaded page and refresh it
  let sess_probe = Arc::clone(&session);
  tokio::spawn(async move {
    let mut last_sent = String::new();
    let mut tick: u32 = 0;
    loop {
      if !sess_probe.alive.load(Ordering::SeqCst) {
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
      if !sess_probe.alive.load(Ordering::SeqCst) {
        break;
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
        switch_seq: sess_probe.switch_seq,
        view_instance_id: sess_probe.view_instance_id,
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

  // start screencast (best-effort)
  let cdp_sc = Arc::clone(&cdp);
  tokio::spawn(async move {
    let _ = cdp_sc
      .call(
        "Page.startScreencast",
        json!({ "format": "jpeg", "quality": 60, "maxWidth": 1440, "maxHeight": 900, "everyNthFrame": 2 }),
      )
      .await;
  });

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
    let _ = emit_session_error(&session, &format!("打开账号页面失败: {err}"));
    return Err(format!("打开账号页面失败: {err}"));
  }
  Ok(())
}

fn emit_session_error(session: &ActiveSession, reason: &str) -> Result<(), String> {
  session.alive.store(false, Ordering::SeqCst);
  emit_session_event(&MobileSessionEvent::SessionFailed {
    switch_seq: session.switch_seq,
    view_instance_id: session.view_instance_id,
    reason: reason.to_string(),
  });
  Ok(())
}

pub fn update_account_title(_app: &AppHandle, _switch_seq: u64, _title: &str) {}

pub async fn eval_active_webview_js(
  app: &AppHandle,
  switch_seq: u64,
  script: &str,
) -> Result<(), String> {
  let session = {
    let guard = state().lock().unwrap_or_else(|e| e.into_inner());
    guard
      .active
      .as_ref()
      .filter(|s| {
        s.alive.load(Ordering::SeqCst) && (switch_seq == 0 || s.switch_seq == switch_seq)
      })
      .cloned()
  };
  let Some(session) = session else {
    return Err("当前没有活动的账号浏览器会话".to_string());
  };
  let _ = app;
  session.cdp.eval(script).await.map(|_| ())
}

pub async fn close_active_session(_app: &AppHandle, _switch_seq: u64) {
  let session = {
    let mut guard = state().lock().unwrap_or_else(|e| e.into_inner());
    guard.active.take()
  };
  if let Some(session) = session {
    session.alive.store(false, Ordering::SeqCst);
    let _ = session.cdp.call("Page.stopScreencast", json!({})).await;
    let _ = session
      .cdp
      .call("Page.navigate", json!({ "url": "about:blank" }))
      .await;
    emit_session_event(&MobileSessionEvent::ActivityClosed {
      switch_seq: session.switch_seq,
      view_instance_id: session.view_instance_id,
    });
  }
}

pub async fn delete_profile(app: &AppHandle, uuid: &str) {
  {
    let mut guard = state().lock().unwrap_or_else(|e| e.into_inner());
    if let Some(mut proc) = guard.procs.remove(uuid) {
      let _ = proc.child.kill();
      let _ = proc.child.wait();
    }
    if guard
      .active
      .as_ref()
      .map(|s| s.uuid == uuid)
      .unwrap_or(false)
    {
      guard.active = None;
    }
  }
  let dir = profile_dir(app, uuid);
  let _ = tokio::task::spawn_blocking(move || {
    let _ = std::fs::remove_dir_all(dir);
  })
  .await;
}

// ---------------------------------------------------------------------------
// live cookie access via CDP (used by server_mobile export/import)
// ---------------------------------------------------------------------------

pub async fn live_cookies(app: &AppHandle, uuid: &str) -> Option<Vec<Value>> {
  let _ = app;
  let session = {
    let guard = state().lock().unwrap_or_else(|e| e.into_inner());
    guard
      .active
      .as_ref()
      .filter(|s| s.uuid == uuid && s.alive.load(Ordering::SeqCst))
      .cloned()
  }?;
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
  let session = {
    let guard = state().lock().unwrap_or_else(|e| e.into_inner());
    guard
      .active
      .as_ref()
      .filter(|s| s.uuid == uuid && s.alive.load(Ordering::SeqCst))
      .cloned()
  };
  let Some(session) = session else {
    return false;
  };
  for c in cookies {
    let _ = session.cdp.call("Network.setCookie", c).await;
  }
  true
}

pub async fn clear_live_cookies(app: &AppHandle, uuid: &str, hosts: Vec<String>) -> bool {
  let _ = app;
  let session = {
    let guard = state().lock().unwrap_or_else(|e| e.into_inner());
    guard
      .active
      .as_ref()
      .filter(|s| s.uuid == uuid && s.alive.load(Ordering::SeqCst))
      .cloned()
  };
  let Some(session) = session else {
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
  let session = {
    let guard = state().lock().unwrap_or_else(|e| e.into_inner());
    guard.active.clone().filter(|s| s.alive.load(Ordering::SeqCst))
  };
  let Some(session) = session else {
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
  let session = {
    let guard = state().lock().unwrap_or_else(|e| e.into_inner());
    guard.active.clone().filter(|s| s.alive.load(Ordering::SeqCst))
  };
  let Some(session) = session else {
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
  match guard.active.as_ref().filter(|s| s.alive.load(Ordering::SeqCst)) {
    Some(s) => json!({
      "active": true,
      "uuid": s.uuid,
      "providerId": s.provider_id,
      "seq": s.switch_seq,
      "viewInstanceId": s.view_instance_id,
      "url": s.url.lock().unwrap_or_else(|e| e.into_inner()).clone(),
    }),
    None => json!({ "active": false }),
  }
}
