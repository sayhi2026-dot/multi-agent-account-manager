//! Browser/server runtime: runs the account manager core headless and serves
//! the web UI + JSON command API + event websocket over HTTP.

pub mod browser;
pub mod dl;
mod dispatch;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::extract::ws::{Message as WsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{DefaultBodyLimit, Path as AxPath, State as AxState};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tauri::AppHandle;
use tower_http::services::{ServeDir, ServeFile};

use crate::session_manager::SessionManager;

const SESSION_COOKIE: &str = "maam_session";
const SESSION_TTL_SECS: i64 = 30 * 24 * 3600;

pub struct ServerState {
  pub app: AppHandle,
  pub mgr: Arc<SessionManager>,
  pub password: String,
  pub sessions: Mutex<HashMap<String, i64>>,
  pub static_dir: PathBuf,
  pub secure_cookies: bool,
}

fn now_secs() -> i64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| d.as_secs() as i64)
    .unwrap_or(0)
}

fn random_token() -> String {
  use rand::RngCore;
  let mut buf = [0u8; 32];
  rand::rngs::OsRng.fill_bytes(&mut buf);
  buf.iter().map(|b| format!("{b:02x}")).collect()
}

fn parse_cookie(headers: &HeaderMap, name: &str) -> Option<String> {
  let raw = headers.get(header::COOKIE)?.to_str().ok()?;
  for part in raw.split(';') {
    let part = part.trim();
    if let Some(v) = part.strip_prefix(&format!("{name}=")) {
      return Some(v.trim().to_string());
    }
  }
  None
}

impl ServerState {
  fn is_authenticated(&self, headers: &HeaderMap) -> bool {
    let Some(token) = parse_cookie(headers, SESSION_COOKIE) else {
      return false;
    };
    let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
    let now = now_secs();
    map.retain(|_, exp| *exp > now);
    map.contains_key(&token)
  }

  fn create_session(&self) -> String {
    let token = random_token();
    let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
    map.insert(token.clone(), now_secs() + SESSION_TTL_SECS);
    self.persist_sessions(&map);
    token
  }

  fn drop_session(&self, token: &str) {
    let mut map = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
    map.remove(token);
    self.persist_sessions(&map);
  }

  fn sessions_path(&self) -> PathBuf {
    self.app.data_dir().join("sessions.json")
  }

  fn persist_sessions(&self, map: &HashMap<String, i64>) {
    if let Ok(raw) = serde_json::to_string(map) {
      let _ = std::fs::write(self.sessions_path(), raw);
    }
  }
}

fn client_is_https(headers: &HeaderMap) -> bool {
  headers
    .get("x-forwarded-proto")
    .and_then(|v| v.to_str().ok())
    .map(|v| v.eq_ignore_ascii_case("https"))
    .unwrap_or(false)
}

fn session_cookie_header(token: &str, secure: bool) -> String {
  let mut c = format!(
    "{SESSION_COOKIE}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={SESSION_TTL_SECS}"
  );
  if secure {
    c.push_str("; Secure");
  }
  c
}

// ---------------------------------------------------------------------------
// handlers
// ---------------------------------------------------------------------------

async fn healthz() -> &'static str {
  "ok"
}

const LOGIN_HTML: &str = include_str!("login.html");

async fn login_page() -> Html<&'static str> {
  Html(LOGIN_HTML)
}

async fn login_post(
  AxState(st): AxState<Arc<ServerState>>,
  headers: HeaderMap,
  Json(body): Json<Value>,
) -> Response {
  let pw = body
    .get("password")
    .and_then(|v| v.as_str())
    .unwrap_or("")
    .to_string();
  if pw.is_empty() || pw != st.password {
    return (
      StatusCode::UNAUTHORIZED,
      Json(json!({ "ok": false, "error": "访问密码不正确" })),
    )
      .into_response();
  }
  let token = st.create_session();
  let secure = st.secure_cookies || client_is_https(&headers);
  let mut resp = Json(json!({ "ok": true })).into_response();
  if let Ok(hv) = HeaderValue::from_str(&session_cookie_header(&token, secure)) {
    resp.headers_mut().insert(header::SET_COOKIE, hv);
  }
  resp
}

async fn logout_post(AxState(st): AxState<Arc<ServerState>>, headers: HeaderMap) -> Response {
  if let Some(token) = parse_cookie(&headers, SESSION_COOKIE) {
    st.drop_session(&token);
  }
  let mut resp = Json(json!({ "ok": true })).into_response();
  if let Ok(hv) = HeaderValue::from_str(&format!(
    "{SESSION_COOKIE}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"
  )) {
    resp.headers_mut().insert(header::SET_COOKIE, hv);
  }
  resp
}

async fn cmd_handler(
  AxState(st): AxState<Arc<ServerState>>,
  AxPath(cmd): AxPath<String>,
  Json(args): Json<Value>,
) -> Response {
  let ctx = dispatch::Ctx {
    app: st.app.clone(),
    mgr: Arc::clone(&st.mgr),
  };
  let webview = st
    .app
    .get_webview("manager")
    .unwrap_or_else(|| tauri::Webview::new_stub("manager"));
  let args = if args.is_null() { json!({}) } else { args };
  if cmd.starts_with("plugin:") {
    // Pro/extension plugin commands do not exist in the server (community) build.
    return Json(json!({ "ok": true, "result": Value::Null })).into_response();
  }
  match dispatch::dispatch(&cmd, &args, &ctx, &webview).await {
    Ok(result) => Json(json!({ "ok": true, "result": result })).into_response(),
    Err(err) => {
      let status = if err.starts_with("未知命令") {
        StatusCode::NOT_FOUND
      } else {
        StatusCode::BAD_REQUEST
      };
      (status, Json(json!({ "ok": false, "error": err }))).into_response()
    }
  }
}

async fn view_state_handler() -> Response {
  Json(json!({ "ok": true, "result": browser::active_state() })).into_response()
}

async fn view_shot_handler() -> Response {
  match browser::capture_screenshot().await {
    Ok((data, title)) => Json(json!({ "ok": true, "data": data, "title": title })).into_response(),
    Err(err) => (StatusCode::CONFLICT, Json(json!({ "ok": false, "error": err }))).into_response(),
  }
}

async fn ws_handler(
  AxState(st): AxState<Arc<ServerState>>,
  headers: HeaderMap,
  ws: WebSocketUpgrade,
) -> Response {
  if !st.is_authenticated(&headers) {
    return StatusCode::UNAUTHORIZED.into_response();
  }
  ws.on_upgrade(move |socket| ws_loop(st, socket))
}

async fn ws_loop(st: Arc<ServerState>, socket: WebSocket) {
  browser::on_ws_opened();
  let mut rx = st.app.event_sender().subscribe();
  let (mut sender, mut receiver) = socket.split();
  loop {
    tokio::select! {
      evt = rx.recv() => {
        match evt {
          Ok(env) => {
            let msg = json!({ "event": env.event, "payload": env.payload });
            if sender.send(WsMessage::Text(msg.to_string().into())).await.is_err() {
              break;
            }
          }
          Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
          Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
        }
      }
      incoming = receiver.next() => {
        match incoming {
          Some(Ok(WsMessage::Text(text))) => {
            browser::handle_client_message(&st.app, text.as_str()).await;
          }
          Some(Ok(WsMessage::Ping(p))) => {
            let _ = sender.send(WsMessage::Pong(p)).await;
          }
          Some(Ok(WsMessage::Close(_))) | None => break,
          Some(Err(_)) => break,
          Some(Ok(_)) => {}
        }
      }
    }
  }
  browser::on_ws_closed();
}

// ---------------------------------------------------------------------------
// auth middleware
// ---------------------------------------------------------------------------

async fn auth_mw(
  AxState(st): AxState<Arc<ServerState>>,
  req: axum::extract::Request,
  next: Next,
) -> Response {
  let path = req.uri().path().to_string();
  let is_public = path == "/login"
    || path == "/api/login"
    || path == "/healthz"
    || path.starts_with("/assets/")
    || path == "/favicon.ico"
    || path == "/logos";
  if !is_public && !st.is_authenticated(req.headers()) {
    if path.starts_with("/api/") || path == "/ws" {
      return (StatusCode::UNAUTHORIZED, Json(json!({ "ok": false, "error": "未登录" }))).into_response();
    }
    return (
      StatusCode::SEE_OTHER,
      [(header::LOCATION, HeaderValue::from_static("/login"))],
    )
      .into_response();
  }
  next.run(req).await
}

// ---------------------------------------------------------------------------
// startup
// ---------------------------------------------------------------------------

fn load_password(data_dir: &PathBuf) -> String {
  if let Ok(p) = std::env::var("MAAM_PASSWORD") {
    let p = p.trim().to_string();
    if !p.is_empty() {
      return p;
    }
  }
  if let Ok(path) = std::env::var("MAAM_PASSWORD_FILE") {
    if let Ok(raw) = std::fs::read_to_string(path) {
      let p = raw.trim().to_string();
      if !p.is_empty() {
        return p;
      }
    }
  }
  let file = data_dir.join("password.txt");
  if let Ok(raw) = std::fs::read_to_string(&file) {
    let p = raw.trim().to_string();
    if !p.is_empty() {
      return p;
    }
  }
  let p = random_token().chars().take(16).collect::<String>();
  let _ = std::fs::write(&file, format!("{p}\n"));
  eprintln!("[maam] 未配置访问密码，已生成一次性密码并写入 {}（也可用 MAAM_PASSWORD 覆盖）", file.display());
  p
}

fn load_sessions(data_dir: &PathBuf) -> HashMap<String, i64> {
  let path = data_dir.join("sessions.json");
  if let Ok(raw) = std::fs::read_to_string(path) {
    if let Ok(map) = serde_json::from_str::<HashMap<String, i64>>(&raw) {
      let now = now_secs();
      return map.into_iter().filter(|(_, exp)| *exp > now).collect();
    }
  }
  HashMap::new()
}

pub fn build_router(state: Arc<ServerState>) -> Router {
  let protected = Router::new()
    .route("/api/cmd/{cmd}", post(cmd_handler))
    .route("/api/logout", post(logout_post))
    .route("/api/view/state", get(view_state_handler))
    .route("/api/view/shot", get(view_shot_handler))
    .route("/api/dl/{id}/{name}", get(dl::handle_download))
    .route("/ws", get(ws_handler))
    .fallback_service(
      ServeDir::new(&state.static_dir)
        .not_found_service(ServeFile::new(state.static_dir.join("index.html"))),
    )
    .layer(DefaultBodyLimit::max(128 * 1024 * 1024))
    .layer(middleware::from_fn_with_state(state.clone(), auth_mw));

  Router::new()
    .route("/healthz", get(healthz))
    .route("/api/login", post(login_post))
    .route("/login", get(login_page))
    .merge(protected)
    .with_state(state)
}

pub fn run_server() {
  let _ = crate::platform::default_rustls_crypto_provider().install_default();
  let rt = tokio::runtime::Builder::new_multi_thread()
    .enable_all()
    .thread_stack_size(8 * 1024 * 1024)
    .build()
    .expect("failed to build tokio runtime");
  tauri::async_runtime::set(rt.handle().clone());

  let data_dir = std::env::var("MAAM_DATA_DIR")
    .map(PathBuf::from)
    .unwrap_or_else(|_| PathBuf::from("maam-data"));
  if let Err(err) = std::fs::create_dir_all(&data_dir) {
    eprintln!("[maam] 无法创建数据目录 {}: {err}", data_dir.display());
    std::process::exit(1);
  }
  let static_dir = std::env::var("MAAM_STATIC_DIR")
    .map(PathBuf::from)
    .unwrap_or_else(|_| PathBuf::from("web"));
  let bind = std::env::var("MAAM_BIND").unwrap_or_else(|_| "127.0.0.1:8787".to_string());
  let password = load_password(&data_dir);

  let app = AppHandle::new(data_dir.clone());
  browser::reap_orphan_browsers(&app);
  app.register_webview(tauri::Webview::new_stub("manager"));
  let mgr = Arc::new(SessionManager::new(data_dir.clone()));
  app.manage(Arc::clone(&mgr));

  mgr.start_observability_loop();
  {
    let app_boot = app.clone();
    let mgr_boot = Arc::clone(&mgr);
    rt.spawn(async move {
      mgr_boot.run_startup_tasks(&app_boot).await;
    });
  }

  let state = Arc::new(ServerState {
    app,
    mgr,
    password,
    sessions: Mutex::new(load_sessions(&data_dir)),
    static_dir,
    secure_cookies: std::env::var("MAAM_SECURE_COOKIES").ok().as_deref() == Some("1"),
  });

  rt.block_on(async move {
    let router = build_router(state.clone());
    let addr: SocketAddr = bind.parse().unwrap_or_else(|_| {
      eprintln!("[maam] 无效的监听地址: {bind}");
      std::process::exit(1);
    });
    let listener = match tokio::net::TcpListener::bind(addr).await {
      Ok(l) => l,
      Err(err) => {
        eprintln!("[maam] 监听 {bind} 失败: {err}");
        std::process::exit(1);
      }
    };
    println!("[maam] 叠号服务器版已启动: http://{bind} (data: {})", state.app.data_dir().display());
    if let Err(err) = axum::serve(listener, router).await {
      eprintln!("[maam] 服务异常退出: {err}");
    }
  });
}
