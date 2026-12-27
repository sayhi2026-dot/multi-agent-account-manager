//! Server-mode implementation of the "mobile account session" bridge.
//!
//! On Android/iOS this is a native plugin driving a system WebView per account.
//! In the browser/server build the account browser lives on the VPS: the
//! cookie jar + CDP browser manager in `crate::server_rt::browser` back these
//! functions.

#![allow(dead_code)]

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tauri::ipc::Channel;
use tauri::Manager;

// ---------------------------------------------------------------------------
// wire types (mirror of tauri-plugin-account-session)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct OpenMobileAccountPayload {
  pub provider_id: String,
  pub provider_name: String,
  pub uuid: String,
  pub alias: String,
  pub auto_alias: bool,
  pub entry_url: String,
  pub allowed_hosts: Vec<String>,
  pub proxy_url: Option<String>,
  pub timezone: Option<String>,
  pub timezone_init_script: Option<String>,
  pub switch_seq: u64,
  pub view_instance_id: u64,
  pub is_cold_start: bool,
  #[serde(default)]
  pub desktop_bridge_script: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileCapabilitiesResponse {
  pub multi_profile_supported: bool,
  pub profile_names: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum MobileSessionEvent {
  #[serde(rename_all = "camelCase")]
  PageCommitVisible {
    provider_id: String,
    uuid: String,
    switch_seq: u64,
    view_instance_id: u64,
    url: String,
  },
  #[serde(rename_all = "camelCase")]
  IdentityDetected {
    provider_id: String,
    uuid: String,
    switch_seq: u64,
    view_instance_id: u64,
    identity: String,
    #[serde(default)]
    avatar_url: Option<String>,
    #[serde(default)]
    quota_text: Option<String>,
    #[serde(default)]
    quota_percent: Option<u8>,
    #[serde(default)]
    quota_detail_json: Option<String>,
  },
  #[serde(rename_all = "camelCase")]
  SessionFailed {
    switch_seq: u64,
    view_instance_id: u64,
    reason: String,
  },
  #[serde(rename_all = "camelCase")]
  ActivityClosed {
    switch_seq: u64,
    view_instance_id: u64,
  },
  #[serde(rename_all = "camelCase")]
  ExternalAuthUnavailable {
    switch_seq: u64,
    view_instance_id: u64,
    reason: String,
    #[serde(default)]
    url: Option<String>,
  },
  #[serde(rename = "oauthCallback", alias = "oAuthCallback", rename_all = "camelCase")]
  OAuthCallback { url: String },
  #[serde(rename_all = "camelCase")]
  RecreateRequested { previous_switch_seq: u64 },
  #[serde(rename_all = "camelCase")]
  AppForegrounded {},
  #[serde(rename_all = "camelCase")]
  UpdateProgress {
    stage: String,
    downloaded: u64,
    #[serde(default)]
    total: Option<u64>,
    #[serde(default)]
    percent: Option<u8>,
    message: String,
  },
  #[serde(rename_all = "camelCase")]
  SessionLoggedOut {
    provider_id: String,
    uuid: String,
    switch_seq: u64,
    view_instance_id: u64,
  },
  #[serde(rename_all = "camelCase")]
  DesktopActionRequested {
    switch_seq: u64,
    view_instance_id: u64,
    request_id: String,
    raw_json: String,
    approved_by_user: bool,
  },
  #[serde(rename_all = "camelCase")]
  BypassNetworkChanged {
    network_handle: String,
    #[serde(default)]
    vpn_active: bool,
  },
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileFetchTextResponse {
  pub status: u16,
  pub body: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AndroidInstallApkResponse {
  pub status: String,
  pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileImportedCookie {
  pub name: String,
  pub value: String,
  pub domain: String,
  pub path: String,
  pub secure: bool,
  pub http_only: bool,
  pub same_site: Option<String>,
  pub max_age_secs: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileExportedCookie {
  pub name: String,
  pub value: String,
  pub domain: String,
  pub path: String,
  pub secure: bool,
  pub http_only: bool,
  pub same_site: Option<String>,
  pub max_age_secs: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileDeviceIdentity {
  pub device_id: String,
  pub device_name: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MobileScanQrResponse {
  pub content: String,
  pub cancelled: bool,
}

#[derive(Debug, Clone, Default)]
pub struct AndroidBypassNetworkInfo {
  pub vpn_active: bool,
  pub network_handle: u64,
  pub interface_name: String,
}

// ---------------------------------------------------------------------------
// cookie jar
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct JarCookie {
  name: String,
  value: String,
  domain: String,
  path: String,
  #[serde(default)]
  secure: bool,
  #[serde(default)]
  http_only: bool,
  #[serde(default)]
  same_site: Option<String>,
  #[serde(default)]
  max_age_secs: Option<i64>,
  /// Absolute expiry (unix seconds), None = session cookie.
  #[serde(default)]
  expires_at: Option<i64>,
}

fn data_dir(app: &tauri::AppHandle) -> PathBuf {
  app.path().app_data_dir().unwrap_or_else(|_| PathBuf::from("."))
}

fn jar_path(app: &tauri::AppHandle, uuid: &str) -> PathBuf {
  data_dir(app).join("cookie-jars").join(format!("{uuid}.json"))
}

fn load_jar(app: &tauri::AppHandle, uuid: &str) -> Vec<JarCookie> {
  let path = jar_path(app, uuid);
  match std::fs::read_to_string(&path) {
    Ok(raw) => serde_json::from_str(&raw).unwrap_or_default(),
    Err(_) => Vec::new(),
  }
}

fn save_jar(app: &tauri::AppHandle, uuid: &str, cookies: &[JarCookie]) -> Result<(), String> {
  let path = jar_path(app, uuid);
  if let Some(parent) = path.parent() {
    std::fs::create_dir_all(parent).map_err(|e| format!("创建 Cookie 目录失败: {e}"))?;
  }
  let raw = serde_json::to_string_pretty(cookies).map_err(|e| e.to_string())?;
  std::fs::write(&path, raw).map_err(|e| format!("写入 Cookie 失败: {e}"))
}

fn now_secs() -> i64 {
  std::time::SystemTime::now()
    .duration_since(std::time::UNIX_EPOCH)
    .map(|d| d.as_secs() as i64)
    .unwrap_or(0)
}

fn normalize_domain(d: &str) -> String {
  d.trim().trim_start_matches('.').to_ascii_lowercase()
}

fn domain_matches(domain: &str, host: &str) -> bool {
  let d = normalize_domain(domain);
  let h = normalize_domain(host);
  if d.is_empty() || h.is_empty() {
    return false;
  }
  d == h || d.ends_with(&format!(".{h}")) || h.ends_with(&format!(".{d}"))
}

fn host_allowed(domain: &str, allowed_hosts: &[String]) -> bool {
  if allowed_hosts.is_empty() {
    return true;
  }
  allowed_hosts
    .iter()
    .any(|h| h == "*" || domain_matches(domain, h))
}

fn jar_to_exported(c: &JarCookie) -> MobileExportedCookie {
  MobileExportedCookie {
    name: c.name.clone(),
    value: c.value.clone(),
    domain: c.domain.clone(),
    path: c.path.clone(),
    secure: c.secure,
    http_only: c.http_only,
    same_site: c.same_site.clone(),
    max_age_secs: c.expires_at.map(|e| (e - now_secs()).max(0)),
  }
}

// ---------------------------------------------------------------------------
// API
// ---------------------------------------------------------------------------

fn same_site_from_cdp(raw: &str) -> Option<String> {
  match raw.trim().to_ascii_lowercase().as_str() {
    "lax" => Some("lax".to_string()),
    "strict" => Some("strict".to_string()),
    "none" => Some("none".to_string()),
    _ => None,
  }
}

fn same_site_to_cdp(raw: &str) -> &'static str {
  match raw.trim().to_ascii_lowercase().as_str() {
    "strict" => "Strict",
    "none" => "None",
    _ => "Lax",
  }
}

pub async fn export_profile_cookies(
  app: &tauri::AppHandle,
  uuid: &str,
  allowed_hosts: Vec<String>,
  _urls: Vec<String>,
) -> Result<Vec<MobileExportedCookie>, String> {
  let now = now_secs();
  // Prefer cookies from the running account browser (Chromium is the source of
  // truth once the profile has been opened).
  if let Some(live) = crate::server_rt::browser::live_cookies(app, uuid).await {
    let out: Vec<MobileExportedCookie> = live
      .iter()
      .filter_map(|c| {
        let name = c.get("name")?.as_str()?.to_string();
        let value = c.get("value").and_then(|v| v.as_str()).unwrap_or("").to_string();
        let domain = c.get("domain").and_then(|v| v.as_str()).unwrap_or("").to_string();
        if name.trim().is_empty() || !host_allowed(&domain, &allowed_hosts) {
          return None;
        }
        let max_age = c
          .get("expires")
          .and_then(|v| v.as_f64())
          .map(|e| (e as i64 - now).max(0));
        Some(MobileExportedCookie {
          name,
          value,
          domain,
          path: c.get("path").and_then(|v| v.as_str()).unwrap_or("/").to_string(),
          secure: c.get("secure").and_then(|v| v.as_bool()).unwrap_or(false),
          http_only: c.get("httpOnly").and_then(|v| v.as_bool()).unwrap_or(false),
          same_site: c
            .get("sameSite")
            .and_then(|v| v.as_str())
            .and_then(|s| same_site_from_cdp(s)),
          max_age_secs: max_age,
        })
      })
      .collect();
    if std::env::var("MAAM_DEBUG").ok().as_deref() == Some("1") {
      eprintln!(
        "[maam] export_profile_cookies uuid={uuid} live=true out={} hosts={:?}",
        out.len(),
        allowed_hosts
      );
    }
    if !out.is_empty() {
      return Ok(out);
    }
  }
  let jar = load_jar(app, uuid);
  if std::env::var("MAAM_DEBUG").ok().as_deref() == Some("1") {
    eprintln!(
      "[maam] export_profile_cookies uuid={uuid} live=none jar={}",
      jar.len()
    );
  }
  Ok(
    jar
      .iter()
      .filter(|c| c.expires_at.map_or(true, |e| e > now))
      .filter(|c| host_allowed(&c.domain, &allowed_hosts))
      .map(jar_to_exported)
      .collect(),
  )
}

/// Cookie specs from the JSON jar rendered as CDP `Network.setCookie` params,
/// used to seed a freshly launched account browser.
pub fn jar_cdp_set_cookies(app: &tauri::AppHandle, uuid: &str) -> Vec<serde_json::Value> {
  let now = now_secs();
  let jar = load_jar(app, uuid);
  jar
    .iter()
    .filter(|c| !c.name.trim().is_empty())
    .map(|c| {
      let mut v = serde_json::json!({
        "name": c.name,
        "value": c.value,
        "path": if c.path.trim().is_empty() { "/" } else { c.path.as_str() },
        "secure": c.secure,
        "httpOnly": c.http_only,
      });
      if !c.domain.trim().is_empty() {
        v["domain"] = serde_json::json!(c.domain);
      } else {
        v["url"] = serde_json::json!("https://placeholder.invalid/");
      }
      if let Some(ss) = c.same_site.as_deref() {
        v["sameSite"] = serde_json::json!(same_site_to_cdp(ss));
      }
      if let Some(e) = c.expires_at {
        if e > now {
          v["expires"] = serde_json::json!(e as f64);
        }
      }
      v
    })
    .collect()
}

pub async fn import_profile_cookies(
  app: &tauri::AppHandle,
  uuid: &str,
  _url: &str,
  _cookies: Vec<String>,
  cookie_specs: Vec<MobileImportedCookie>,
  clear_hosts: Vec<String>,
) -> Result<(), String> {
  let mut jar = load_jar(app, uuid);
  let now = now_secs();
  if !clear_hosts.is_empty() {
    jar.retain(|c| !clear_hosts.iter().any(|h| domain_matches(&c.domain, h)));
  }
  for spec in cookie_specs.iter() {
    if spec.name.trim().is_empty() {
      continue;
    }
    let domain = if spec.domain.trim().is_empty() {
      String::new()
    } else {
      spec.domain.trim().to_string()
    };
    let path = if spec.path.trim().is_empty() {
      "/".to_string()
    } else {
      spec.path.trim().to_string()
    };
    jar.retain(|c| !(c.name == spec.name.trim() && c.domain == domain && c.path == path));
    jar.push(JarCookie {
      name: spec.name.trim().to_string(),
      value: spec.value.clone(),
      domain,
      path,
      secure: spec.secure,
      http_only: spec.http_only,
      same_site: spec.same_site.clone(),
      max_age_secs: spec.max_age_secs,
      expires_at: spec.max_age_secs.map(|s| now + s),
    });
  }
  save_jar(app, uuid, &jar)?;
  // Push into the running account browser (if any) so the page sees them now.
  if !clear_hosts.is_empty() {
    crate::server_rt::browser::clear_live_cookies(app, uuid, clear_hosts).await;
  }
  let live: Vec<serde_json::Value> = cookie_specs
    .into_iter()
    .filter(|s| !s.name.trim().is_empty())
    .map(|s| {
      let mut v = serde_json::json!({
        "name": s.name.trim(),
        "value": s.value,
        "path": if s.path.trim().is_empty() { "/" } else { s.path.trim() },
        "secure": s.secure,
        "httpOnly": s.http_only,
      });
      if !s.domain.trim().is_empty() {
        v["domain"] = serde_json::json!(s.domain.trim());
      }
      if let Some(ss) = s.same_site.as_deref() {
        v["sameSite"] = serde_json::json!(same_site_to_cdp(ss));
      }
      v
    })
    .collect();
  if !live.is_empty() {
    crate::server_rt::browser::set_live_cookies(app, uuid, live).await;
  }
  Ok(())
}

pub async fn copy_profile_cookie(
  _app: &tauri::AppHandle,
  _uuid: &str,
  _url: &str,
  text: Option<String>,
) -> Result<(), String> {
  if let Some(t) = text {
    let dir = dirs_clipboard_dir();
    let _ = std::fs::create_dir_all(&dir);
    let _ = std::fs::write(dir.join("last-cookie.txt"), t);
  }
  Ok(())
}

fn dirs_clipboard_dir() -> PathBuf {
  PathBuf::from("/tmp/maam-clipboard")
}

pub async fn set_ui_language(_app: &tauri::AppHandle, _english: bool) -> Result<(), String> {
  Ok(())
}

pub async fn set_ui_theme(_app: &tauri::AppHandle, _dark: bool) -> Result<(), String> {
  Ok(())
}

pub async fn check_capabilities(app: &tauri::AppHandle) -> Result<MobileCapabilitiesResponse, String> {
  // Each account profile is an isolated Chromium profile directory on the VPS.
  let profiles_dir = data_dir(app).join("browser-profiles");
  let mut profile_names = Vec::new();
  if let Ok(entries) = std::fs::read_dir(&profiles_dir) {
    for entry in entries.flatten() {
      if entry.path().is_dir() {
        if let Some(name) = entry.file_name().to_str() {
          profile_names.push(name.to_string());
        }
      }
    }
  }
  Ok(MobileCapabilitiesResponse {
    multi_profile_supported: true,
    profile_names,
  })
}

pub async fn subscribe_events(
  _app: &tauri::AppHandle,
  channel: Channel<serde_json::Value>,
) -> Result<(), String> {
  crate::server_rt::browser::set_event_channel(channel);
  Ok(())
}

/// Push a MobileSessionEvent through the subscribed channel (used by the
/// server-side browser layer once CDP automation is active).
pub fn emit_session_event(evt: &MobileSessionEvent) {
  if let Ok(json) = serde_json::to_string(evt) {
    crate::server_rt::browser::send_event_json(json);
  }
}

pub async fn open_account_session(
  app: &tauri::AppHandle,
  payload: OpenMobileAccountPayload,
) -> Result<(), String> {
  crate::server_rt::browser::open_account_session(app, payload).await
}

pub async fn update_account_title(
  app: &tauri::AppHandle,
  switch_seq: u64,
  title: &str,
) -> Result<(), String> {
  crate::server_rt::browser::update_account_title(app, switch_seq, title);
  Ok(())
}

pub async fn eval_active_webview_js(
  app: &tauri::AppHandle,
  switch_seq: u64,
  script: &str,
) -> Result<(), String> {
  crate::server_rt::browser::eval_active_webview_js(app, switch_seq, script).await
}

pub async fn close_active_session(app: &tauri::AppHandle, switch_seq: u64) -> Result<(), String> {
  crate::server_rt::browser::close_active_session(app, switch_seq).await;
  Ok(())
}

pub async fn delete_profile(app: &tauri::AppHandle, uuid: &str) -> Result<(), String> {
  let _ = std::fs::remove_file(jar_path(app, uuid));
  crate::server_rt::browser::delete_profile(app, uuid).await;
  Ok(())
}

/// True for OAuth authorize URLs that must complete inside the server-side
/// account browser (their redirect targets localhost listeners on the server,
/// or their cookies have to land in the account profile).
fn looks_like_server_oauth(url: &str) -> bool {
  let lower = url.to_ascii_lowercase();
  let parsed = url::Url::parse(url).ok();
  let host = parsed
    .as_ref()
    .and_then(|u| u.host_str())
    .map(|h| h.to_ascii_lowercase())
    .unwrap_or_default();
  if matches!(
    host.as_str(),
    "accounts.google.com"
      | "auth.openai.com"
      | "auth0.openai.com"
      | "login.microsoftonline.com"
      | "login.live.com"
      | "cue.im"
      | "www.cue.im"
  ) {
    return true;
  }
  if lower.contains("redirect_uri=")
    && (lower.contains("localhost") || lower.contains("127.0.0.1"))
  {
    return true;
  }
  false
}

pub async fn open_external_url(app: &tauri::AppHandle, url: &str) -> Result<(), String> {
  // OAuth flows run in the server account browser; ordinary links open in the
  // user's own browser (a new tab in the UI).
  if looks_like_server_oauth(url) && crate::server_rt::browser::navigate_active(url) {
    return Ok(());
  }
  crate::server_rt::browser::broadcast_open_url(app, url);
  Ok(())
}

pub async fn open_auth_tab(app: &tauri::AppHandle, url: &str) -> Result<(), String> {
  if crate::server_rt::browser::navigate_active(url) {
    return Ok(());
  }
  crate::server_rt::browser::broadcast_open_url(app, url);
  Ok(())
}

pub async fn authenticate_web_session(
  _app: &tauri::AppHandle,
  _url: &str,
  _callback_scheme: &str,
  _ephemeral: bool,
) -> Result<String, String> {
  Err("服务器版不支持原生 Web 认证会话".to_string())
}

pub async fn fetch_text(
  _app: &tauri::AppHandle,
  url: &str,
  user_agent: &str,
  accept: Option<&str>,
) -> Result<MobileFetchTextResponse, String> {
  let client = crate::platform::new_reqwest_client_builder()
    .timeout(std::time::Duration::from_secs(20))
    .build()
    .map_err(|e| format!("初始化 HTTP 客户端失败: {e}"))?;
  let mut req = client.get(url).header("User-Agent", user_agent);
  if let Some(acc) = accept {
    req = req.header("Accept", acc);
  }
  let resp = req.send().await.map_err(|e| format!("请求失败: {e}"))?;
  let status = resp.status().as_u16();
  let body = resp.text().await.map_err(|e| format!("读取响应失败: {e}"))?;
  Ok(MobileFetchTextResponse { status, body })
}

pub async fn http_request(
  _app: &tauri::AppHandle,
  method: &str,
  url: &str,
  headers: HashMap<String, String>,
  body: Option<String>,
) -> Result<MobileFetchTextResponse, String> {
  let client = crate::platform::new_reqwest_client_builder()
    .timeout(std::time::Duration::from_secs(30))
    .build()
    .map_err(|e| format!("初始化 HTTP 客户端失败: {e}"))?;
  let m = reqwest::Method::from_bytes(method.to_uppercase().as_bytes())
    .map_err(|_| format!("无效的请求方法: {method}"))?;
  let mut req = client.request(m, url);
  for (k, v) in headers {
    req = req.header(k, v);
  }
  if let Some(b) = body {
    req = req.body(b);
  }
  let resp = req.send().await.map_err(|e| format!("请求失败: {e}"))?;
  let status = resp.status().as_u16();
  let text = resp.text().await.map_err(|e| format!("读取响应失败: {e}"))?;
  Ok(MobileFetchTextResponse { status, body: text })
}

pub async fn get_device_identity(app: &tauri::AppHandle) -> Result<MobileDeviceIdentity, String> {
  let path = data_dir(app).join("device-identity.json");
  if let Ok(raw) = std::fs::read_to_string(&path) {
    if let Ok(ident) = serde_json::from_str::<MobileDeviceIdentity>(&raw) {
      return Ok(ident);
    }
  }
  let hostname = std::fs::read_to_string("/etc/hostname")
    .map(|s| s.trim().to_string())
    .unwrap_or_else(|_| "maam-server".to_string());
  let ident = MobileDeviceIdentity {
    device_id: format!("srv-{}", uuid::Uuid::new_v4().simple()),
    device_name: hostname,
  };
  let _ = std::fs::create_dir_all(&data_dir(app));
  let _ = std::fs::write(
    &path,
    serde_json::to_string_pretty(&ident).unwrap_or_default(),
  );
  Ok(ident)
}

pub async fn ensure_local_network_permission(_app: &tauri::AppHandle) -> Result<bool, String> {
  Ok(true)
}

pub async fn scan_qr_code(_app: &tauri::AppHandle) -> Result<MobileScanQrResponse, String> {
  Err("服务器版无法调用摄像头扫码，请手动粘贴内容".to_string())
}

pub async fn save_download(
  app: &tauri::AppHandle,
  source: &Path,
  filename: &str,
  _mime_type: &str,
) -> Result<String, String> {
  let dir = data_dir(app).join("downloads");
  std::fs::create_dir_all(&dir).map_err(|e| format!("创建下载目录失败: {e}"))?;
  let safe_name: String = filename
    .chars()
    .map(|c| if std::path::is_separator(c) || c == '\0' { '_' } else { c })
    .collect();
  let dest = dir.join(if safe_name.trim().is_empty() {
    "download.bin".to_string()
  } else {
    safe_name
  });
  std::fs::copy(source, &dest).map_err(|e| format!("保存下载失败: {e}"))?;
  Ok(dest.to_string_lossy().to_string())
}

pub async fn get_bypass_network(_app: &tauri::AppHandle) -> Result<AndroidBypassNetworkInfo, String> {
  Err("服务器版没有 Android 旁路网络".to_string())
}

pub async fn download_and_install_apk(
  _app: &tauri::AppHandle,
  _url: &str,
  _sha256: Option<&str>,
  _filename: &str,
  _user_agent: &str,
) -> Result<AndroidInstallApkResponse, String> {
  Err("服务器版不支持安装 APK".to_string())
}
