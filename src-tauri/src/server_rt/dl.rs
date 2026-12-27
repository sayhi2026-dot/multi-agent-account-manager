//! Short-lived download links: `/api/dl/<id>/<name>` streams a file from the
//! server (saved chat media / files downloaded by the account browser).

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Mutex, OnceLock};

use axum::body::{Body, Bytes};
use axum::extract::Path as AxPath;
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};

static REGISTRY: OnceLock<Mutex<HashMap<String, (PathBuf, String)>>> = OnceLock::new();

fn reg() -> &'static Mutex<HashMap<String, (PathBuf, String)>> {
  REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn sanitize_filename(raw: &str) -> String {
  let cleaned: String = raw
    .chars()
    .map(|c| match c {
      '/' | '\\' | '\0' | '\r' | '\n' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
      _ => c,
    })
    .collect();
  let trimmed = cleaned.trim().trim_matches('.').to_string();
  if trimmed.is_empty() {
    "download.bin".to_string()
  } else {
    trimmed.chars().take(180).collect()
  }
}

fn percent_encode(raw: &str) -> String {
  let mut out = String::new();
  for b in raw.as_bytes() {
    let c = *b as char;
    if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '~') {
      out.push(c);
    } else {
      out.push_str(&format!("%{:02X}", b));
    }
  }
  out
}

/// Register a server-side file for browser download and return its URL path.
pub fn register(path: PathBuf, name: Option<&str>) -> String {
  let id = {
    let mut buf = [0u8; 12];
    use rand::RngCore;
    rand::rngs::OsRng.fill_bytes(&mut buf);
    buf.iter().map(|b| format!("{b:02x}")).collect::<String>()
  };
  let filename = sanitize_filename(
    name.filter(|n| !n.trim().is_empty()).unwrap_or_else(|| {
      path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("download.bin")
    }),
  );
  reg()
    .lock()
    .unwrap_or_else(|e| e.into_inner())
    .insert(id.clone(), (path, filename.clone()));
  format!("/api/dl/{id}/{}", percent_encode(&filename))
}

fn content_type_for(name: &str) -> &'static str {
  let lower = name.to_ascii_lowercase();
  if lower.ends_with(".mp4") {
    "video/mp4"
  } else if lower.ends_with(".webm") {
    "video/webm"
  } else if lower.ends_with(".mov") {
    "video/quicktime"
  } else if lower.ends_with(".mp3") {
    "audio/mpeg"
  } else if lower.ends_with(".wav") {
    "audio/wav"
  } else if lower.ends_with(".jpg") || lower.ends_with(".jpeg") {
    "image/jpeg"
  } else if lower.ends_with(".png") {
    "image/png"
  } else if lower.ends_with(".gif") {
    "image/gif"
  } else if lower.ends_with(".webp") {
    "image/webp"
  } else if lower.ends_with(".pdf") {
    "application/pdf"
  } else if lower.ends_with(".zip") {
    "application/zip"
  } else if lower.ends_with(".json") {
    "application/json"
  } else if lower.ends_with(".md") || lower.ends_with(".txt") {
    "text/plain; charset=utf-8"
  } else {
    "application/octet-stream"
  }
}

pub async fn handle_download(AxPath((id, name)): AxPath<(String, String)>) -> Response {
  let entry = reg()
    .lock()
    .unwrap_or_else(|e| e.into_inner())
    .get(&id)
    .cloned();
  let Some((path, filename)) = entry else {
    return (StatusCode::NOT_FOUND, "下载链接已失效").into_response();
  };
  let file = match tokio::fs::File::open(&path).await {
    Ok(f) => f,
    Err(_) => return (StatusCode::NOT_FOUND, "文件不存在").into_response(),
  };
  let len = file.metadata().await.map(|m| m.len()).ok();
  let stream = futures_util::stream::unfold(file, |mut f| async move {
    use tokio::io::AsyncReadExt;
    let mut buf = vec![0u8; 128 * 1024];
    match f.read(&mut buf).await {
      Ok(0) => None,
      Ok(n) => {
        buf.truncate(n);
        Some((Ok::<Bytes, std::io::Error>(Bytes::from(buf)), f))
      }
      Err(err) => Some((Err(err), f)),
    }
  });
  let mut headers = HeaderMap::new();
  let ct = content_type_for(&filename);
  headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(ct));
  let disp = format!(
    "attachment; filename=\"{}\"; filename*=UTF-8''{}",
    filename.replace('"', "_"),
    percent_encode(&filename)
  );
  if let Ok(hv) = HeaderValue::from_str(&disp) {
    headers.insert(header::CONTENT_DISPOSITION, hv);
  }
  if let Some(len) = len {
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
  }
  let _ = name;
  (headers, Body::from_stream(stream)).into_response()
}
