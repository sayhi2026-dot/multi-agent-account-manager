//! Server-mode compatibility shim for the `tauri` crate.
//!
//! The desktop app talks to tauri for windows/webviews, the event bus and
//! app paths. In the browser/server build those are provided here: `AppHandle`
//! carries a data dir + a broadcast event bus (consumed by the HTTP server's
//! WebSocket), `Webview` handles are inert/pluggable, and `State` is a thin
//! reference wrapper.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::marker::PhantomData;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use serde::Serialize;
use tokio::sync::broadcast;
use url::Url;

pub use http;
pub use tauri_macros::{command, mobile_entry_point};

// ---------------------------------------------------------------------------
// error
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum Error {
  Runtime(String),
  Other(String),
}

impl std::fmt::Display for Error {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    match self {
      Error::Runtime(m) => write!(f, "runtime error: {m}"),
      Error::Other(m) => write!(f, "{m}"),
    }
  }
}

impl std::error::Error for Error {}

impl From<String> for Error {
  fn from(v: String) -> Self {
    Error::Other(v)
  }
}

impl From<&str> for Error {
  fn from(v: &str) -> Self {
    Error::Other(v.to_string())
  }
}

impl From<Error> for String {
  fn from(v: Error) -> String {
    v.to_string()
  }
}

impl From<std::io::Error> for Error {
  fn from(v: std::io::Error) -> Self {
    Error::Other(v.to_string())
  }
}

// ---------------------------------------------------------------------------
// runtime marker
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
pub struct Runtime;

pub type Wry = Runtime;

#[derive(Clone, Copy, Debug)]
pub enum Theme {
  Light,
  Dark,
}

#[derive(Clone, Copy, Debug)]
pub enum TitleBarStyle {
  Visible,
  Transparent,
  Overlay,
}

// ---------------------------------------------------------------------------
// async runtime
// ---------------------------------------------------------------------------

pub mod async_runtime {
  use std::future::Future;
  use std::sync::OnceLock;
  use tokio::runtime::Handle;

  static RT: OnceLock<Handle> = OnceLock::new();

  pub type JoinHandle<T> = tokio::task::JoinHandle<T>;

  pub fn set(handle: Handle) {
    let _ = RT.set(handle);
  }

  fn handle() -> Handle {
    if let Some(h) = RT.get() {
      return h.clone();
    }
    match Handle::try_current() {
      Ok(h) => h,
      Err(_) => panic!("tauri shim: no tokio runtime available"),
    }
  }

  pub fn spawn<F>(future: F) -> JoinHandle<F::Output>
  where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
  {
    handle().spawn(future)
  }

  pub fn spawn_blocking<F, T>(f: F) -> JoinHandle<T>
  where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
  {
    handle().spawn_blocking(f)
  }
}

// ---------------------------------------------------------------------------
// geometry
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, Default)]
pub struct PhysicalPosition<T = f64> {
  pub x: T,
  pub y: T,
}

impl<T> PhysicalPosition<T> {
  pub fn new(x: T, y: T) -> Self {
    Self { x, y }
  }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LogicalPosition<T = f64> {
  pub x: T,
  pub y: T,
}

impl<T> LogicalPosition<T> {
  pub fn new(x: T, y: T) -> Self {
    Self { x, y }
  }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct PhysicalSize<T = f64> {
  pub width: T,
  pub height: T,
}

impl<T> PhysicalSize<T> {
  pub fn new(width: T, height: T) -> Self {
    Self { width, height }
  }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct LogicalSize<T = f64> {
  pub width: T,
  pub height: T,
}

impl<T> LogicalSize<T> {
  pub fn new(width: T, height: T) -> Self {
    Self { width, height }
  }
}

#[derive(Clone, Copy, Debug)]
pub enum Position {
  Physical(PhysicalPosition<i32>),
  Logical(LogicalPosition<f64>),
}

impl From<PhysicalPosition<i32>> for Position {
  fn from(v: PhysicalPosition<i32>) -> Self {
    Position::Physical(v)
  }
}

impl From<LogicalPosition<f64>> for Position {
  fn from(v: LogicalPosition<f64>) -> Self {
    Position::Logical(v)
  }
}

#[derive(Clone, Copy, Debug)]
pub enum Size {
  Physical(PhysicalSize<u32>),
  Logical(LogicalSize<f64>),
}

impl From<PhysicalSize<u32>> for Size {
  fn from(v: PhysicalSize<u32>) -> Self {
    Size::Physical(v)
  }
}

impl From<LogicalSize<f64>> for Size {
  fn from(v: LogicalSize<f64>) -> Self {
    Size::Logical(v)
  }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Rect {
  pub position: Position,
  pub size: Size,
}

impl Default for Position {
  fn default() -> Self {
    Position::Physical(PhysicalPosition::new(0, 0))
  }
}

impl Default for Size {
  fn default() -> Self {
    Size::Physical(PhysicalSize::new(0, 0))
  }
}

// ---------------------------------------------------------------------------
// paths / config
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct AppConfig {
  pub identifier: String,
  pub version: String,
}

#[derive(Clone, Debug, Default)]
pub struct PackageInfo {
  pub name: String,
  pub version: String,
}

impl PackageInfo {
  pub fn version(&self) -> &str {
    &self.version
  }
  pub fn name(&self) -> &str {
    &self.name
  }
}

#[derive(Clone, Debug)]
pub struct PathResolver {
  root: PathBuf,
  home: PathBuf,
}

impl PathResolver {
  fn sub(&self, name: &str) -> Result<PathBuf, Error> {
    Ok(self.root.join(name))
  }
  pub fn app_data_dir(&self) -> Result<PathBuf, Error> {
    Ok(self.root.clone())
  }
  pub fn app_config_dir(&self) -> Result<PathBuf, Error> {
    self.sub("config")
  }
  pub fn app_local_data_dir(&self) -> Result<PathBuf, Error> {
    self.sub("local")
  }
  pub fn app_cache_dir(&self) -> Result<PathBuf, Error> {
    self.sub("cache")
  }
  pub fn app_log_dir(&self) -> Result<PathBuf, Error> {
    self.sub("logs")
  }
  pub fn resource_dir(&self) -> Result<PathBuf, Error> {
    Ok(self.root.clone())
  }
  pub fn home_dir(&self) -> Result<PathBuf, Error> {
    Ok(self.home.clone())
  }
  pub fn download_dir(&self) -> Result<PathBuf, Error> {
    Ok(self.root.join("downloads"))
  }
  pub fn desktop_dir(&self) -> Result<PathBuf, Error> {
    Ok(self.root.join("desktop"))
  }
  pub fn document_dir(&self) -> Result<PathBuf, Error> {
    Ok(self.root.join("documents"))
  }
  pub fn picture_dir(&self) -> Result<PathBuf, Error> {
    Ok(self.root.join("pictures"))
  }
  pub fn video_dir(&self) -> Result<PathBuf, Error> {
    Ok(self.root.join("videos"))
  }
  pub fn audio_dir(&self) -> Result<PathBuf, Error> {
    Ok(self.root.join("audio"))
  }
  pub fn temp_dir(&self) -> Result<PathBuf, Error> {
    Ok(self.root.join("tmp"))
  }
}

// ---------------------------------------------------------------------------
// ipc
// ---------------------------------------------------------------------------

pub mod ipc {
  use super::Error;
  use std::sync::Arc;

  pub enum InvokeResponseBody {
    Json(String),
    Raw(Vec<u8>),
  }

  pub struct Channel<T = serde_json::Value> {
    handler: Arc<dyn Fn(InvokeResponseBody) -> Result<(), Error> + Send + Sync>,
    _marker: std::marker::PhantomData<fn(T)>,
  }

  impl<T> Clone for Channel<T> {
    fn clone(&self) -> Self {
      Self {
        handler: self.handler.clone(),
        _marker: std::marker::PhantomData,
      }
    }
  }

  impl<T> Channel<T> {
    pub fn new<F>(handler: F) -> Self
    where
      F: Fn(InvokeResponseBody) -> Result<(), Error> + Send + Sync + 'static,
    {
      Self {
        handler: Arc::new(handler),
        _marker: std::marker::PhantomData,
      }
    }

    pub fn send(&self, body: InvokeResponseBody) -> Result<(), Error> {
      (self.handler)(body)
    }
  }
}

// ---------------------------------------------------------------------------
// image
// ---------------------------------------------------------------------------

pub mod image {
  use super::Error;
  use std::sync::Arc;

  #[derive(Clone)]
  pub struct Image {
    pub bytes: Arc<Vec<u8>>,
    pub width: u32,
    pub height: u32,
  }

  impl Image {
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, Error> {
      Ok(Self {
        bytes: Arc::new(bytes.to_vec()),
        width: 0,
        height: 0,
      })
    }
    pub fn from_path<P: AsRef<std::path::Path>>(path: P) -> Result<Self, Error> {
      let bytes = std::fs::read(path.as_ref())?;
      Ok(Self {
        bytes: Arc::new(bytes),
        width: 0,
        height: 0,
      })
    }
    pub fn rgba(&self) -> &[u8] {
      &self.bytes
    }
  }
}

// ---------------------------------------------------------------------------
// utils
// ---------------------------------------------------------------------------

pub mod utils {
  pub mod config {
    #[derive(Clone, Copy, Debug, Default)]
    pub enum BackgroundThrottlingPolicy {
      #[default]
      Disabled,
      Suspend,
      Throttle,
    }
  }
}

// ---------------------------------------------------------------------------
// events
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, serde::Serialize)]
pub struct EventEnvelope {
  pub event: String,
  pub payload: serde_json::Value,
}

#[derive(Clone, Debug)]
pub enum EventTarget {
  Any,
  AnyLabel(String),
  App,
}

impl From<&str> for EventTarget {
  fn from(v: &str) -> Self {
    EventTarget::AnyLabel(v.to_string())
  }
}

impl From<String> for EventTarget {
  fn from(v: String) -> Self {
    EventTarget::AnyLabel(v)
  }
}

impl From<&String> for EventTarget {
  fn from(v: &String) -> Self {
    EventTarget::AnyLabel(v.clone())
  }
}

// ---------------------------------------------------------------------------
// app handle
// ---------------------------------------------------------------------------

struct AppInner {
  data_dir: PathBuf,
  events: broadcast::Sender<EventEnvelope>,
  states: Mutex<HashMap<TypeId, &'static (dyn Any + Send + Sync)>>,
  webviews: Mutex<HashMap<String, Webview>>,
  icon: OnceLock<Option<image::Image>>,
}

#[derive(Clone)]
pub struct AppHandle {
  inner: Arc<AppInner>,
}

impl AppHandle {
  pub fn new(data_dir: PathBuf) -> Self {
    let (tx, _rx) = broadcast::channel(1024);
    Self {
      inner: Arc::new(AppInner {
        data_dir,
        events: tx,
        states: Mutex::new(HashMap::new()),
        webviews: Mutex::new(HashMap::new()),
        icon: OnceLock::new(),
      }),
    }
  }

  pub fn handle(&self) -> &AppHandle {
    self
  }

  pub fn data_dir(&self) -> PathBuf {
    self.inner.data_dir.clone()
  }

  pub fn event_sender(&self) -> broadcast::Sender<EventEnvelope> {
    self.inner.events.clone()
  }

  pub fn broadcast_event(&self, event: &str, payload: serde_json::Value) {
    let _ = self.inner.events.send(EventEnvelope {
      event: event.to_string(),
      payload,
    });
  }

  pub fn config(&self) -> AppConfig {
    AppConfig {
      identifier: "com.ldjx.accountmanager".to_string(),
      version: env!("CARGO_PKG_VERSION").to_string(),
    }
  }

  pub fn package_info(&self) -> PackageInfo {
    PackageInfo {
      name: "叠号".to_string(),
      version: env!("CARGO_PKG_VERSION").to_string(),
    }
  }

  pub fn exit(&self, code: i32) -> ! {
    std::process::exit(code);
  }

  pub fn run_on_main_thread<F: FnOnce() + Send + 'static>(&self, f: F) -> Result<(), Error> {
    f();
    Ok(())
  }

  pub fn default_window_icon(&self) -> Option<&image::Image> {
    self
      .inner
      .icon
      .get_or_init(|| Some(image::Image::from_bytes(&[]).ok()?))
      .as_ref()
  }

  pub fn manage<T: Send + Sync + 'static>(&self, state: T) -> bool {
    let leaked: &'static T = Box::leak(Box::new(state));
    let mut map = self.inner.states.lock().unwrap_or_else(|e| e.into_inner());
    map.insert(TypeId::of::<T>(), leaked as &'static (dyn Any + Send + Sync));
    true
  }

  pub fn state<T: Send + Sync + 'static>(&self) -> State<'_, T> {
    self
      .try_state::<T>()
      .expect("tauri shim: state not managed")
  }

  pub fn try_state<T: Send + Sync + 'static>(&self) -> Option<State<'_, T>> {
    let map = self.inner.states.lock().unwrap_or_else(|e| e.into_inner());
    let got = map.get(&TypeId::of::<T>()).copied();
    drop(map);
    let r: &'static (dyn Any + Send + Sync) = got?;
    r.downcast_ref::<T>().map(|v| State { inner: v })
  }

  pub fn get_webview(&self, label: &str) -> Option<Webview> {
    self
      .inner
      .webviews
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .get(label)
      .cloned()
  }

  pub fn webviews(&self) -> Vec<(String, Webview)> {
    self
      .inner
      .webviews
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .iter()
      .map(|(k, v)| (k.clone(), v.clone()))
      .collect()
  }

  pub fn register_webview(&self, wv: Webview) {
    self
      .inner
      .webviews
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .insert(wv.label().to_string(), wv);
  }

  pub fn remove_webview(&self, label: &str) {
    self
      .inner
      .webviews
      .lock()
      .unwrap_or_else(|e| e.into_inner())
      .remove(label);
  }

  pub fn get_window(&self, label: &str) -> Option<Window> {
    if label == "main" {
      Some(Window {
        label: label.to_string(),
        app: self.clone(),
      })
    } else {
      None
    }
  }

  pub fn get_webview_window(&self, label: &str) -> Option<WebviewWindow> {
    self.get_window(label).map(|w| WebviewWindow { inner: w })
  }

  pub fn windows(&self) -> Vec<Window> {
    vec![Window {
      label: "main".to_string(),
      app: self.clone(),
    }]
  }
}

impl std::fmt::Debug for AppHandle {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("AppHandle")
      .field("data_dir", &self.inner.data_dir)
      .finish()
  }
}

#[derive(Clone)]
pub struct State<'r, T: Send + Sync + 'static> {
  inner: &'r T,
}

impl<'r, T: Send + Sync + 'static> State<'r, T> {
  pub fn inner(&self) -> &'r T {
    self.inner
  }
}

impl<'r, T: Send + Sync + 'static> State<'r, T> {
  pub fn from_ref(r: &'r T) -> Self {
    Self { inner: r }
  }
}

impl<'r, T: Send + Sync + 'static> std::ops::Deref for State<'r, T> {
  type Target = T;
  fn deref(&self) -> &T {
    self.inner
  }
}

// ---------------------------------------------------------------------------
// Manager / Emitter traits
// ---------------------------------------------------------------------------

pub trait Manager<R = Wry>: Sized {
  fn app_handle(&self) -> &AppHandle;

  fn path(&self) -> PathResolver {
    let dir = self.app_handle().data_dir();
    PathResolver {
      root: dir,
      home: std::env::var("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/root")),
    }
  }

  fn state<T: Send + Sync + 'static>(&self) -> State<'_, T> {
    self.app_handle().state::<T>()
  }

  fn try_state<T: Send + Sync + 'static>(&self) -> Option<State<'_, T>> {
    self.app_handle().try_state::<T>()
  }

  fn manage<T: Send + Sync + 'static>(&self, state: T) {
    let _ = self.app_handle().manage(state);
  }

  fn get_webview(&self, label: &str) -> Option<Webview> {
    self.app_handle().get_webview(label)
  }

  fn webviews(&self) -> Vec<(String, Webview)> {
    self.app_handle().webviews()
  }

  fn get_window(&self, label: &str) -> Option<Window> {
    self.app_handle().get_window(label)
  }

  fn get_webview_window(&self, label: &str) -> Option<WebviewWindow> {
    self.app_handle().get_webview_window(label)
  }

  fn windows(&self) -> Vec<Window> {
    self.app_handle().windows()
  }

  fn config(&self) -> AppConfig {
    self.app_handle().config()
  }
}

impl Manager<Wry> for AppHandle {
  fn app_handle(&self) -> &AppHandle {
    self
  }
}

pub trait Emitter<R = Wry> {
  fn emit<S: Serialize + Clone>(&self, event: &str, payload: S) -> Result<(), Error>;
  fn emit_to<I: Into<EventTarget>, S: Serialize + Clone>(
    &self,
    target: I,
    event: &str,
    payload: S,
  ) -> Result<(), Error>;
}

impl Emitter<Wry> for AppHandle {
  fn emit<S: Serialize + Clone>(&self, event: &str, payload: S) -> Result<(), Error> {
    let value = serde_json::to_value(payload).unwrap_or(serde_json::Value::Null);
    self.broadcast_event(event, value);
    Ok(())
  }

  fn emit_to<I: Into<EventTarget>, S: Serialize + Clone>(
    &self,
    target: I,
    event: &str,
    payload: S,
  ) -> Result<(), Error> {
    let _ = target.into();
    self.emit(event, payload)
  }
}

// ---------------------------------------------------------------------------
// webview
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub enum WebviewUrl {
  External(Url),
  App(PathBuf),
  CustomProtocol(String),
}

#[derive(Clone)]
pub struct Webview {
  inner: Arc<WebviewInner>,
}

struct WebviewInner {
  label: String,
  url: Mutex<String>,
  title: Mutex<String>,
  visible: AtomicBool,
}

impl std::fmt::Debug for Webview {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    f.debug_struct("Webview").field("label", &self.inner.label).finish()
  }
}

impl Webview {
  pub fn new_stub(label: &str) -> Self {
    Self {
      inner: Arc::new(WebviewInner {
        label: label.to_string(),
        url: Mutex::new(String::new()),
        title: Mutex::new(String::new()),
        visible: AtomicBool::new(true),
      }),
    }
  }

  pub fn label(&self) -> &str {
    &self.inner.label
  }

  pub fn eval(&self, js: &str) -> Result<(), Error> {
    let _ = js;
    Ok(())
  }

  pub fn url(&self) -> Result<Url, Error> {
    let raw = self.inner.url.lock().unwrap_or_else(|e| e.into_inner()).clone();
    Url::parse(&raw).map_err(|e| Error::Other(e.to_string()))
  }

  pub fn navigate(&self, url: Url) -> Result<(), Error> {
    *self.inner.url.lock().unwrap_or_else(|e| e.into_inner()) = url.to_string();
    Ok(())
  }

  pub fn close(&self) -> Result<(), Error> {
    self.inner.visible.store(false, Ordering::SeqCst);
    Ok(())
  }

  pub fn hide(&self) -> Result<(), Error> {
    self.inner.visible.store(false, Ordering::SeqCst);
    Ok(())
  }

  pub fn show(&self) -> Result<(), Error> {
    self.inner.visible.store(true, Ordering::SeqCst);
    Ok(())
  }

  pub fn set_focus(&self) -> Result<(), Error> {
    Ok(())
  }

  pub fn set_zoom(&self, _scale: f64) -> Result<(), Error> {
    Ok(())
  }

  pub fn set_bounds(&self, _rect: Rect) -> Result<(), Error> {
    Ok(())
  }

  pub fn window(&self) -> Window {
    Window {
      label: "main".to_string(),
      app: AppHandle::new(PathBuf::from(".")),
    }
  }
}

pub mod webview {
  pub use super::{Webview as TauriWebview, WebviewUrl};
}

// ---------------------------------------------------------------------------
// window
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Window {
  label: String,
  app: AppHandle,
}

impl Window {
  pub fn label(&self) -> &str {
    &self.label
  }
  pub fn show(&self) -> Result<(), Error> {
    Ok(())
  }
  pub fn hide(&self) -> Result<(), Error> {
    Ok(())
  }
  pub fn unminimize(&self) -> Result<(), Error> {
    Ok(())
  }
  pub fn minimize(&self) -> Result<(), Error> {
    Ok(())
  }
  pub fn set_focus(&self) -> Result<(), Error> {
    Ok(())
  }
  pub fn is_visible(&self) -> Result<bool, Error> {
    Ok(true)
  }
  pub fn is_focused(&self) -> Result<bool, Error> {
    Ok(true)
  }
  pub fn close(&self) -> Result<(), Error> {
    Ok(())
  }
  pub fn set_title(&self, _title: &str) -> Result<(), Error> {
    Ok(())
  }
  pub fn run_on_main_thread<F: FnOnce() + Send + 'static>(&self, f: F) -> Result<(), Error> {
    f();
    Ok(())
  }
}

impl Manager<Wry> for Window {
  fn app_handle(&self) -> &AppHandle {
    &self.app
  }
}

#[derive(Clone, Debug)]
pub struct WebviewWindow {
  inner: Window,
}

impl WebviewWindow {
  pub fn label(&self) -> &str {
    self.inner.label()
  }
}

pub mod window {
  pub use super::Window as Window;
}

// ---------------------------------------------------------------------------
// builder placeholder (desktop run() is excluded in server builds)
// ---------------------------------------------------------------------------

pub struct Builder<R = Wry> {
  _marker: PhantomData<R>,
}

impl<R> Builder<R> {
  pub fn default() -> Self {
    Self {
      _marker: PhantomData,
    }
  }
}

impl<R> Default for Builder<R> {
  fn default() -> Self {
    Self::default()
  }
}
