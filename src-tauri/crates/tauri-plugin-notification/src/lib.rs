//! Notification plugin shim: notifications are broadcast over the event bus so
//! the browser UI can raise a Web Notification.

use serde_json::json;
use tauri::{AppHandle, Error, Window, Webview};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PermissionState {
  Granted,
  Denied,
  Prompt,
  PromptWithRationale,
}

#[derive(Clone)]
pub struct Notification {
  app: AppHandle,
}

impl Notification {
  pub fn permission_state(&self) -> Result<PermissionState, Error> {
    Ok(PermissionState::Granted)
  }

  pub fn request_permission(&self) -> Result<PermissionState, Error> {
    Ok(PermissionState::Granted)
  }

  pub fn builder(&self) -> NotificationBuilder {
    NotificationBuilder {
      app: self.app.clone(),
      id: 0,
      title: String::new(),
      body: String::new(),
    }
  }

  pub fn on_action<F: Fn(NotificationActionPerformed) + Send + Sync + 'static>(
    &self,
    _handler: F,
  ) -> Result<(), Error> {
    Ok(())
  }
}

pub struct NotificationBuilder {
  app: AppHandle,
  id: i32,
  title: String,
  body: String,
}

impl NotificationBuilder {
  pub fn id(mut self, id: i32) -> Self {
    self.id = id;
    self
  }
  pub fn title(mut self, title: impl Into<String>) -> Self {
    self.title = title.into();
    self
  }
  pub fn body(mut self, body: impl Into<String>) -> Self {
    self.body = body.into();
    self
  }
  pub fn auto_cancel(mut self, _v: bool) -> Self {
    self
  }
  pub fn show(self) -> Result<(), Error> {
    self.app.broadcast_event(
      "maam-notification",
      json!({ "id": self.id, "title": self.title, "body": self.body }),
    );
    Ok(())
  }
}

#[derive(Clone)]
pub struct NotificationActionPerformed {
  action_id: String,
  notification: Option<Notification>,
}

impl NotificationActionPerformed {
  pub fn action_id(&self) -> &str {
    &self.action_id
  }
  pub fn notification(&self) -> Option<&Notification> {
    self.notification.as_ref()
  }
}

impl Notification {
  pub fn id(&self) -> i32 {
    0
  }
}

pub trait NotificationExt {
  fn notification(&self) -> Notification;
}

impl NotificationExt for AppHandle {
  fn notification(&self) -> Notification {
    Notification { app: self.clone() }
  }
}

impl NotificationExt for Window {
  fn notification(&self) -> Notification {
    Notification {
      app: AppHandle::new(std::path::PathBuf::from(".")),
    }
  }
}

impl NotificationExt for Webview {
  fn notification(&self) -> Notification {
    Notification {
      app: AppHandle::new(std::path::PathBuf::from(".")),
    }
  }
}
