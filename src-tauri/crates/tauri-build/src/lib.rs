//! Build-script shim for the browser/server build of the app.

pub struct AppManifest {
  commands: Vec<String>,
}

impl AppManifest {
  pub fn new() -> Self {
    Self { commands: Vec::new() }
  }
  pub fn commands(mut self, names: &[&str]) -> Self {
    self.commands = names.iter().map(|s| s.to_string()).collect();
    self
  }
}

pub struct InlinedPlugin {
  commands: Vec<String>,
}

impl InlinedPlugin {
  pub fn new() -> Self {
    Self { commands: Vec::new() }
  }
  pub fn commands(mut self, names: &[&str]) -> Self {
    self.commands = names.iter().map(|s| s.to_string()).collect();
    self
  }
}

pub struct Attributes {
  plugins: Vec<(String, InlinedPlugin)>,
}

impl Attributes {
  pub fn new() -> Self {
    Self { plugins: Vec::new() }
  }
  pub fn app_manifest(mut self, manifest: AppManifest) -> Self {
    let _ = manifest.commands;
    self
  }
  pub fn plugin(mut self, name: &str, plugin: InlinedPlugin) -> Self {
    self.plugins.push((name.to_string(), plugin));
    self
  }
}

impl Default for Attributes {
  fn default() -> Self {
    Self::new()
  }
}

pub fn try_build(_attributes: Attributes) -> Result<(), Box<dyn std::error::Error>> {
  println!("cargo:rustc-check-cfg=cfg(desktop)");
  println!("cargo:rustc-check-cfg=cfg(mobile)");
  // Server build compiles the non-desktop (mobile-shaped) code paths: single
  // account browser view driven through platform::mobile, no native webviews.
  println!("cargo:rustc-cfg=mobile");
  Ok(())
}

pub fn build() {
  let _ = try_build(Attributes::new());
}
