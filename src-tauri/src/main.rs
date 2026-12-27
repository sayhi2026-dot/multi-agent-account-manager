#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

fn main() {
  #[cfg(feature = "server")]
  multi_agent_account_manager_lib::server_rt::run_server();
  #[cfg(not(feature = "server"))]
  multi_agent_account_manager_lib::run();
}
