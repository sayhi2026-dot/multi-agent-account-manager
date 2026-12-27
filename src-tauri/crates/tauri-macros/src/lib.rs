use proc_macro::TokenStream;

/// Server-mode passthrough for `#[tauri::command]` — commands are dispatched by
/// the generated HTTP dispatcher instead of tauri's IPC plumbing.
#[proc_macro_attribute]
pub fn command(_attr: TokenStream, item: TokenStream) -> TokenStream {
    item
}

#[proc_macro_attribute]
pub fn mobile_entry_point(_attr: TokenStream, item: TokenStream) -> TokenStream {
    item
}
