//! The browser runs the same lazy tree and overlay as a native embedder.
use super::{Files, FsLimits, invalid};
use js_sys::{Function, Uint8Array};
use serde_json::Value;
use wasm_bindgen::prelude::*;

#[unsafe(no_mangle)]
extern "Rust" fn __bashkit_host_now_micros() -> u64 {
    0
}

#[wasm_bindgen]
pub struct Workspace(Files);

#[wasm_bindgen]
impl Workspace {
    #[wasm_bindgen(constructor)]
    pub fn new(
        manifest: &str,
        read: Function,
        max_file: u32,
        max_total: u32,
        read_only: bool,
    ) -> Result<Workspace, JsError> {
        let files: Vec<(String, u64)> = serde_json::from_str(manifest)?;
        let limits = FsLimits::new()
            .max_file_size(max_file.into())
            .max_total_bytes(max_total.into());
        let source = move |name: &str| {
            let data = read
                .call1(&JsValue::UNDEFINED, &name.into())
                .map_err(|_| invalid())?;
            let bytes = data.dyn_into::<Uint8Array>().map_err(|_| invalid())?;
            if bytes.length() > max_file {
                return Err(invalid());
            }
            Ok(bytes.to_vec())
        };
        let view = Files::new(files, source, limits)?;
        Ok(Self(if read_only { view.read_only() } else { view }))
    }

    pub fn request(&self, text: &str) -> Result<String, JsError> {
        let args: Vec<Value> = serde_json::from_str(text)?;
        let value = self.0.request(&args).map_err(JsError::new)?;
        Ok(serde_json::to_string(&value)?)
    }
    pub fn command(&self, name: &str, args: &str) -> Result<String, JsError> {
        let prepared = self
            .0
            .command(name, serde_json::from_str(args)?)
            .map_err(JsError::new)?;
        Ok(serde_json::to_string(&prepared)?)
    }
}
