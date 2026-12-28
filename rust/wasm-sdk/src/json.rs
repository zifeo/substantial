//! Values of the code as JSON text, refused as the Rust host refuses them.

use serde::Serialize;

use crate::shared::json::check;

/// The JSON text of a value of the code, or why it is refused.
pub(crate) fn to_text<T: ?Sized + Serialize>(value: &T) -> Result<String, String> {
    // § one .:ea0fw6qrw@yg1mv
    check(value, false)?;
    serde_json::to_string(value).map_err(|e| e.to_string())
}
