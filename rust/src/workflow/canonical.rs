//! Values of the code as JSON, and inputs as canonical JSON (RFC 8785). serde_json writes a NaN
//! or an infinity inside a value as `null`; an integer past 2^53 - 1 is rounded by every
//! JavaScript reader: both are refused here first.

use std::fmt;

use serde::Serialize;
use serde::ser;

use crate::error::{Error, Result};
use crate::shared::json::check;

/// The JSON of a value of the code, a NaN, an infinity or an integer past 2^53 - 1 in it refused
/// rather than written as `null` or read rounded.
pub(crate) fn to_json<T: ?Sized + Serialize>(value: &T) -> serde_json::Result<Vec<u8>> {
    check(value, false).map_err(<serde_json::Error as ser::Error>::custom)?;
    serde_json::to_vec(value)
}

/// As [`to_json`], for a value given to a call: a message, a published value. A refused one
/// raises `InvalidArgument`, as in every host.
pub(crate) fn argument_json<T: ?Sized + Serialize>(value: &T, what: &str) -> Result<Vec<u8>> {
    // § one z6zyx22ss.c@7fc7s
    to_json(value).map_err(|e| Error::InvalidArgument(format!("{what} is not JSON: {e}")))
}

/// The canonical JSON of an input: an object, or `{}` for `()` and `None`.
pub(crate) fn input_object(input: impl Serialize) -> Result<Vec<u8>> {
    let not_json =
        |e: &dyn fmt::Display| Error::InvalidArgument(format!("the input is not JSON: {e}"));
    // § aaev3rs1q@py4hq
    check(&input, true).map_err(|e| not_json(&e))?;
    // Strict: with `serde_json/arbitrary_precision`, `check` sees an integer as a string.
    let bytes = serde_jcs::strict::to_vec(&input).map_err(|e| not_json(&e))?;
    // § end aaev3rs1q
    match bytes.as_slice() {
        // § e1dc4dar4.a@j3yz5
        b"null" => Ok(b"{}".to_vec()),
        [b'{', ..] => Ok(bytes),
        other => Err(Error::InvalidArgument(format!(
            "an input is a JSON object, not {}",
            String::from_utf8_lossy(other)
        ))),
    }
}
