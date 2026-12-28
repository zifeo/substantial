//! What a prelude gives a verb.

use std::time::Duration;

use serde::de::DeserializeOwned;
use serde_json::Value;
use substantial::{Error, Result};

pub(super) fn invalid(what: impl Into<String>) -> Error {
    Error::InvalidArgument(what.into())
}

/// The arguments of a call, in order.
pub(super) struct Args {
    pub(super) verb: String,
    pub(super) given: std::vec::IntoIter<Value>,
}

impl Args {
    pub(super) fn next<T: DeserializeOwned>(&mut self, what: &str) -> Result<T> {
        let value = self.given.next().unwrap_or_default();
        serde_json::from_value(value)
            .map_err(|e| invalid(format!("{} of {}: {e}", what, self.verb)))
    }

    pub(super) fn value(&mut self) -> Value {
        self.given.next().unwrap_or_default()
    }

    pub(super) fn seconds(&mut self, what: &str) -> Result<Duration> {
        let n: f64 = self.next(what)?;
        Duration::try_from_secs_f64(n).map_err(|_| {
            invalid(format!(
                "{what} of {}: {n} is no duration in seconds",
                self.verb
            ))
        })
    }

    pub(super) fn timeout(&mut self) -> Result<Option<Duration>> {
        let n: Option<f64> = self.next("the timeout")?;
        n.map(|n| Duration::try_from_secs_f64(n).map_err(|_| invalid(format!("{n} is no timeout"))))
            .transpose()
    }
}
