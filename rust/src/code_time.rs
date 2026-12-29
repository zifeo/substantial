//! The time a workflow's code computes between two verbs, which a runner bounds.

use std::time::Duration;

use crate::error::{Error, Result};

/// The bounds of the code of a workflow that a runner runs.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The memory an instance of it may hold, in bytes.
    pub memory: usize,
    /// How long it may compute between two verbs, in processor time. A Wasm workflow needs at least
    /// a `wasm::TICK`.
    pub code_time: Duration,
}

/// Whether the run recorded something for a verb that answered so. `news` says it of a verb that may
/// answer with nothing recorded, and is true of the others: a loop of such answers never ends.
pub(crate) fn recorded<T>(answer: &Result<T>, news: bool) -> bool {
    match answer {
        Ok(_)
        | Err(Error::RunNotFound { .. } | Error::RunEnded { .. } | Error::RunFailed { .. }) => news,
        Err(Error::StepFailed { .. } | Error::WaitTimeout { .. }) => true,
        Err(_) => false,
    }
}
