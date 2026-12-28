//! The time a workflow's code computes between two verbs, which a runner bounds.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use cpu_time::ThreadTime;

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

/// The time a workflow's code ran since the run last recorded something for it: a loop of verbs
/// that record nothing never ends. It is the processor's, read only while the code runs, as its
/// thread does the work of others in between, and changes.
#[derive(Default)]
pub(crate) struct CodeTime {
    since: AtomicU64,
    spent: AtomicU64,
}

impl CodeTime {
    fn now() -> u64 {
        let now = ThreadTime::now().as_duration();
        u64::try_from(now.as_nanos()).unwrap_or(u64::MAX)
    }

    pub(crate) fn enter(&self) {
        self.since.store(Self::now(), Ordering::Relaxed);
    }

    pub(crate) fn leave(&self) {
        let spent = self.spent().as_nanos() as u64;
        self.spent.store(spent, Ordering::Relaxed);
    }

    /// The run recorded something: what the code does next is counted anew.
    pub(crate) fn recorded(&self) {
        self.spent.store(0, Ordering::Relaxed);
        self.enter();
    }

    pub(crate) fn spent(&self) -> Duration {
        let now = Self::now().saturating_sub(self.since.load(Ordering::Relaxed));
        Duration::from_nanos(now + self.spent.load(Ordering::Relaxed))
    }
}

/// A workflow's code, its time read at each poll.
pub(crate) struct Timed<F> {
    pub(crate) code: F,
    pub(crate) time: Arc<CodeTime>,
}

impl<F: Future + Unpin> Future for Timed<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> Poll<F::Output> {
        self.time.enter();
        let polled = Pin::new(&mut self.code).poll(cx);
        self.time.leave();
        polled
    }
}
