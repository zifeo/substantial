//! The processor time of a Wasm workflow's code.

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::Poll;
use std::time::Duration;

use cpu_time::ThreadTime;

/// The time a workflow's code ran since the run last recorded something for it: a loop of verbs
/// that record nothing never ends. It is the processor's, read only while the code runs, as its
/// thread does the work of others in between, and changes.
#[derive(Default)]
pub(super) struct CodeTime {
    since: AtomicU64,
    spent: AtomicU64,
}

impl CodeTime {
    fn now() -> u64 {
        let now = ThreadTime::now().as_duration();
        u64::try_from(now.as_nanos()).unwrap_or(u64::MAX)
    }

    pub(super) fn enter(&self) {
        self.since.store(Self::now(), Ordering::Relaxed);
    }

    pub(super) fn leave(&self) {
        let spent = self.spent().as_nanos() as u64;
        self.spent.store(spent, Ordering::Relaxed);
    }

    /// The run recorded something: what the code does next is counted anew.
    pub(super) fn recorded(&self) {
        self.spent.store(0, Ordering::Relaxed);
        self.enter();
    }

    pub(super) fn spent(&self) -> Duration {
        let now = Self::now().saturating_sub(self.since.load(Ordering::Relaxed));
        Duration::from_nanos(now + self.spent.load(Ordering::Relaxed))
    }
}

/// A workflow's code, its time read at each poll.
pub(super) struct Timed<F> {
    pub(super) code: F,
    pub(super) time: Arc<CodeTime>,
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
