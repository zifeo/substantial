//! The host's clock: the time every machine is given, and every wait on it (step timeouts,
//! timers, backoffs, shutdown grace). A worker takes one; `testing` gives it a virtual one.
//!
//! Everything a worker task waits on is a [`Ready`] its producer sets at once, so that a clock
//! can tell from state alone whether a task is waiting and on what.

use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::task::{Poll, Waker};
use std::time::Duration;

use futures::future::BoxFuture;
use tokio::task::AbortHandle;

use crate::proto::boundary::v1::outcome::Outcome;
use crate::proto::layout::v1::Time;
use crate::time::until;

/// Something a clock waits on: ready once its producer set it, which wakes the waiters it holds.
pub(crate) trait Ready: Send + Sync {
    fn ready(&self) -> bool;
    fn register(&self, waker: &Waker);
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().expect("never panics while locked")
}

#[derive(Default)]
struct Wakers(Mutex<Vec<Waker>>);

impl Wakers {
    fn register(&self, waker: &Waker) {
        let mut wakers = lock(&self.0);
        if !wakers.iter().any(|w| w.will_wake(waker)) {
            wakers.push(waker.clone());
        }
    }

    fn wake(&self) {
        let wakers = std::mem::take(&mut *lock(&self.0));
        wakers.into_iter().for_each(Waker::wake);
    }
}

/// A queue a clock can wait on: ready while it holds an item.
pub(crate) struct Inbox<T> {
    items: Mutex<VecDeque<T>>,
    wakers: Wakers,
}

impl<T> Default for Inbox<T> {
    fn default() -> Self {
        Self {
            items: Mutex::default(),
            wakers: Wakers::default(),
        }
    }
}

impl<T> Inbox<T> {
    pub(crate) fn push(&self, item: T) {
        lock(&self.items).push_back(item);
        self.wakers.wake();
    }

    pub(crate) fn pop(&self) -> Option<T> {
        lock(&self.items).pop_front()
    }

    pub(crate) fn is_empty(&self) -> bool {
        lock(&self.items).is_empty()
    }
}

impl<T: Send> Ready for Inbox<T> {
    fn ready(&self) -> bool {
        !self.is_empty()
    }

    fn register(&self, waker: &Waker) {
        self.wakers.register(waker);
    }
}

/// Set once, never reset.
#[derive(Default)]
pub(crate) struct Flag {
    set: AtomicBool,
    wakers: Wakers,
}

impl Flag {
    pub(crate) fn set(&self) {
        self.set.store(true, Ordering::SeqCst);
        self.wakers.wake();
    }

    pub(crate) fn is_set(&self) -> bool {
        self.set.load(Ordering::SeqCst)
    }
}

impl Ready for Flag {
    fn ready(&self) -> bool {
        self.is_set()
    }

    fn register(&self, waker: &Waker) {
        self.wakers.register(waker);
    }
}

/// A task spawned on a clock: its value once it returned, and a flag set then.
pub(crate) struct Task<T> {
    done: Arc<Flag>,
    value: Arc<Mutex<Option<T>>>,
    abort: AbortHandle,
}

impl<T: Send + 'static> Task<T> {
    /// Runs `future` through `spawn`, which returns the handle aborting what it spawned, then
    /// `after` once its value is in.
    pub(crate) fn new(
        future: impl Future<Output = T> + Send + 'static,
        after: impl FnOnce(&T) + Send + 'static,
        spawn: impl FnOnce(BoxFuture<'static, ()>) -> AbortHandle,
    ) -> Self {
        let done = Arc::new(Flag::default());
        let value = Arc::new(Mutex::new(None));
        let (d, v) = (done.clone(), value.clone());
        let abort = spawn(Box::pin(async move {
            let out = future.await;
            let mut slot = lock(&v);
            let out = slot.insert(out);
            d.set();
            after(out);
        }));
        Self { done, value, abort }
    }

    pub(crate) fn done(&self) -> Arc<dyn Ready> {
        self.done.clone()
    }

    #[cfg(feature = "testing")]
    pub(crate) fn is_done(&self) -> bool {
        self.done.is_set()
    }

    /// Whether it returned or was aborted.
    pub(crate) fn is_finished(&self) -> bool {
        self.done.is_set() || self.abort.is_finished()
    }

    pub(crate) fn take(&self) -> Option<T> {
        lock(&self.value).take()
    }

    pub(crate) fn with<R>(&self, f: impl FnOnce(Option<&T>) -> R) -> R {
        f(lock(&self.value).as_ref())
    }

    pub(crate) fn abort(&self) {
        self.abort.abort();
    }

    /// What aborts it, kept apart from the task.
    pub(crate) fn aborter(&self) -> AbortHandle {
        self.abort.clone()
    }

    /// Waits on the real clock until it returned.
    pub(crate) async fn returned(&self) {
        Clock::Real.wait(&[self.done()], None).await;
    }
}

/// Tasks aborted when dropped.
#[derive(Default)]
pub(crate) struct Tasks(Vec<Task<()>>);

impl Tasks {
    pub(crate) fn push(&mut self, task: Task<()>) {
        self.0.retain(|t| !t.is_finished());
        self.0.push(task);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.iter().all(Task::is_finished)
    }
}

impl Drop for Tasks {
    fn drop(&mut self) {
        // § v4n6ja42e.a@3805v
        self.0.iter().for_each(Task::abort);
    }
}

#[derive(Clone)]
pub(crate) enum Clock {
    Real,
    /// The real clock ahead by the milliseconds the test sets: its way to a wall-clock instant
    /// sooner, such as the next minute of a cron, with every wait still a real one.
    Shifted(Arc<AtomicI64>),
    /// The real clock reading the time from the test, for replays driven by hand.
    #[cfg(test)]
    Fixed(Arc<AtomicI64>),
    #[cfg(feature = "testing")]
    Virtual(Arc<crate::testing::Incarnation>),
}

impl Clock {
    pub(crate) fn now(&self) -> Time {
        match self {
            Clock::Real => crate::time::now(),
            Clock::Shifted(ms) => Time {
                ms: crate::time::now().ms + ms.load(Ordering::SeqCst),
            },
            #[cfg(test)]
            Clock::Fixed(ms) => Time {
                ms: ms.load(Ordering::SeqCst),
            },
            #[cfg(feature = "testing")]
            Clock::Virtual(i) => i.now(),
        }
    }

    /// Monotonic milliseconds, for durations a step of the wall clock must not change.
    pub(crate) fn elapsed(&self) -> i64 {
        self.tick().millis()
    }

    /// Compare instants before rounding: a short interval can straddle a millisecond.
    pub(crate) fn tick(&self) -> Tick {
        match self {
            #[cfg(feature = "testing")]
            Clock::Virtual(i) => Tick::from_millis(i.now().ms),
            _ => {
                static START: OnceLock<tokio::time::Instant> = OnceLock::new();
                let start = *START.get_or_init(tokio::time::Instant::now);
                Tick(0).after(start.elapsed())
            }
        }
    }

    /// Monotonic seconds, for the durations an observer is told.
    pub(crate) fn seconds(&self) -> f64 {
        #[cfg(any(test, feature = "testing"))]
        if !matches!(self, Clock::Real | Clock::Shifted(_)) {
            return self.elapsed() as f64 / 1000.0;
        }
        static START: OnceLock<std::time::Instant> = OnceLock::new();
        let start = START.get_or_init(std::time::Instant::now);
        start.elapsed().as_secs_f64()
    }

    /// Returns once one of `signals` is ready, or once `at` has come.
    pub(crate) async fn wait(&self, signals: &[Arc<dyn Ready>], at: Option<Time>) {
        #[cfg(feature = "testing")]
        if let Clock::Virtual(i) = self {
            return i.wait(signals, at.map(|t| t.ms)).await;
        }
        let mut sleep = at.map(|at| Box::pin(tokio::time::sleep(until(&at, &self.now()))));
        std::future::poll_fn(|cx| {
            for s in signals {
                s.register(cx.waker());
            }
            if signals.iter().any(|s| s.ready()) {
                return Poll::Ready(());
            }
            match &mut sleep {
                Some(sleep) => sleep.as_mut().poll(cx),
                None => Poll::Pending,
            }
        })
        .await
    }

    /// A task of the worker, named for what the virtual clock reports.
    pub(crate) fn spawn<T: Send + 'static>(
        &self,
        name: std::fmt::Arguments<'_>,
        future: impl Future<Output = T> + Send + 'static,
    ) -> Task<T> {
        self.spawn_then(name, future, |_| {})
    }

    /// As `spawn`, then `after` once its value is in, which `Task::with` then reads.
    pub(crate) fn spawn_then<T: Send + 'static>(
        &self,
        name: std::fmt::Arguments<'_>,
        future: impl Future<Output = T> + Send + 'static,
        after: impl FnOnce(&T) + Send + 'static,
    ) -> Task<T> {
        #[cfg(feature = "testing")]
        if let Clock::Virtual(i) = self {
            return Task::new(future, after, |f| i.spawn(name.to_string(), f));
        }
        let _ = name;
        Task::new(future, after, |f| tokio::spawn(f).abort_handle())
    }

    /// Counts a replay of `run`, which the virtual clock bounds at one instant.
    pub(crate) fn replayed(&self, run: &str) {
        #[cfg(feature = "testing")]
        if let Clock::Virtual(i) = self {
            i.replayed(run);
        }
        let _ = run;
    }

    /// Whether a replay stops at the end of its history, as the replay tester's do.
    pub(crate) fn checks_only(&self) -> bool {
        #[cfg(feature = "testing")]
        if let Clock::Virtual(i) = self {
            return i.checks_only();
        }
        false
    }

    /// The replay of `run` reached the end of its history, or diverged before it.
    pub(crate) fn checked(&self, run: &str, diverged: Option<String>) {
        #[cfg(feature = "testing")]
        if let Clock::Virtual(i) = self {
            i.checked(run, diverged);
            return;
        }
        let _ = (run, diverged);
    }

    /// The code was given the failure of `chain`, a child it started; the testing environment
    /// counts it read.
    pub(crate) fn failure_read(&self, chain: &str) {
        #[cfg(feature = "testing")]
        if let Clock::Virtual(i) = self {
            i.failure_read(chain);
        }
        let _ = chain;
    }

    /// One attempt of the step `name`; `Late` when its timeout or its heartbeat timeout passed
    /// first.
    pub(crate) async fn attempt(
        &self,
        name: &str,
        key: &str,
        body: BoxFuture<'static, Outcome>,
        timeout: Option<Duration>,
        heartbeat: Option<Heartbeat>,
    ) -> Result<Outcome, Late> {
        #[cfg(feature = "testing")]
        if let Clock::Virtual(i) = self {
            return i.attempt(name, key, body, timeout, heartbeat).await;
        }
        let _ = (name, key);
        // § one aym52h8ch@ewn18, v4n6ja42e.a@jhj96
        if let Some(heartbeat) = heartbeat {
            return self.watched(body, timeout, heartbeat).await;
        }
        // § one aym52h8ch@waz6y, v4n6ja42e.a@jsrx8
        match timeout {
            Some(t) => {
                let start = tokio::time::Instant::now();
                let outcome = tokio::time::timeout(t, body)
                    .await
                    .map_err(|_| Late::Timeout)?;
                // A single poll may run past the deadline without yielding to the timer.
                if start.elapsed() >= t {
                    return Err(Late::Timeout);
                }
                Ok(outcome)
            }
            None => Ok(body.await),
        }
    }

    /// An attempt that also fails once its heartbeat timeout passed since its last heartbeat.
    // § one vvp37rp40@k0mbr, v4n6ja42e.a@wqvy6, aym52h8ch@7x361
    async fn watched(
        &self,
        mut body: BoxFuture<'static, Outcome>,
        timeout: Option<Duration>,
        heartbeat: Heartbeat,
    ) -> Result<Outcome, Late> {
        let deadline = timeout.map(|t| self.tick().after(t));
        loop {
            let silent = heartbeat.silent_at();
            let left = self.tick().until(deadline.unwrap_or(silent).min(silent));
            let result = tokio::time::timeout(left, &mut body).await;
            if let Some(late) = heartbeat.late(self.tick(), deadline) {
                return Err(late);
            }
            if let Ok(outcome) = result {
                return Ok(outcome);
            }
        }
    }
}

/// Why an attempt ended before its body returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Late {
    /// Past its timeout.
    Timeout,
    /// Past its heartbeat timeout since its last heartbeat, or since it started.
    Silent,
}

/// Monotonic nanoseconds, also covering virtual times before the epoch and long timeouts.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Tick(i128);

impl Tick {
    #[cfg(feature = "testing")]
    pub(crate) fn from_millis(ms: i64) -> Self {
        Self(i128::from(ms) * 1_000_000)
    }

    pub(crate) fn millis(self) -> i64 {
        i64::try_from(self.0 / 1_000_000).expect("ms fit in i64")
    }

    fn after(self, d: Duration) -> Self {
        Self(self.0 + d.as_nanos() as i128)
    }

    fn until(self, at: Self) -> Duration {
        // A deadline farther than one timer can cover will be checked again on wake.
        Duration::from_nanos(u64::try_from((at.0 - self.0).max(0)).unwrap_or(u64::MAX))
    }
}

/// An attempt's heartbeat timeout, and the clock's tick at its last heartbeat.
#[derive(Clone)]
pub(crate) struct Heartbeat {
    timeout: Duration,
    beat: Arc<Mutex<Tick>>,
}

impl Heartbeat {
    pub(crate) fn new(timeout: Duration, now: Tick) -> Self {
        // § vvp37rp40@tx3mx
        Self {
            timeout,
            beat: Arc::new(Mutex::new(now)),
        }
    }

    /// Even if the timer has not run yet, a late heartbeat cannot restart it.
    pub(crate) fn beat(&self, now: Tick) -> bool {
        // § vvp37rp40.a@31tq1
        let mut beat = lock(&self.beat);
        if now >= beat.after(self.timeout) {
            return false;
        }
        *beat = now.max(*beat);
        true
    }

    /// When the attempt is silent for too long, unless it beats again before.
    pub(crate) fn silent_at(&self) -> Tick {
        lock(&self.beat).after(self.timeout)
    }

    /// Whether an attempt of `deadline` is late at `now`, its timeout first.
    pub(crate) fn late(&self, now: Tick, deadline: Option<Tick>) -> Option<Late> {
        // § one aym52h8ch@y4dh6
        if deadline.is_some_and(|d| now >= d) {
            return Some(Late::Timeout);
        }
        // § vvp37rp40@28jk5
        (now >= self.silent_at()).then_some(Late::Silent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_heartbeat_measures_the_interval_across_a_millisecond_boundary() {
        let start = Tick(900_000);
        let timeout = Duration::from_millis(1);
        let heartbeat = Heartbeat::new(timeout, start);
        assert!(heartbeat.beat(Tick(1_100_000)));
        assert_eq!(heartbeat.late(Tick(1_900_000), None), None);
        assert_eq!(heartbeat.late(Tick(2_100_000), None), Some(Late::Silent));
        assert!(!heartbeat.beat(Tick(2_100_000)));
        assert_eq!(start.until(start.after(timeout)), timeout);
    }
}
