//! Steps (I-6): the builder, its undo (I-10), and the step key.

use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::future::BoxFuture;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::context::{Context, value};
use super::schedule::RESERVED_STEP;
use super::scheduler::{Answer, CallFuture, StepBody, StepSpec, Undo};
use super::{Retry, decode};
use crate::clock::{Clock, Heartbeat};
use crate::error::{Error, Failure, Result};
use crate::names::check_step_name;
use crate::proto::boundary::v1::{self as b, call::Call, called::Called};
use crate::proto::layout::v1::{Amount, Value};
use crate::shared::{call_millis, failed};

/// The step attempt running: its step key, what it charged so far, its last heartbeat, and
/// whether the worker abandoned it.
#[derive(Clone)]
pub(crate) struct LiveAttempt {
    key: String,
    charges: Arc<Mutex<Vec<Amount>>>,
    clock: Clock,
    heartbeat: Option<Heartbeat>,
    abandoned: Arc<AtomicBool>,
}

impl LiveAttempt {
    pub(crate) fn new(key: String, clock: Clock, heartbeat: Option<Heartbeat>) -> Self {
        Self {
            key,
            charges: Arc::default(),
            clock,
            heartbeat,
            abandoned: Arc::default(),
        }
    }

    /// Marks the attempt abandoned once dropped, unless `ended` took it first: whatever drops the
    /// attempt before its outcome, a timeout, an abort or its replay's end, abandons it. A thread
    /// of `step_blocking` holds the attempt still, and reads the mark at its next heartbeat.
    pub(crate) fn abandon_on_drop(&self) -> Abandon {
        Abandon(Some(self.abandoned.clone()))
    }

    /// What the attempt charged, in call order.
    pub(crate) fn charges(&self) -> Vec<Amount> {
        self.charges.lock().expect("never poisoned").clone()
    }
}

/// Marks its attempt abandoned when dropped, unless `ended` took it.
pub(crate) struct Abandon(Option<Arc<AtomicBool>>);

impl Abandon {
    /// The attempt ended with an outcome the run machine takes: it was not abandoned.
    pub(crate) fn ended(mut self) {
        self.0 = None;
    }
}

impl Drop for Abandon {
    fn drop(&mut self) {
        if let Some(abandoned) = &self.0 {
            abandoned.store(true, Ordering::SeqCst);
        }
    }
}

tokio::task_local! {
    static ATTEMPT: LiveAttempt;
}

/// `<run>/<step>/<occurrence>`, the same for every attempt and replay of the step running.
///
/// # Panics
///
/// Outside a step attempt, a bug of the calling code.
pub fn step_key() -> String {
    ATTEMPT
        .try_with(|a| a.key.clone())
        .expect("step_key is called inside a step")
}

/// Tells the worker that the step attempt running is alive: a step with a `heartbeat_timeout`
/// fails its attempt with a retryable `StepTimeout` once that long passed without one.
///
/// `Abandoned` once the worker abandoned the attempt, past its timeout or its worker's
/// `shutdown_grace`, its call resolved by a cancel, or its replay dropped: its outcome is dropped,
/// so a step that cannot be interrupted, such as a `step_blocking` one, may return at once.
///
/// # Panics
///
/// Outside a step attempt, as `step_key`.
pub fn heartbeat() -> Result<()> {
    // § vvp37rp40.a@jz5q6
    let beat = |a: &LiveAttempt| {
        if a.abandoned.load(Ordering::SeqCst)
            || a.heartbeat
                .as_ref()
                .is_some_and(|h| !h.beat(a.clock.tick()))
        {
            // § vvp37rp40.c@nzweb
            return Err(Error::Abandoned);
        }
        Ok(())
    };
    ATTEMPT
        .try_with(beat)
        .expect("heartbeat is called inside a step")
}

/// Adds `nano` nano-units of `currency` to the charges of the step attempt running, recorded with
/// its outcome and counted in the run's cost; an unknown currency fails the step at once with
/// `InvalidArgument`, once the attempt ended. `InvalidArgument` for `nano` over `i64::MAX`.
///
/// # Panics
///
/// Outside a step attempt, as `step_key`.
pub fn charge(currency: &str, nano: u64) -> Result<()> {
    // § cvnf47vy8@m0bcx
    let charges = ATTEMPT
        .try_with(|a| a.charges.clone())
        .expect("charge is called inside a step");
    // § cvnf47vy8.a@5srhd
    if nano > i64::MAX as u64 {
        return Err(Error::InvalidArgument(format!(
            "a charge of {nano} is over the limit of {}",
            i64::MAX
        )));
    }
    // § end cvnf47vy8.a
    charges.lock().expect("never poisoned").push(Amount {
        currency: currency.to_owned(),
        nano,
    });
    Ok(())
}

/// Runs an attempt with its step key and its charges.
pub(crate) fn with_attempt<F: Future>(
    running: LiveAttempt,
    attempt: F,
) -> impl Future<Output = F::Output> {
    ATTEMPT.scope(running, attempt)
}

pub(crate) fn failure(kind: &str, message: String, retryable: bool) -> Failure {
    Failure {
        kind: kind.into(),
        message,
        retryable,
        details: None,
    }
}

/// A step each of whose attempts fails so.
#[cfg(any(feature = "wasm-runner", feature = "script-runner"))]
pub(crate) fn refusing(f: Failure) -> StepBody {
    Arc::new(move || {
        let f = f.clone();
        Box::pin(async move { Err(f) })
    })
}

/// The outcome of an attempt as the run machine takes it: a `Permanent` error is not retryable.
pub(crate) async fn outcome<T, E>(
    attempt: impl Future<Output = std::result::Result<T, E>>,
) -> Result<Vec<u8>, Failure>
where
    T: Serialize,
    E: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
{
    // § epxcjcz4s@8y3yk
    match attempt.await {
        Ok(value) => super::to_json(&value).map_err(|e| failure("Json", e.to_string(), false)),
        Err(e) => {
            let (message, permanent) = failed(e);
            // § one epxcjcz4s.a@nk7jc
            Err(failure("Error", message, !permanent))
        }
    }
}

impl Context {
    /// Runs `f` as the step `name`: recorded once it returns, its recorded value on a replay.
    ///
    /// `f` may run more than once (attempts, crashes), so it builds a fresh future each time. An
    /// attempt the worker abandons, past its timeout or its worker's shutdown grace, or as a
    /// cancel resolves its call, is dropped at its await: the code after it never runs.
    pub fn step<T, E, F, Fut>(&self, name: &str, f: F) -> Step<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<T, E>> + Send + 'static,
    {
        let body: StepBody = Arc::new(move || Box::pin(outcome(f())));
        Step {
            ctx: self.clone(),
            name: name.to_owned(),
            retry: None,
            timeout: None,
            heartbeat_timeout: None,
            body,
            undo: None,
            reserved: false,
            args: None,
            value: PhantomData,
        }
    }

    /// Runs the blocking `f` as the step `name`, on tokio's blocking threads. A thread cannot be
    /// stopped: an attempt abandoned, past its timeout or its worker's shutdown grace, or as a
    /// cancel resolves its call, runs to its end with its outcome dropped, maybe while the next
    /// one runs. `s::heartbeat()?` in its loop ends it early, as it returns `Abandoned` then.
    pub fn step_blocking<T, E, F>(&self, name: &str, f: F) -> Step<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>> + Send + 'static,
        F: Fn() -> std::result::Result<T, E> + Send + Sync + 'static,
    {
        let f = Arc::new(f);
        self.step(name, move || {
            let f = f.clone();
            async move {
                // § v4n6ja42e.b@x1abk
                #[cfg(feature = "testing")]
                crate::testing::threaded();
                // The thread runs outside the attempt's task: it takes the attempt along, for
                // `step_key` and `charge`.
                let running = ATTEMPT.try_with(LiveAttempt::clone).ok();
                let blocking = move || match running {
                    Some(running) => ATTEMPT.sync_scope(running, || f()),
                    None => f(),
                };
                match tokio::task::spawn_blocking(blocking).await {
                    Ok(result) => result,
                    // A panic goes on in the attempt's task, as it would from an async step.
                    Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
                    Err(e) => panic!("a blocking step attempt: {e}"),
                }
            }
        })
    }

    /// The step `name`, whose attempts run `body`, which gives its outcome as the run machine
    /// takes it: the step of a runner, a Wasm workflow's or a script's. `args`, its arguments as
    /// JSON, are recorded with its outcomes.
    #[cfg(any(feature = "wasm-runner", feature = "script-runner"))]
    pub(crate) fn step_of<T>(&self, name: &str, args: Vec<u8>, body: StepBody) -> Step<T> {
        Step {
            ctx: self.clone(),
            name: name.to_owned(),
            retry: None,
            timeout: None,
            heartbeat_timeout: None,
            body,
            undo: None,
            reserved: false,
            args: Some(args),
            value: PhantomData,
        }
    }
}

/// A step call, awaited to run it; `retry`, `timeout` and `undo` set its options first.
#[must_use = "a step does nothing until awaited"]
pub struct Step<T> {
    ctx: Context,
    name: String,
    retry: Option<Retry>,
    timeout: Option<Duration>,
    heartbeat_timeout: Option<Duration>,
    body: StepBody,
    undo: Option<Undo>,
    /// Whether it may take the name `Context::schedule` records its fires under.
    reserved: bool,
    args: Option<Vec<u8>>,
    value: PhantomData<fn() -> T>,
}

impl<T> Step<T> {
    pub fn retry(mut self, retry: Retry) -> Self {
        self.retry = Some(retry);
        self
    }

    /// Per attempt, instead of the workflow's or the worker's `step_timeout`, larger or smaller:
    /// a late attempt counts as failed, a retryable `StepTimeout`, and its result is discarded.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// The longest an attempt may go without `s::heartbeat()`, instead of its workflow's
    /// `heartbeat_timeout`: an attempt silent for longer fails with a retryable `StepTimeout`.
    /// `InvalidArgument` at the step's call when zero.
    pub fn heartbeat_timeout(mut self, timeout: Duration) -> Self {
        self.heartbeat_timeout = Some(timeout);
        self
    }

    /// `undo` with what a runner's undo runs, given the step's value.
    #[cfg(any(feature = "wasm-runner", feature = "script-runner"))]
    pub(crate) fn undo_of(
        mut self,
        f: impl Fn(serde_json::Value) -> StepBody + Send + Sync + 'static,
    ) -> Self {
        self.undo = Some(Arc::new(move |v| match decode(v) {
            Ok(value) => f(value),
            Err(e) => refusing(failure("Json", e.to_string(), false)),
        }));
        self
    }

    pub(super) fn reserved(mut self) -> Self {
        self.reserved = true;
        self
    }
}

impl<T: DeserializeOwned + Send + 'static> Step<T> {
    /// How a rollback or a saga undoes this step: `f` gets the step's value, and runs as the step
    /// `<name>.undo` with this step's retry.
    pub fn undo<E, F, Fut>(mut self, f: F) -> Self
    where
        E: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<(), E>> + Send + 'static,
    {
        let f = Arc::new(f);
        self.undo = Some(Arc::new(move |v| {
            let f = f.clone();
            Arc::new(move || {
                let (f, v) = (f.clone(), v.clone());
                Box::pin(async move {
                    let value: T = decode(v).map_err(|e| failure("Json", e.to_string(), false))?;
                    outcome(f(value)).await
                })
            })
        }));
        self
    }
}

/// What a step runs with: its arguments, its retry policy, its timeout and its heartbeat's.
type Options = (Option<Value>, Option<b::RetryPolicy>, u64, Option<Duration>);

impl<T> Step<T> {
    fn options(&mut self) -> Result<Options> {
        // § vnykycs34.b@zmppv
        if self.name == RESERVED_STEP && !self.reserved {
            return Err(Error::InvalidArgument(format!(
                "the step name {RESERVED_STEP:?} is reserved for c.schedule()"
            )));
        }
        // § end vnykycs34.b
        check_step_name(&self.name)?;
        let policy = |r: &Retry| {
            r.check()?;
            Ok::<_, Error>(b::RetryPolicy {
                max_attempts: r.max_attempts,
                initial_ms: call_millis(r.initial)?,
                max_ms: call_millis(r.max)?,
                multiplier: r.multiplier,
                deadline_ms: r.deadline.map(call_millis).transpose()?,
            })
        };
        let retry = self.retry.as_ref().map(policy).transpose()?;
        // § aym52h8ch@9h1dt
        let timeout = call_millis(self.timeout.unwrap_or(self.ctx.shared.step_timeout()))?;
        // § end aym52h8ch
        // § vvp37rp40@ec55t
        let heartbeat = self
            .heartbeat_timeout
            .or(self.ctx.shared.heartbeat_timeout())
            .map(call_millis)
            .transpose()?
            .map(Duration::from_millis);
        if heartbeat.is_some_and(|h| h.is_zero()) {
            return Err(Error::InvalidArgument(
                "a step's heartbeat_timeout must be positive".into(),
            ));
        }
        // § end vvp37rp40
        let args = self.args.take().map(super::json).transpose()?;
        Ok((args, retry, timeout, heartbeat))
    }
}

impl<T: DeserializeOwned + Send + 'static> Step<T> {
    /// The step tried every `every_ms` until it gives a value, `timeout_ms` at most; `None`, nothing
    /// called, where the history was recorded by a release whose polls were steps and sleeps.
    pub(super) async fn polled(self, every_ms: u64, timeout_ms: u64) -> Result<Option<T>> {
        let poll = b::Poll {
            every_ms,
            timeout_ms,
        };
        match self.call(Some(poll))?.await? {
            Answer::Called(Called::Done(_)) => Ok(None),
            answer => decode(value(answer)?).map(Some),
        }
    }

    fn call(mut self, poll: Option<b::Poll>) -> Result<CallFuture> {
        let (args, retry, timeout, heartbeat) = self.options()?;
        let options = b::StepOptions {
            args,
            retry,
            timeout_ms: Some(timeout),
            undo: self.undo.is_some(),
            saga: self.ctx.saga,
            occurrence: None,
            poll,
        };
        let call = Call::Step(b::call::Step {
            name: self.name,
            options: Some(options),
        });
        let spec = StepSpec {
            body: self.body,
            heartbeat,
            // § one vvp37rp40.b@zwbya
            undo: self.undo.map(|u| (u, retry, timeout, heartbeat)),
        };
        Ok(CallFuture::new(self.ctx.shared.clone(), call, Some(spec)))
    }
}

impl<T: DeserializeOwned + Send + 'static> IntoFuture for Step<T> {
    type Output = Result<T>;
    type IntoFuture = BoxFuture<'static, Result<T>>;

    fn into_future(self) -> Self::IntoFuture {
        // § vjy5p3exq@6w4p9
        match self.call(None) {
            Ok(future) => Box::pin(async move { decode(value(future.await?)?) }),
            Err(e) => Box::pin(async { Err(e) }),
        }
        // § end vjy5p3exq
    }
}
