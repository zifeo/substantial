use std::fmt::Display;
use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::__bindings::substantial::wasm::{attempt, context as wit};
use crate::error::{Error, Result};
use crate::executor::Calling;
use crate::json::to_text;
use crate::saga::current_saga;
use crate::shared::call_millis;
use crate::shared::cost::Cost;

type LocalFuture<T> = Pin<Box<dyn Future<Output = T>>>;

/// What workflow code calls, `s::Context` as in the Rust host: each verb a call of the host,
/// recorded in the run's history.
#[derive(Clone)]
pub struct Context {
    /// The run's logger, muted while a replay walks the recorded history.
    pub log: Log,
    chain: Rc<str>,
    /// The saga the steps called through this context belong to.
    pub(crate) saga: Option<u64>,
}

impl Context {
    pub(crate) fn new() -> Self {
        Self {
            log: Log(()),
            chain: wit::chain().into(),
            saga: current_saga(),
        }
    }

    /// The chain of the run: the id a client gives its start, the same through its
    /// continuations.
    pub fn chain(&self) -> &str {
        &self.chain
    }

    /// The time, recorded.
    pub async fn now(&self) -> Result<DateTime<Utc>> {
        let text: String = answer(Calling::new(wit::now).await)?;
        DateTime::parse_from_rfc3339(&text)
            .map(|t| t.with_timezone(&Utc))
            .map_err(|e| Error::Json(format!("now {text:?}: {e}")))
    }

    pub async fn sleep(&self, d: Duration) -> Result<()> {
        let ms = call_millis(d)?;
        answer(Calling::new(move || wit::sleep(ms)).await)
    }

    /// Sleeps until `t`; a time that has passed fires at once.
    pub async fn sleep_until(&self, t: DateTime<Utc>) -> Result<()> {
        let ms = t.timestamp_millis();
        answer(Calling::new(move || wit::sleep_until(ms)).await)
    }

    /// The next message of `name` that no `receive` took yet; with `.timeout(..)`, `WaitTimeout`
    /// once it passed with none.
    pub fn receive<T: DeserializeOwned>(&self, name: &str) -> Receive<T> {
        Receive {
            name: name.to_owned(),
            timeout: None,
            output: PhantomData,
        }
    }

    /// Sends the message `name` to the run `run`, a chain's id.
    pub fn send(&self, run: &str, name: &str, value: impl Serialize) -> SendFromWorkflow {
        SendFromWorkflow {
            run: run.to_owned(),
            name: name.to_owned(),
            // § one .:ea0fw6qrw.b@q42wn
            value: to_text(&value)
                .map_err(|e| Error::InvalidArgument(format!("the message is not JSON: {e}"))),
            id: None,
        }
    }

    /// Makes `value` the last one published under `key` by the chain.
    pub fn publish(&self, key: &str, value: impl Serialize) -> Result<()> {
        // § one .:ea0fw6qrw.b@zaeex
        let value = to_text(&value)
            .map_err(|e| Error::InvalidArgument(format!("the published value is not JSON: {e}")))?;
        wit::publish(key, &value).map_err(Error::from)
    }

    /// Whether the code takes the branch of the change `id`: true when the run first reaches this
    /// call live, and at every replay of a history that recorded it; false at a replay of a
    /// history recorded before the code asked.
    pub fn patched(&self, id: &str) -> Result<bool> {
        wit::patched(id).map_err(Error::from)
    }

    /// Waits until `predicate` holds, looked at after each message and each end of a child: it reads
    /// what the code holds, and `Child::done`.
    pub fn wait_until(&self, predicate: impl Fn() -> bool + 'static) -> WaitUntil {
        WaitUntil {
            predicate: Box::new(predicate),
            timeout: None,
        }
    }

    /// What the chain cost so far, recorded.
    pub async fn cost(&self) -> Result<Cost> {
        answer(Calling::new(wit::cost).await)
    }

    /// Ends the run cancelled, once returned as the workflow's error: `return Err(c.cancel(..).await)`.
    pub async fn cancel(&self, reason: &str) -> Error {
        Error::Cancelled(reason.to_owned())
    }

    /// A float in [0, 1), recorded.
    pub async fn random(&self) -> Result<f64> {
        answer(Calling::new(wit::random).await)
    }

    /// A UUID, recorded.
    pub async fn uuid(&self) -> Result<String> {
        answer(Calling::new(wit::uuid).await)
    }

    #[doc(hidden)]
    pub fn __step<T>(&self, name: &'static str, args: Result<String>) -> Step<T> {
        Step {
            name,
            args,
            saga: self.saga,
            retry: None,
            timeout: None,
            heartbeat_timeout: None,
            undo: None,
            output: PhantomData,
        }
    }
}

/// Adds `nano` nano-units of `currency` to the charges of the step attempt running, recorded with
/// its outcome and counted in the run's cost; an unknown currency fails the step at once with
/// `InvalidArgument`, once the attempt ended. `InvalidArgument` for `nano` over `i64::MAX`.
///
/// # Panics
///
/// Outside a step attempt, as `step_key`.
pub fn charge(currency: &str, nano: u64) -> Result<()> {
    attempt::charge(currency, nano).map_err(Error::InvalidArgument)
}

/// Tells the worker that the step attempt running is alive: a step with a `heartbeat_timeout`
/// fails its attempt with a retryable `StepTimeout` once that long passed without one. An attempt
/// the worker abandoned stops there.
///
/// # Panics
///
/// Outside a step attempt, as `step_key`.
pub fn heartbeat() -> Result<()> {
    attempt::heartbeat();
    Ok(())
}

/// `<run>/<step>/<occurrence>`, the same for every attempt and replay of the step running.
///
/// # Panics
///
/// Outside a step attempt: the workflow code calling it traps, a bug of the code.
pub fn step_key() -> String {
    attempt::step_key()
}

pub(crate) fn answer<T: DeserializeOwned>(
    ended: std::result::Result<String, wit::Raised>,
) -> Result<T> {
    Ok(serde_json::from_str(&ended?)?)
}

/// The logger of a run, `c.log`: lines the host writes once the replay is live.
#[derive(Clone)]
pub struct Log(());

macro_rules! level {
    ($name:ident, $level:ident) => {
        pub fn $name(&self, message: impl Display) {
            wit::log(wit::Level::$level, &message.to_string());
        }
    };
}

impl Log {
    level!(trace, Trace);
    level!(debug, Debug);
    level!(info, Info);
    level!(warn, Warn);
    level!(error, Error);
}

/// A receive of a message, awaited to take it.
#[must_use = "a receive does nothing until awaited"]
pub struct Receive<T> {
    name: String,
    timeout: Option<Duration>,
    output: PhantomData<fn() -> T>,
}

impl<T> Receive<T> {
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

impl<T: DeserializeOwned + 'static> IntoFuture for Receive<T> {
    type Output = Result<T>;
    type IntoFuture = LocalFuture<Result<T>>;

    fn into_future(self) -> Self::IntoFuture {
        let Receive { name, timeout, .. } = self;
        Box::pin(async move {
            let timeout = timeout.map(call_millis).transpose()?;
            answer(Calling::new(move || wit::receive(&name, timeout)).await)
        })
    }
}

/// A wait for a predicate, awaited to wait for it: whether it held before the timeout.
#[must_use = "a wait does nothing until awaited"]
pub struct WaitUntil {
    predicate: Box<dyn Fn() -> bool>,
    timeout: Option<Duration>,
}

impl WaitUntil {
    /// Gives `false` once it passed first.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

impl IntoFuture for WaitUntil {
    type Output = Result<bool>;
    type IntoFuture = LocalFuture<Result<bool>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let timeout = self.timeout.map(call_millis).transpose()?;
            answer(Calling::until(move || wit::wait_until(timeout), self.predicate).await)
        })
    }
}

/// A send from a workflow, awaited to send it.
#[must_use = "a send does nothing until awaited"]
pub struct SendFromWorkflow {
    run: String,
    name: String,
    value: Result<String>,
    id: Option<String>,
}

impl SendFromWorkflow {
    /// Delivers the message once whatever the number of sends with this id.
    pub fn id(mut self, id: &str) -> Self {
        self.id = Some(id.to_owned());
        self
    }
}

impl IntoFuture for SendFromWorkflow {
    type Output = Result<()>;
    type IntoFuture = LocalFuture<Result<()>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let SendFromWorkflow {
                run,
                name,
                value: sent,
                id,
            } = self;
            let sent = sent?;
            answer(Calling::new(move || wit::send(&run, &name, &sent, id.as_deref())).await)
        })
    }
}

/// A step call, awaited to run it; its options are set first.
#[must_use = "a step does nothing until awaited"]
pub struct Step<T> {
    name: &'static str,
    args: Result<String>,
    saga: Option<u64>,
    retry: Option<crate::Retry>,
    timeout: Option<Duration>,
    heartbeat_timeout: Option<Duration>,
    undo: Option<String>,
    output: PhantomData<fn() -> T>,
}

impl<T> Step<T> {
    pub fn retry(mut self, retry: crate::Retry) -> Self {
        self.retry = Some(retry);
        self
    }

    /// Per attempt, instead of the workflow's or the worker's `step_timeout`.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// The longest an attempt may go without `s::heartbeat()`, instead of its workflow's
    /// `heartbeat_timeout`: an attempt silent for longer fails with a retryable `StepTimeout`.
    pub fn heartbeat_timeout(mut self, timeout: Duration) -> Self {
        self.heartbeat_timeout = Some(timeout);
        self
    }

    /// The step has an undo, which the module runs under its name.
    #[doc(hidden)]
    pub fn __undone(mut self) -> Self {
        self.undo = Some(undo_name(self.name));
        self
    }
}

/// What the runner calls the undo of the step `step` by, which no step can be named.
pub(crate) fn undo_name(step: &str) -> String {
    format!("undo:{step}")
}

impl<T: DeserializeOwned + 'static> IntoFuture for Step<T> {
    type Output = Result<T>;
    type IntoFuture = LocalFuture<Result<T>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let backoff = |r: crate::Retry| {
                Ok::<_, Error>(wit::Backoff {
                    max_attempts: r.max_attempts,
                    initial_ms: call_millis(r.initial)?,
                    max_ms: call_millis(r.max)?,
                    multiplier: r.multiplier,
                    deadline_ms: r.deadline.map(call_millis).transpose()?,
                })
            };
            let settings = wit::StepSettings {
                retry: self.retry.map(backoff).transpose()?,
                timeout_ms: self.timeout.map(call_millis).transpose()?,
                heartbeat_timeout_ms: self.heartbeat_timeout.map(call_millis).transpose()?,
                undo: self.undo,
                saga: self.saga,
            };
            let (name, args) = (self.name, self.args?);
            answer(Calling::new(move || wit::step_with(name, &args, &settings)).await)
        })
    }
}
