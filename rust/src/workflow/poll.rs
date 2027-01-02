//! `Context::poll`: a step tried again until it returns a value or its timeout passes.

use std::future::{Future, IntoFuture};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::context::Context;
use super::step::Step;
use super::{Retry, with_context};
use crate::error::{Error, Result};
use crate::shared::call_millis;

/// What a poll tries: a step of its own, or the code that calls a declared one and may make its
/// answer from what it was given, so that each of its tries is recorded.
enum Tries<T> {
    Step(Box<dyn Fn(Option<Retry>) -> Step<Option<T>> + Send + Sync>),
    Code(Box<dyn Fn() -> BoxFuture<'static, Result<Option<T>>> + Send + Sync>),
}

impl Context {
    /// Runs `f` as the step `name` until it returns `Some`, `every` apart; `None` once `timeout`,
    /// counted from the first call, has passed. The run records the answer alone, however many
    /// tries it took: `Ok(None)` is "not ready", so a value that serializes to `null` never is.
    /// `every` and `timeout` are required.
    pub fn poll<T, E, F, Fut>(&self, name: &str, f: F) -> Poll<T>
    where
        T: Serialize + DeserializeOwned + Send + 'static,
        E: Into<Box<dyn std::error::Error + Send + Sync>> + 'static,
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Option<T>, E>> + Send + 'static,
    {
        let (c, name, f) = (self.clone(), name.to_owned(), Arc::new(f));
        self.polling(Tries::Step(Box::new(move |retry| {
            let f = f.clone();
            let step = c.step(&name, move || f());
            match retry {
                Some(retry) => step.retry(retry),
                None => step,
            }
        })))
    }

    fn polling<T>(&self, tries: Tries<T>) -> Poll<T> {
        Poll {
            ctx: self.clone(),
            tries,
            every: None,
            timeout: None,
            retry: None,
        }
    }

    /// As `poll`, each try the step that `call` calls, one declared with `#[step]` which returns
    /// an `Option`: `c.poll_step(move || ready(order))`. Its retry is the step's own. Each try is a
    /// step recorded, as `call` is given what it returned.
    pub fn poll_step<T, F, Fut>(&self, call: F) -> Poll<T>
    where
        T: Send + 'static,
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Option<T>>> + Send + 'static,
    {
        let c = self.clone();
        self.polling(Tries::Code(Box::new(move || {
            Box::pin(with_context(c.clone(), call()))
        })))
    }
}

/// A poll, awaited to run it; `every` and `timeout` are required, `retry` is each try's.
#[must_use = "a poll does nothing until awaited"]
pub struct Poll<T> {
    ctx: Context,
    tries: Tries<T>,
    every: Option<Duration>,
    timeout: Option<Duration>,
    retry: Option<Retry>,
}

impl<T> Poll<T> {
    /// The sleep between two tries, positive.
    pub fn every(mut self, every: Duration) -> Self {
        self.every = Some(every);
        self
    }

    /// Counted from the first call: the poll returns `None` once it passed.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// The retry of each try, as a step's.
    pub fn retry(mut self, retry: Retry) -> Self {
        self.retry = Some(retry);
        self
    }
}

impl<T: DeserializeOwned + Send + 'static> IntoFuture for Poll<T> {
    type Output = Result<Option<T>>;
    type IntoFuture = BoxFuture<'static, Result<Option<T>>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let every = self.every.filter(|e| !e.is_zero()).ok_or_else(|| {
                Error::InvalidArgument(format!(
                    "every is a positive duration, not {}",
                    shown(self.every)
                ))
            })?;
            let timeout = self.timeout.ok_or_else(|| {
                Error::InvalidArgument("timeout is a duration, not missing".into())
            })?;
            let (every_ms, timeout_ms) = (call_millis(every)?, call_millis(timeout)?);
            let (c, retry) = (self.ctx, self.retry);
            match &self.tries {
                // § one t8rxbacfw@r7y8z
                Tries::Step(step) => {
                    if let Some(answer) = step(retry).polled(every_ms, timeout_ms).await? {
                        return Ok(answer);
                    }
                }
                Tries::Code(_) if retry.is_some() => {
                    return Err(Error::InvalidArgument(
                        "a poll_step takes no retry: its step declares it".into(),
                    ));
                }
                // § one t8rxbacfw.f@7zv85
                Tries::Code(_) => {}
            }
            // § t8rxbacfw.d@j0p5p
            let deadline = c.now().await? + timeout;
            loop {
                let value = match &self.tries {
                    Tries::Step(step) => step(retry).await?,
                    Tries::Code(call) => call().await?,
                };
                if value.is_some() {
                    return Ok(value);
                }
                // § c5kkpjdz5@5pner
                let left = deadline - c.now().await?;
                // A negative left is not a std duration: the timeout passed.
                let Ok(left) = left.to_std() else {
                    return Ok(None);
                };
                if left.is_zero() {
                    return Ok(None);
                }
                c.sleep(every.min(left)).await?;
            }
        })
    }
}

fn shown(d: Option<Duration>) -> String {
    d.map_or_else(|| "missing".into(), |d| format!("{d:?}"))
}
