//! `Context::poll_step`, as in the Rust host: a step tried again after a sleep until it returns a
//! value or its timeout passes.

use std::future::{Future, IntoFuture};
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use crate::context::Context;
use crate::error::{Error, Result};
use crate::saga::within;
use crate::shared::call_millis;

type LocalFuture<T> = Pin<Box<dyn Future<Output = T>>>;

impl Context {
    /// Calls the step that `call` calls, one declared with `#[step]` which returns an `Option`,
    /// until it returns `Some`, sleeping `every` between two tries: `c.poll_step(move ||
    /// ready(order))`. `None` once `timeout`, counted from the first call, has passed. Each try is a
    /// step of its own, recorded. `every` and `timeout` are required.
    pub fn poll_step<T, F, Fut>(&self, call: F) -> Poll<T>
    where
        F: Fn() -> Fut + 'static,
        Fut: Future<Output = Result<Option<T>>> + 'static,
    {
        Poll {
            ctx: self.clone(),
            attempt: Rc::new(move || Box::pin(call())),
            every: None,
            timeout: None,
        }
    }
}

/// A poll, awaited to run it; `every` and `timeout` are required.
#[must_use = "a poll does nothing until awaited"]
pub struct Poll<T> {
    ctx: Context,
    attempt: Rc<dyn Fn() -> LocalFuture<Result<Option<T>>>>,
    every: Option<Duration>,
    timeout: Option<Duration>,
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
}

impl<T: 'static> IntoFuture for Poll<T> {
    type Output = Result<Option<T>>;
    type IntoFuture = LocalFuture<Result<Option<T>>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let every = self.every.filter(|e| !e.is_zero()).ok_or_else(|| {
                let shown = self
                    .every
                    .map_or_else(|| "missing".into(), |e| format!("{e:?}"));
                Error::InvalidArgument(format!("every is a positive duration, not {shown}"))
            })?;
            let timeout = self.timeout.ok_or_else(|| {
                Error::InvalidArgument("timeout is a duration, not missing".into())
            })?;
            // Before the first call, so that nothing is recorded of a poll refused.
            call_millis(every)?;
            call_millis(timeout)?;
            let c = self.ctx;
            // § one .:c5kkpjdz5.a@wet13, .:c5kkpjdz5.b@8g5j4
            let deadline = c.now().await? + timeout;
            loop {
                if let Some(value) = within(c.saga, (self.attempt)()).await? {
                    return Ok(Some(value));
                }
                // A negative left is not a std duration: the timeout passed.
                match (deadline - c.now().await?).to_std() {
                    Ok(left) if !left.is_zero() => c.sleep(every.min(left)).await?,
                    _ => return Ok(None),
                }
            }
        })
    }
}
