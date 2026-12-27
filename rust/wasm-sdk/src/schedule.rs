//! `Context::schedule`, as in the Rust host, which works out the fires.

use std::future::{Future, IntoFuture};
use std::ops::ControlFlow;
use std::pin::Pin;
use std::rc::Rc;

use chrono::{DateTime, Utc};

use crate::__bindings::substantial::wasm::context as wit;
use crate::context::{Context, answer};
use crate::error::{Error, Result};
use crate::executor::Calling;

impl Context {
    /// Calls `body` at each fire time of the schedule a client configures with
    /// `Substantial::schedule`, the workflow's one loop, until it breaks; fires missed while no
    /// worker ran come oldest first, at most `backfill` of them. As in `iterate`, the error it
    /// returns ends the run, so propagate it, and `.upgrade()` moves the loop between two turns
    /// into the highest version of the workflow the worker serves.
    pub fn schedule<F, Fut>(&self, body: F) -> Schedule<'_, F>
    where
        F: FnMut(Context, DateTime<Utc>) -> Fut,
        Fut: Future<Output = Result<ControlFlow<()>>>,
    {
        Schedule {
            c: self,
            body,
            upgrade: false,
        }
    }
}

/// The loop of `Context::schedule`, run when awaited.
#[must_use = "a schedule does nothing until awaited"]
pub struct Schedule<'a, F> {
    c: &'a Context,
    body: F,
    upgrade: bool,
}

impl<F> Schedule<'_, F> {
    /// Continues between two turns into the highest version of the workflow the worker serves, once
    /// it is higher than the run's.
    pub fn upgrade(mut self) -> Self {
        self.upgrade = true;
        self
    }
}

impl<'a, F, Fut> IntoFuture for Schedule<'a, F>
where
    F: FnMut(Context, DateTime<Utc>) -> Fut + 'a,
    Fut: Future<Output = Result<ControlFlow<()>>> + 'a,
{
    type Output = Result<()>;
    type IntoFuture = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

    fn into_future(mut self) -> Self::IntoFuture {
        Box::pin(async move {
            let fires = Rc::new(wit::schedule(self.upgrade).map_err(Error::from)?);
            loop {
                let next = fires.clone();
                let at: DateTime<Utc> = answer(Calling::new(move || next.next()).await)?;
                if (self.body)(self.c.clone(), at).await?.is_break() {
                    return Ok(());
                }
            }
        })
    }
}
