//! Loops and continuations, as in the Rust host.

use std::future::{Future, IntoFuture};
use std::ops::ControlFlow;
use std::pin::Pin;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::__bindings::substantial::wasm::context as wit;
use crate::child::input_text;
use crate::context::Context;
use crate::error::{Error, Result};
use crate::json::to_text;
use crate::workflow::AsWorkflow;

impl Context {
    /// Runs `body` from `init`, or from the state a previous run of the chain carried, until it
    /// breaks with the last state. Between two turns, once the history passed the worker's
    /// threshold, the run continues as new with the chain's input and the state; the error it returns
    /// ends the run, so propagate it. `.upgrade()` also continues once the worker serves a higher
    /// version of the workflow than the run's, into the highest one.
    pub fn iterate<S, F, Fut>(&self, init: S, body: F) -> Iterate<'_, S, F>
    where
        S: Serialize + DeserializeOwned,
        F: FnMut(Context, S) -> Fut,
        Fut: Future<Output = Result<ControlFlow<S, S>>>,
    {
        Iterate {
            c: self,
            init,
            body,
            upgrade: false,
        }
    }

    /// Ends the run and starts the next of its chain with `input`, once returned as the workflow's
    /// error: `return Err(c.continue_as_new(..).await)`. The run keeps its version.
    pub async fn continue_as_new(&self, input: impl Serialize) -> Error {
        continuation(input, None)
    }

    /// As `continue_as_new`, the next run being of `workflow`, with its version or without one.
    pub async fn continue_as_new_to<W: AsWorkflow + ?Sized>(
        &self,
        workflow: &W,
        input: impl Serialize,
    ) -> Error {
        let workflow = workflow.workflow();
        let to = wit::Target {
            workflow: workflow.name().to_owned(),
            version: workflow.version(),
        };
        continuation(input, Some(to))
    }
}

fn continuation(input: impl Serialize, to: Option<wit::Target>) -> Error {
    match input_text(input) {
        Ok(input) => Error::from(wit::continue_as_new(&input, to.as_ref())),
        Err(e) => e,
    }
}

/// A loop of `Context::iterate`, run when awaited.
#[must_use = "a loop does nothing until awaited"]
pub struct Iterate<'a, S, F> {
    c: &'a Context,
    init: S,
    body: F,
    upgrade: bool,
}

impl<S, F> Iterate<'_, S, F> {
    /// Continues between two turns into the highest version of the workflow the worker serves, once
    /// it is higher than the run's.
    pub fn upgrade(mut self) -> Self {
        self.upgrade = true;
        self
    }
}

impl<'a, S, F, Fut> IntoFuture for Iterate<'a, S, F>
where
    S: Serialize + DeserializeOwned + 'a,
    F: FnMut(Context, S) -> Fut + 'a,
    Fut: Future<Output = Result<ControlFlow<S, S>>> + 'a,
{
    type Output = Result<S>;
    type IntoFuture = Pin<Box<dyn Future<Output = Result<S>> + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        let Iterate {
            c,
            init,
            mut body,
            upgrade,
        } = self;
        Box::pin(async move {
            // § one .:ea0fw6qrw.b@fv158
            let first = to_text(&init).map_err(|e| {
                Error::InvalidArgument(format!("the state of iterate is not JSON: {e}"))
            })?;
            let first = wit::iteration(&first).map_err(Error::from)?;
            let mut state: S = serde_json::from_str(&first)?;
            loop {
                state = match body(c.clone(), state).await? {
                    ControlFlow::Break(last) => return Ok(last),
                    ControlFlow::Continue(next) => next,
                };
                if wit::compresses(upgrade).map_err(Error::from)? {
                    // § .:hy3f1z5jj.c@n95nf
                    let state = to_text(&state).map_err(|e| {
                        Error::NotCompressible(format!(
                            "the state of iterate does not serialize to JSON: {e}"
                        ))
                    })?;
                    // § end .:hy3f1z5jj.c
                    return Err(wit::compress(&state, upgrade).into());
                }
            }
        })
    }
}
