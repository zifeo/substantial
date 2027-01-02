//! Loops and continuations, as in the Rust host.

use std::future::Future;
use std::ops::ControlFlow;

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
    /// ends the run, so propagate it.
    pub async fn iterate<S, F, Fut>(&self, init: S, mut body: F) -> Result<S>
    where
        S: Serialize + DeserializeOwned,
        F: FnMut(Context, S) -> Fut,
        Fut: Future<Output = Result<ControlFlow<S, S>>>,
    {
        // § one .:ea0fw6qrw.b@rq7yf
        let first = to_text(&init).map_err(|e| {
            Error::InvalidArgument(format!("the state of iterate is not JSON: {e}"))
        })?;
        let first = wit::iteration(&first).map_err(Error::from)?;
        let mut state: S = serde_json::from_str(&first)?;
        loop {
            state = match body(self.clone(), state).await? {
                ControlFlow::Break(last) => return Ok(last),
                ControlFlow::Continue(next) => next,
            };
            if wit::compresses().map_err(Error::from)? {
                // § .:hy3f1z5jj.c@b5hf2
                let state = to_text(&state).map_err(|e| {
                    Error::NotCompressible(format!(
                        "the state of iterate does not serialize to JSON: {e}"
                    ))
                })?;
                // § end .:hy3f1z5jj.c
                return Err(wit::compress(&state).into());
            }
        }
    }

    /// Ends the run and starts the next of its chain with `input`, once returned as the workflow's
    /// error: `return Err(c.continue_as_new(..).await)`.
    pub async fn continue_as_new(&self, input: impl Serialize) -> Error {
        // § .:w5516her5@1ra11
        continuation(input, None)
    }

    /// As `continue_as_new`, the next run being of `workflow`.
    pub async fn continue_as_new_to<W: AsWorkflow + ?Sized>(
        &self,
        workflow: &W,
        input: impl Serialize,
    ) -> Error {
        // § .:w5516her5@x2h9g
        let workflow = workflow.workflow();
        continuation(input, Some(workflow.name()))
    }
}

fn continuation(input: impl Serialize, to: Option<&str>) -> Error {
    match input_text(input) {
        Ok(input) => Error::from(wit::continue_as_new(&input, to)),
        Err(e) => e,
    }
}
