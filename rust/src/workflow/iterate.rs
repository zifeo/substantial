//! Loops and compression (I-12): in Rust, what the loop needs is in its state.

use std::future::Future;
use std::ops::ControlFlow;

use serde::Serialize;
use serde::de::DeserializeOwned;

use super::context::Context;
use super::{AsWorkflow, argument_json, decode, input_object, json};
use crate::error::{Continuation, Error, Result};
use crate::proto::boundary::v1::{self as b, call::Call, called::Called};

/// The state a compression carries, an object as the first one is.
fn state_json(state: &impl Serialize) -> Result<Vec<u8>> {
    let json = super::to_json(state).map_err(|e| {
        Error::NotCompressible(format!(
            "the state of iterate does not serialize to JSON: {e}"
        ))
    })?;
    match json.first() {
        Some(b'{') => Ok(json),
        _ => Err(Error::NotCompressible(format!(
            "the state of iterate is a JSON object, not {}",
            String::from_utf8_lossy(&json)
        ))),
    }
}

impl Context {
    /// Runs `body` from `init`, or from the state a previous run of the chain carried, until it
    /// breaks with the last state. At each boundary past the threshold, the run continues as new
    /// with the chain's input and the state; the error it returns ends the run, so propagate it.
    pub async fn iterate<S, F, Fut>(&self, init: S, mut body: F) -> Result<S>
    where
        S: Serialize + DeserializeOwned,
        F: FnMut(Context, S) -> Fut,
        Fut: Future<Output = Result<ControlFlow<S, S>>>,
    {
        let mut state = self.iteration(init)?;
        loop {
            state = match body(self.clone(), state).await? {
                ControlFlow::Break(last) => return Ok(last),
                ControlFlow::Continue(next) => next,
            };
            self.boundary(&state)?;
        }
    }

    /// The state a loop starts from: `init`, or the one a previous run of the chain carried.
    pub(crate) fn iteration<S: Serialize + DeserializeOwned>(&self, init: S) -> Result<S> {
        // § h8wg39cct.c@trfkf
        let initial = json(argument_json(&init, "the state of iterate")?)?;
        match self.shared.call(Call::Iterate(initial))? {
            // § one hy3f1z5jj@zt7m7
            Called::Value(v) => decode(Some(v)),
            other => Err(Error::Protocol(format!("iterate answered {other:?}"))),
        }
    }

    /// Continue with the chain input and loop state once history passes the threshold.
    pub(crate) fn boundary<S: Serialize>(&self, state: &S) -> Result<()> {
        // § one hy3f1z5jj@twjax
        match self.compresses()? {
            true => Err(self.compressed(state)?),
            false => Ok(()),
        }
    }

    /// The end of a run whose loop continues as a new one with `state`.
    pub(crate) fn compressed<S: Serialize>(&self, state: &S) -> Result<Error> {
        // § hy3f1z5jj.b@x2xhm
        Ok(Error::ContinuedAsNew(Continuation {
            workflow: None,
            input: self.shared.input(),
            // § hy3f1z5jj.c@bmatx
            state: Some(state_json(state)?),
            // § end hy3f1z5jj.c
        }))
    }

    /// Whether the history passed the worker's `continue_as_new_after`.
    pub(crate) fn compresses(&self) -> Result<bool> {
        let call = Call::ShouldContinueAsNew(b::call::ShouldContinue {});
        match self.shared.call(call)? {
            Called::Value(v) => decode(Some(v)),
            other => Err(Error::Protocol(format!(
                "should_continue_as_new answered {other:?}"
            ))),
        }
    }

    /// Ends the run and starts the next of its chain with `input`, once returned as the
    /// workflow's error: `return Err(c.continue_as_new(..).await)`.
    pub async fn continue_as_new(&self, input: impl Serialize) -> Error {
        // § w5516her5@p3daf
        // silcrow:follow
        continuation(None, input)
    }

    /// As `continue_as_new`, which waits for nothing.
    #[cfg(feature = "wasm-runner")]
    pub(crate) fn continue_as_new_with(&self, input: serde_json::Value) -> Error {
        // § w5516her5@a92ze
        // silcrow:follow
        continuation(None, input)
    }

    /// As `continue_as_new_to`, into the workflow a script or a module names.
    #[cfg(any(feature = "script-runner", feature = "wasm-runner"))]
    pub(crate) fn continue_as_new_named(&self, workflow: String, input: impl Serialize) -> Error {
        // § w5516her5@btpqj
        match crate::names::check_key("workflow name", &workflow) {
            Ok(_) => continuation(Some(workflow), input),
            Err(e) => e,
        }
    }

    /// As `continue_as_new`, the next run being of `workflow`.
    pub async fn continue_as_new_to<W: AsWorkflow + ?Sized>(
        &self,
        workflow: &W,
        input: impl Serialize,
    ) -> Error {
        // § w5516her5@yg0ad
        let workflow = workflow.workflow();
        continuation(Some(workflow.name().to_owned()), input)
    }
}

fn continuation(workflow: Option<String>, input: impl Serialize) -> Error {
    // § aaev3rs1q.b@yrc5p
    match input_object(input) {
        // § one w5516her5@w23dv
        Ok(input) => Error::ContinuedAsNew(Continuation {
            workflow,
            input,
            state: None,
        }),
        Err(e) => e,
    }
}
