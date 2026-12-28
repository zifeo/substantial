//! Rollbacks and sagas, as in the Rust host, which runs the undos.

use std::cell::Cell;
use std::future::Future;
use std::pin::pin;
use std::task::Poll;

use crate::__bindings::substantial::wasm::context as wit;
use crate::context::{Context, answer};
use crate::error::{Error, Result};
use crate::executor::Calling;

thread_local! {
    /// The saga of the code being polled, which the steps declared with `#[step]` join.
    static CURRENT: Cell<Option<u64>> = const { Cell::new(None) };
}

pub(crate) fn current_saga() -> Option<u64> {
    CURRENT.get()
}

/// `future`, each poll of it within the saga `saga`.
pub(crate) async fn within<F: Future>(saga: Option<u64>, future: F) -> F::Output {
    let mut future = pin!(future);
    std::future::poll_fn(|cx| {
        let outer = CURRENT.replace(saga);
        let polled: Poll<F::Output> = future.as_mut().poll(cx);
        CURRENT.set(outer);
        polled
    })
    .await
}

impl Context {
    /// Runs `f` in a saga: on an error, the undos of the steps called through its context, most
    /// recent first, then the error again. Those steps are then off the stack of a later rollback.
    pub async fn saga<T, F, Fut>(&self, f: F) -> Result<T>
    where
        F: FnOnce(Context) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let parent = self.saga;
        let saga = wit::saga(parent).map_err(Error::from)?;
        let mut scoped = self.clone();
        scoped.saga = Some(saga);
        let result = within(Some(saga), f(scoped)).await;
        // Continuing as new is no failure: nothing is undone.
        // § one .:ctp0q370t.a@n8v0b, .:ctp0q370t.b@5tjwv
        let failed = matches!(&result, Err(e) if !matches!(e, Error::ContinuedAsNew(_)));
        answer::<()>(Calling::new(move || wit::saga_end(saga, failed, parent)).await)?;
        result
    }

    /// Runs the undos of every step so far, most recent first; return the error it gives to end
    /// the run failed with `RolledBack`: `return Err(c.rollback(..).await)`.
    pub async fn rollback(&self, reason: &str) -> Error {
        let given = reason.to_owned();
        match Calling::new(move || wit::rollback(&given)).await {
            Err(e) => Error::from(e),
            Ok(_) => Error::RolledBack(reason.to_owned()),
        }
    }
}
