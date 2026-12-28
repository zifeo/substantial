//! Rollbacks and sagas (I-10): the core says which steps to undo, the host runs their undos.

use std::future::Future;

use super::context::Context;
use super::scheduler::{CallFuture, StepSpec};
use super::with_context;
use crate::error::{Error, Result};
use crate::proto::boundary::v1::{self as b, call::Call, called::Called};

fn undos(called: Called) -> Result<Vec<b::Undo>> {
    match called {
        Called::Undos(u) => Ok(u.undos),
        other => Err(Error::Protocol(format!("expected undos, got {other:?}"))),
    }
}

impl Context {
    /// Runs `f` in a saga: on an error, the undos of the steps called through its context, most
    /// recent first, then the error again. Those steps are then off the stack of a later rollback.
    pub async fn saga<T, F, Fut>(&self, f: F) -> Result<T>
    where
        F: FnOnce(Context) -> Fut,
        Fut: Future<Output = Result<T>>,
    {
        let scoped = self.begin_saga()?;
        // Declared steps find their context there, so that they join the saga too.
        let result = with_context(scoped.clone(), f(scoped.clone())).await;
        // Continuing as new is no failure: nothing is undone.
        // § one ctp0q370t.a@2yf3e, ctp0q370t.b@1yh3a
        let failed = matches!(&result, Err(e) if !matches!(e, Error::ContinuedAsNew(_)));
        self.end_saga(&scoped, failed).await?;
        result
    }

    /// Opens a saga: the context whose steps belong to it.
    pub(crate) fn begin_saga(&self) -> Result<Context> {
        match self
            .shared
            .call(Call::SagaBegin(b::call::SagaBegin { parent: self.saga }))?
        {
            Called::Saga(id) => Ok(Context::in_saga(self.shared.clone(), Some(id))),
            other => Err(Error::Protocol(format!("saga_begin answered {other:?}"))),
        }
    }

    /// Ends the saga of `scoped`, opened from this context, with the undos of its steps if it
    /// failed.
    pub(crate) async fn end_saga(&self, scoped: &Context, failed: bool) -> Result<()> {
        let saga = scoped
            .saga
            .ok_or_else(|| Error::Protocol("no saga to end".into()))?;
        let ended = self.shared.call(Call::SagaEnd(b::call::SagaEnd {
            saga,
            failed,
            parent: self.saga,
        }))?;
        // § ctp0q370t@fgyee
        match (failed, ended) {
            (true, ended) => self.run_undos(undos(ended)?).await,
            (false, Called::Done(_)) => Ok(()),
            (false, other) => Err(Error::Protocol(format!("saga_end answered {other:?}"))),
        }
        // § end ctp0q370t
    }

    /// Runs the undos of every step so far, most recent first; return the error it gives to end
    /// the run failed with `RolledBack`: `return Err(c.rollback(..).await)`.
    pub async fn rollback(&self, reason: &str) -> Error {
        // § zjw5cess8@wdtw6
        let undone = async {
            let undos = undos(self.shared.call(Call::Rollback(b::Empty {}))?)?;
            self.run_undos(undos).await
        };
        match undone.await {
            // § one esrj9sk56.c@f8m9d
            Ok(()) => Error::RolledBack(reason.to_owned()),
            Err(e) => e,
        }
    }

    async fn run_undos(&self, undos: Vec<b::Undo>) -> Result<()> {
        for u in undos {
            let (undo, retry, timeout, heartbeat) = self.shared.undo(u.call).ok_or_else(|| {
                Error::Protocol(format!("undo of call {} without an undo", u.call))
            })?;
            // § a5c1mfs8d.a@a9mph
            let options = b::StepOptions {
                retry,
                timeout_ms: Some(timeout),
                occurrence: Some(u.occurrence),
                ..Default::default()
            };
            // § end a5c1mfs8d.a
            let call = Call::Step(b::call::Step {
                name: u.name.clone(),
                options: Some(options),
            });
            let spec = StepSpec {
                body: undo(u.value),
                heartbeat,
                undo: None,
            };
            match CallFuture::new(self.shared.clone(), call, Some(spec)).await {
                Ok(_) => {}
                Err(Error::StepFailed { error, .. }) => {
                    // § j5gf2r47g@ejkf9
                    return Err(Error::UndoFailed {
                        step: u.name,
                        error,
                    });
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}
