//! `Context::schedule`, as in the Rust host, which works out the fires.

use std::future::Future;
use std::ops::ControlFlow;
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
    /// returns ends the run, so propagate it.
    pub async fn schedule<F, Fut>(&self, mut body: F) -> Result<()>
    where
        F: FnMut(Context, DateTime<Utc>) -> Fut,
        Fut: Future<Output = Result<ControlFlow<()>>>,
    {
        let fires = Rc::new(wit::schedule().map_err(Error::from)?);
        loop {
            let next = fires.clone();
            let at: DateTime<Utc> = answer(Calling::new(move || next.next()).await)?;
            if body(self.clone(), at).await?.is_break() {
                return Ok(());
            }
        }
    }
}
