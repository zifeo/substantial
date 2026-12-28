//! Children and chains, as in the Rust host.

use std::future::{Future, IntoFuture};
use std::marker::PhantomData;
use std::pin::Pin;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::__bindings::substantial::wasm::context as wit;
use crate::context::{Context, SendFromWorkflow, answer};
use crate::error::{Error, Result};
use crate::executor::Calling;
use crate::json::to_text;
use crate::shared::call_millis;
use crate::shared::cost::Budget;
use crate::workflow::AsWorkflow;

type LocalFuture<T> = Pin<Box<dyn Future<Output = T>>>;

/// An input as JSON text.
pub(crate) fn input_text(input: impl Serialize) -> Result<String> {
    // § one .:ea0fw6qrw.b@2dvw0
    to_text(&input).map_err(|e| Error::InvalidArgument(format!("the input is not JSON: {e}")))
}

/// A run started by this one, whose result is an `O`.
pub struct Child<O> {
    ctx: Context,
    chain: String,
    output: PhantomData<fn() -> O>,
}

impl<O> Clone for Child<O> {
    fn clone(&self) -> Self {
        Self {
            ctx: self.ctx.clone(),
            chain: self.chain.clone(),
            output: PhantomData,
        }
    }
}

impl Context {
    /// Starts a child run of `workflow`, which any worker may serve, under `.id(..)`, or an id
    /// derived from this run's.
    pub fn start<W: AsWorkflow + ?Sized>(
        &self,
        workflow: &W,
        input: impl Serialize,
    ) -> StartChild<W::Output> {
        let workflow = workflow.workflow();
        StartChild {
            ctx: self.clone(),
            workflow: workflow.name().to_owned(),
            version: workflow.version(),
            input: input_text(input),
            id: None,
            budget: workflow.budget().cloned(),
            abandon: false,
            output: PhantomData,
        }
    }

    /// The child whose chain is `chain`, which this run or an earlier one of its chain started.
    /// `RunNotFound` for a chain that is no child of this one, or is past its retention.
    pub async fn child<O>(&self, chain: &str) -> Result<Child<O>> {
        let of = chain.to_owned();
        Ok(Child {
            ctx: self.clone(),
            chain: answer(Calling::new(move || wit::child(&of)).await)?,
            output: PhantomData,
        })
    }

    /// The value the chain `chain` ended with, a child of this run or not; `RunFailed` if it failed
    /// or was cancelled, `RunNotFound` if there is none, with `.timeout(..)`, `WaitTimeout` once it
    /// passed first.
    pub fn result<T: DeserializeOwned>(&self, chain: &str) -> ChainResult<T> {
        ChainResult {
            chain: chain.to_owned(),
            timeout: None,
            output: PhantomData,
        }
    }
}

/// The end of a chain, awaited to wait for it.
#[must_use = "a result does nothing until awaited"]
pub struct ChainResult<T> {
    chain: String,
    timeout: Option<Duration>,
    output: PhantomData<fn() -> T>,
}

impl<T> ChainResult<T> {
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }
}

impl<T: DeserializeOwned + 'static> IntoFuture for ChainResult<T> {
    type Output = Result<T>;
    type IntoFuture = LocalFuture<Result<T>>;

    fn into_future(self) -> Self::IntoFuture {
        let ChainResult { chain, timeout, .. } = self;
        Box::pin(async move {
            let timeout = timeout.map(call_millis).transpose()?;
            answer(Calling::new(move || wit::result(&chain, timeout)).await)
        })
    }
}

/// A start of a child run, awaited to start it.
#[must_use = "a start does nothing until awaited"]
pub struct StartChild<O> {
    ctx: Context,
    workflow: String,
    version: Option<u32>,
    input: Result<String>,
    id: Option<String>,
    budget: Option<Budget>,
    abandon: bool,
    output: PhantomData<fn() -> O>,
}

impl<O> StartChild<O> {
    /// Lets the child go on when this run ends, which otherwise cancels it.
    pub fn abandon(mut self) -> Self {
        self.abandon = true;
        self
    }

    /// Starts the child under this id instead of one derived from the parent's.
    pub fn id(mut self, id: &str) -> Self {
        self.id = Some(id.to_owned());
        self
    }

    /// The child's budget, instead of its workflow's.
    pub fn budget(mut self, budget: impl Into<Budget>) -> Self {
        self.budget = Some(budget.into());
        self
    }
}

impl<O: 'static> IntoFuture for StartChild<O> {
    type Output = Result<Child<O>>;
    type IntoFuture = LocalFuture<Result<Child<O>>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(async move {
            let input = self.input?;
            let options = wit::StartOptions {
                id: self.id,
                version: self.version,
                budget: self.budget.map(|b| {
                    let limits = b.0.into_iter();
                    limits
                        .map(|(meter, most)| wit::Limit { meter, most })
                        .collect()
                }),
                abandon: self.abandon,
            };
            let workflow = self.workflow;
            let start = Calling::new(move || wit::start(&workflow, &input, &options));
            Ok(Child {
                ctx: self.ctx,
                chain: answer(start.await)?,
                output: PhantomData,
            })
        })
    }
}

impl<O> Child<O> {
    /// The child's chain: the id a client gives its run.
    pub fn chain(&self) -> &str {
        &self.chain
    }

    /// Whether the child's chain ended, as this replay has seen so far: for a `wait_until`.
    pub fn done(&self) -> bool {
        wit::child_done(&self.chain)
    }

    /// The value the child's chain ended with; `RunFailed` if it failed or was cancelled.
    pub async fn result(&self) -> Result<O>
    where
        O: DeserializeOwned,
    {
        let chain = self.chain.clone();
        answer(Calling::new(move || wit::child_result(&chain)).await)
    }

    /// Sends the child a message, as `Context::send`.
    pub fn send(&self, name: &str, value: impl Serialize) -> SendFromWorkflow {
        self.ctx.send(&self.chain, name, value)
    }

    /// Cancels the child; returns once the outcome is recorded, before the child ends: `result()`
    /// then fails with `RunFailed`, cancelled.
    pub async fn cancel(&self, reason: &str) -> Result<()> {
        let (chain, reason) = (self.chain.clone(), reason.to_owned());
        answer(Calling::new(move || wit::child_cancel(&chain, &reason)).await)
    }
}
