//! What a workflow is named by where one is passed, as in the Rust host.

use std::future::Future;
use std::marker::PhantomData;

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::context::Context;
use crate::error::Result;
use crate::shared::cost::Budget;

/// A workflow to start or to continue as: its name, its version and its budget. Its code never runs
/// here, as the worker that serves it runs its own.
pub struct Workflow<O> {
    name: String,
    version: Option<u32>,
    budget: Option<Budget>,
    output: PhantomData<fn() -> O>,
}

impl<O> Clone for Workflow<O> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            version: self.version,
            budget: self.budget.clone(),
            output: PhantomData,
        }
    }
}

impl<O: Serialize + 'static> Workflow<O> {
    pub fn new<I, F, Fut>(name: &str, _: F) -> Self
    where
        I: DeserializeOwned + 'static,
        F: Fn(Context, I) -> Fut + 'static,
        Fut: Future<Output = Result<O>> + 'static,
    {
        Self::named(name)
    }

    /// A workflow that takes no input (it is given `{}`).
    pub fn without_input<F, Fut>(name: &str, _: F) -> Self
    where
        F: Fn(Context) -> Fut + 'static,
        Fut: Future<Output = Result<O>> + 'static,
    {
        Self::named(name)
    }
}

impl<O> Workflow<O> {
    #[doc(hidden)]
    pub fn named(name: &str) -> Self {
        Self {
            name: name.to_owned(),
            version: None,
            budget: None,
            output: PhantomData,
        }
    }

    pub fn with_version(mut self, version: u32) -> Self {
        self.version = Some(version);
        self
    }

    /// The budget of its runs started without one of their own.
    pub fn with_budget(mut self, budget: impl Into<Budget>) -> Self {
        self.budget = Some(budget.into());
        self
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn version(&self) -> Option<u32> {
        self.version
    }

    pub fn budget(&self) -> Option<&Budget> {
        self.budget.as_ref()
    }
}

/// What names a workflow where one is passed: a [`Workflow`], or a function `#[workflow]` declares,
/// by the function's name.
pub trait AsWorkflow {
    type Output;

    fn workflow(&self) -> Workflow<Self::Output>;
}

impl<O> AsWorkflow for Workflow<O> {
    type Output = O;

    fn workflow(&self) -> Workflow<O> {
        self.clone()
    }
}

impl<W: AsWorkflow + ?Sized> AsWorkflow for &W {
    type Output = W::Output;

    fn workflow(&self) -> Workflow<W::Output> {
        (**self).workflow()
    }
}
