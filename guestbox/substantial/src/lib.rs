//! Workflows of Substantial written as scripts, in any language the sandbox has a guest of.
//!
//! An embedder says in a [`Kit`] what its scripts find beside Substantial's verbs, and takes a
//! workflow of a source with [`Kit::workflow`]. A script is replayed as any workflow: it runs
//! again from its start, the verbs answered from the history.

mod drive;
mod failures;
mod loops;
mod shell;
mod types;
mod verbs;

pub use types::Language;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use guestbox::{Guest, Limits};
use serde_json::Value;
use substantial::{Context, Permanent, Result, Retry, Workflow};

type Boxed = Box<dyn std::error::Error + Send + Sync>;
type Body =
    Arc<dyn Fn(Vec<Value>) -> BoxFuture<'static, std::result::Result<Value, Boxed>> + Send + Sync>;
type AtOnce =
    Arc<dyn Fn(Vec<Value>) -> std::result::Result<Value, guestbox::Failure> + Send + Sync>;

/// The settings of a step of a [`Kit`]: where `None`, those of its workflow or of the worker.
#[derive(Clone, Copy, Debug, Default)]
pub struct StepOptions {
    pub retry: Option<Retry>,
    /// Per attempt.
    pub timeout: Option<Duration>,
    /// The longest an attempt may go without a heartbeat.
    pub heartbeat_timeout: Option<Duration>,
}

#[derive(Clone)]
struct KitStep {
    body: Body,
    undo: Option<Body>,
    options: StepOptions,
}

/// What the scripts of an embedder find beside Substantial's verbs, and the bounds they run within.
#[derive(Clone)]
pub struct Kit {
    guest: Guest,
    limits: Limits,
    steps: BTreeMap<String, KitStep>,
    functions: BTreeMap<String, AtOnce>,
    modules: BTreeMap<String, Arc<str>>,
    signatures: BTreeMap<String, String>,
    types: String,
}

fn body<F, Fut, E>(f: F) -> Body
where
    F: Fn(Vec<Value>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = std::result::Result<Value, E>> + Send + 'static,
    E: Into<Boxed> + 'static,
{
    Arc::new(move |args| {
        let attempt = f(args);
        Box::pin(async move { attempt.await.map_err(kept) })
    })
}

/// `e` boxed, still permanent where it is an `anyhow::Error` that holds a `Permanent`.
fn kept<E: Into<Boxed> + 'static>(e: E) -> Boxed {
    let given = (&e as &dyn std::any::Any).downcast_ref::<anyhow::Error>();
    match given.is_some_and(|e| e.is::<Permanent>()) {
        true => Box::new(Permanent::new(e)),
        false => e.into(),
    }
}

impl Kit {
    /// `guest` is one prepared with the prelude of this crate for its language.
    pub fn new(guest: Guest, limits: Limits) -> Self {
        Self {
            guest,
            limits,
            steps: BTreeMap::new(),
            functions: BTreeMap::new(),
            modules: BTreeMap::new(),
            signatures: BTreeMap::new(),
            types: String::new(),
        }
    }

    /// Adds the step `name`, which a script calls as a method of its context: `f` runs once, its
    /// value recorded, so it may have any effect.
    #[must_use]
    pub fn step<F, Fut, E>(self, name: &str, options: StepOptions, f: F) -> Self
    where
        F: Fn(Vec<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Value, E>> + Send + 'static,
        E: Into<Boxed> + 'static,
    {
        let mut kit = self;
        let step = KitStep {
            body: body(f),
            undo: None,
            options,
        };
        kit.steps.insert(name.to_owned(), step);
        kit
    }

    /// How a saga or a rollback undoes the step `name`, added before: `f` gets the step's value,
    /// then its arguments.
    ///
    /// # Panics
    ///
    /// For a name that is no step of the kit.
    #[must_use]
    pub fn undo<F, Fut, E>(mut self, name: &str, f: F) -> Self
    where
        F: Fn(Vec<Value>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Value, E>> + Send + 'static,
        E: Into<Boxed> + 'static,
    {
        let step = self.steps.get_mut(name);
        step.unwrap_or_else(|| panic!("an undo for {name:?}, which is no step"))
            .undo = Some(body(f));
        self
    }

    /// Adds the global function `name`, which runs again at every replay: it gives the same value
    /// for the same arguments, and has no effect.
    #[must_use]
    pub fn function<F>(mut self, name: &str, f: F) -> Self
    where
        F: Fn(Vec<Value>) -> std::result::Result<Value, guestbox::Failure> + Send + Sync + 'static,
    {
        self.functions.insert(name.to_owned(), Arc::new(f));
        self
    }

    /// Adds a module that a script may import as `name`, from its source.
    #[must_use]
    pub fn module(mut self, name: &str, source: &str) -> Self {
        self.modules.insert(name.to_owned(), source.into());
        self
    }

    /// The type of the step or the function `name` in `definitions`, in the language of the scripts:
    /// `(n: number) => number`, `(n: int) -> int` or `(n: number) -> number`. A step's is that of its
    /// value, which `definitions` makes a promise where the language has them.
    #[must_use]
    pub fn signature(mut self, name: &str, signature: &str) -> Self {
        let signature = signature.trim().to_owned();
        self.signatures.insert(name.to_owned(), signature);
        self
    }

    /// Adds definitions of the embedder's own to `definitions`, such as the types its signatures name.
    #[must_use]
    pub fn types(mut self, definitions: &str) -> Self {
        self.types.push_str(definitions.trim());
        self.types.push('\n');
        self
    }

    /// The types of all a script in `language` finds, for its editor: Substantial's verbs, and the
    /// steps and the functions of this kit.
    ///
    /// # Panics
    ///
    /// For a signature that is not written as `signature` says, or of no step or function.
    pub fn definitions(&self, language: Language) -> String {
        types::definitions(self, language)
    }

    /// The workflow `name` whose code is the script `source`, which its errors name as `file`.
    ///
    /// # Panics
    ///
    /// As `Workflow::new`, for a name outside the rules.
    pub fn workflow(&self, name: &str, file: &str, source: &str) -> Workflow<Value> {
        let script = Script {
            kit: Arc::new(self.clone()),
            file: file.into(),
            source: source.into(),
        };
        Workflow::new(name, move |c: Context, input: Value| {
            let script = script.clone();
            async move { script.run(c, input).await }
        })
    }
}

/// A script and its kit.
#[derive(Clone)]
struct Script {
    kit: Arc<Kit>,
    file: Arc<str>,
    source: Arc<str>,
}

impl Script {
    async fn run(&self, c: Context, input: Value) -> Result<Value> {
        drive::Drive::start(self, c, &input)?.await
    }
}
