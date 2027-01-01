//! The script runners: workflows written in Luau, JavaScript or Python, run from their source and
//! replayed against the core as the host's own code. No step compiles them, and nothing is read from
//! a file. Each runs in a sandbox of WebAssembly, [Guestbox](https://crates.io/crates/guestbox).
//!
//! An embedder says in a [`Kit`] what its scripts find beside Substantial's verbs: steps, plain
//! functions and modules. The kit of each language is in its own module: `substantial::luau`,
//! `substantial::javascript`, `substantial::python`.

mod call;
mod contract;
mod drive;
mod failures;
mod language;
mod verbs;

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
#[cfg(feature = "luau-types")]
pub use guestbox::Mistake;
use guestbox::{Guest, World};
use serde_json::Value;

use self::call::{Body, Call};
pub use self::call::{Function, StepFunction};
pub use self::language::Language;
use self::language::Tongue;
pub(crate) use self::language::sealed::Spoken;
use crate::error::{Error, Result};
use crate::names::check_step_name;
use crate::workflow::{Context, Retry, Workflow};

pub use crate::code_time::Limits;

/// The kits of the languages, each under the name of its module.
macro_rules! languages {
    ($($feature:literal $name:ident $tongue:ident),* $(,)?) => {$(
        #[cfg(feature = $feature)]
        #[derive(Clone, Copy, Debug)]
        pub enum $name {}

        #[cfg(feature = $feature)]
        impl Spoken for $name {
            const TONGUE: Tongue = Tongue::$tongue;
        }
    )*};
}

languages! {
    "javascript-runner" JavaScript JavaScript,
    "luau-runner" Luau Luau,
    "python-runner" Python Python,
}

/// The settings of a step of a [`Kit`]: where `None`, those of its workflow or of the worker.
#[derive(Clone, Copy, Debug, Default)]
pub struct StepOptions {
    /// One attempt without it.
    pub retry: Option<Retry>,
    /// Per attempt.
    pub timeout: Option<Duration>,
    /// The longest an attempt may go without `s::heartbeat()`.
    pub heartbeat_timeout: Option<Duration>,
}

#[derive(Clone)]
struct KitStep {
    contract: Arc<contract::Contract>,
    body: Body,
    /// Its undo, and how many arguments it takes.
    undo: Option<(usize, Body)>,
    options: StepOptions,
}

/// What the scripts of an embedder find beside Substantial's verbs, and the bounds they run
/// within. Making a script of it is a `ConfigError` for a name given twice, one a script cannot
/// call, or one it already has.
pub struct Kit<L> {
    limits: Limits,
    steps: BTreeMap<String, KitStep>,
    functions: BTreeMap<String, Call>,
    /// The source of each module.
    modules: BTreeMap<String, Arc<str>>,
    signatures: BTreeMap<String, String>,
    types: String,
    /// The first thing wrong with what it was given.
    wrong: Option<String>,
    language: PhantomData<L>,
}

impl<L> Clone for Kit<L> {
    fn clone(&self) -> Self {
        Self {
            limits: self.limits,
            steps: self.steps.clone(),
            functions: self.functions.clone(),
            modules: self.modules.clone(),
            signatures: self.signatures.clone(),
            types: self.types.clone(),
            wrong: self.wrong.clone(),
            language: PhantomData,
        }
    }
}

impl<L: Language> Kit<L> {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            steps: BTreeMap::new(),
            functions: BTreeMap::new(),
            modules: BTreeMap::new(),
            signatures: BTreeMap::new(),
            types: String::new(),
            wrong: None,
            language: PhantomData,
        }
    }

    fn check(&mut self, right: bool, wrong: impl FnOnce() -> String) {
        if !right {
            self.wrong.get_or_insert_with(wrong);
        }
    }

    /// Adds the step `name`, which a script calls as a method of its context: `f` runs once, its
    /// value recorded, so it may have any effect. Its arguments are JSON, a missing one read as
    /// `null`. Scalar arguments and results give the step its type in the editor.
    pub fn step<M, F: StepFunction<M>>(self, name: &str, f: F) -> Self {
        self.step_with(name, StepOptions::default(), f)
    }

    /// As `step`, with a retry, a timeout or a heartbeat timeout of its own.
    pub fn step_with<M, F: StepFunction<M>>(
        mut self,
        name: &str,
        options: StepOptions,
        f: F,
    ) -> Self {
        let callable = L::TONGUE.is_method(name) && check_step_name(name).is_ok();
        self.check(callable, || {
            let call = L::TONGUE.call(name);
            format!("a script cannot call a step as {call}()")
        });
        let step = KitStep {
            // § one jykpjtmsh@scq9v
            contract: Arc::new(F::contract()),
            body: f.body(),
            undo: None,
            options,
        };
        let new = self.steps.insert(name.to_owned(), step).is_none();
        self.check(new, || format!("the step {name:?} is given twice"));
        self
    }

    /// How a saga or a rollback of a script undoes the step `name`, added before: `f` gets the
    /// step's value, then as many of its arguments as it takes, and runs as the step `<name>.undo`
    /// with the options of the step.
    pub fn undo<M, F: StepFunction<M>>(mut self, name: &str, f: F) -> Self {
        let step = self.steps.get_mut(name);
        let known = step.map(|step| step.undo.replace((F::TAKES, f.body())));
        self.check(known.is_some(), || {
            format!("an undo for {name:?}, which is no step")
        });
        self.check(known.flatten().is_none(), || {
            format!("the undo of {name:?} is given twice")
        });
        self
    }

    /// Adds the global function `name`, which runs again at every replay: it gives the same value
    /// for the same arguments, and has no effect. Its arguments are as a step's.
    pub fn function<M, F: Function<M>>(mut self, name: &str, f: F) -> Self {
        self.check(L::TONGUE.is_function(name), || {
            format!("a script cannot call a function as {name}()")
        });
        let new = self.functions.insert(name.to_owned(), f.call()).is_none();
        self.check(new, || format!("the function {name:?} is given twice"));
        self
    }

    /// Adds the module that a script imports as `name`, from its source.
    pub fn module(mut self, name: &str, source: &str) -> Self {
        self.check(is_file(name), || format!("the module name {name:?} {FILE}"));
        let new = self.modules.insert(name.to_owned(), source.into());
        self.check(new.is_none(), || {
            format!("the module {name:?} is given twice")
        });
        self
    }

    /// The type of a step or a function in `definitions`, in the language of the scripts:
    /// `(command: string) -> string` in Luau, `(command: string) => string` in TypeScript,
    /// `(command: str) -> str` in Python. A step's is that of its value, which `definitions` makes a
    /// promise or a future where the language has them. Give a step's parameters explicitly so
    /// its method can take the context. A global Luau function may also name a function type.
    /// The kit checks simple scalar declarations against the step and its JSON values. The
    /// embedder checks custom types and business constraints before returning from the step.
    pub fn signature(mut self, name: &str, signature: &str) -> Self {
        let signature = signature.trim();
        self.check(L::TONGUE.reads(signature, false), || {
            format!("the signature of {name:?} is no function's: {signature:?}")
        });
        self.signatures
            .insert(name.to_owned(), signature.to_owned());
        self
    }

    /// Adds definitions of the embedder's own to `definitions`, such as the types its signatures
    /// name.
    pub fn types(mut self, definitions: &str) -> Self {
        self.types.push_str(definitions.trim());
        self.types.push('\n');
        self
    }

    /// The definitions of all a script finds, for the editor and the type checker of its language:
    /// Substantial's verbs and functions, and this kit's. They are a `.d.luau`, a `.d.ts` or a
    /// `__builtins__.pyi`: `write_types` puts them where an editor reads them.
    pub fn definitions(&self) -> String {
        // § d927pmp6q@kpqg0
        let signature = |name: &'_ String| self.signatures.get(name).map(String::as_str);
        // § jykpjtmsh@83qxv
        let steps: Vec<_> = self
            .steps
            .iter()
            .map(|(name, step)| {
                // Even the infallible preview must not advertise a conflicting declaration.
                let explicit = signature(name)
                    .filter(|s| (*step.contract).clone().declare(L::TONGUE, name, s).is_ok());
                let ty = explicit
                    .map(str::to_owned)
                    .or_else(|| step.contract.signature(L::TONGUE));
                (name.as_str(), ty)
            })
            .collect();
        // § end jykpjtmsh
        L::TONGUE.types(
            &self.types,
            steps.iter().map(|(name, s)| (*name, s.as_deref())),
            (self.functions.keys())
                .map(|name| (name.as_str(), signature(name).unwrap_or_default())),
        )
    }

    /// Writes `definitions` in `folder`, that of the scripts, under the name their editor reads:
    /// `substantial-script.d.luau`, `substantial-script.d.ts` or `__builtins__.pyi`. The first time, it
    /// also writes the settings by which the editor checks them strictly, `.luaurc` or `jsconfig.json`,
    /// where the folder has none. Gives the file of the definitions. `ConfigError` where that file is
    /// there and another wrote it.
    pub fn write_types(&self, folder: impl AsRef<Path>) -> Result<PathBuf> {
        // § d927pmp6q@zfa83
        self.check_signatures()?;
        L::TONGUE.write(folder.as_ref(), &self.definitions())
    }

    /// The script `source`, which gives its workflow, a function of the context and the input.
    /// `name` is what its errors call it, such as `flow.luau`. `ConfigError`, naming the line,
    /// for a source that does not compile, fails as it loads or gives no function.
    pub fn script(&self, name: &str, source: &str) -> Result<Script<L>> {
        // § cx659q59m@rdazg
        let steps = self.takes(name)?;
        let loaded = Loaded {
            tongue: L::TONGUE,
            limits: self.limits,
            steps,
            functions: self.functions.clone(),
            modules: self.modules.clone(),
            name: name.to_owned(),
            source: source.to_owned(),
        };
        loaded.check()?;
        Ok(Script(Arc::new(loaded), PhantomData))
        // § end cx659q59m
    }

    /// Refuses a kit that something is wrong with, and a script it cannot call `name`.
    fn takes(&self, name: &str) -> Result<BTreeMap<String, KitStep>> {
        let mut kit = self.clone();
        let positive = self.limits.memory > 0 && !self.limits.code_time.is_zero();
        kit.check(positive, || {
            format!("a script's bounds are positive: {:?}", self.limits)
        });
        kit.check(is_file(name), || format!("the script name {name:?} {FILE}"));
        kit.check(!self.modules.contains_key(name), || {
            format!("the script {name:?} has the name of a module")
        });
        if let Some(wrong) = kit.wrong {
            return Err(Error::ConfigError(wrong));
        }
        // § one d927pmp6q@f75gr
        self.check_signatures()
    }

    // A signature may be given before its step or function.
    fn check_signatures(&self) -> Result<BTreeMap<String, KitStep>> {
        // § d927pmp6q@ttzkp
        let mut steps = self.steps.clone();
        for (name, signature) in &self.signatures {
            let step = self.steps.contains_key(name);
            if !step && !self.functions.contains_key(name) {
                return Err(Error::ConfigError(format!(
                    "a signature for {name:?}, which is no step or function"
                )));
            }
            if !L::TONGUE.reads(signature, step) {
                return Err(Error::ConfigError(format!(
                    "the signature of {name:?} needs parameters and a return type: {signature:?}"
                )));
            }
            // § jykpjtmsh@5pn9z
            if let Some(step) = steps.get_mut(name) {
                Arc::make_mut(&mut step.contract).declare(L::TONGUE, name, signature)?;
            }
        }
        Ok(steps)
    }
}

#[cfg(feature = "luau-types")]
impl Kit<Luau> {
    /// The mistakes in the types of the script `source` and of the modules it imports, by
    /// `definitions`: a step called by a wrong name or with a wrong argument, say. `name` is what its
    /// mistakes call it, such as `flow.luau`. Nothing of the script runs. `ConfigError` for definitions
    /// that do not load, and for a check that passes the bounds of the kit.
    pub fn check_types(&self, name: &str, source: &str) -> Result<Vec<Mistake>> {
        // § d927pmp6q@ynxnj
        self.takes(name)?;
        let definitions = self.definitions();
        let script = guestbox::Typed {
            name,
            source,
            modules: modules(&self.modules),
            definitions: &definitions,
            // § one d927pmp6q.b@pfb2p
            entry: Some("(c: Context, input: any) -> ...any"),
        };
        // § one d927pmp6q.a@4bhs2
        let mistakes = language::checker()?.check(&script, limits(self.limits));
        mistakes.map_err(|e| Error::ConfigError(e.to_string()))
        // § end d927pmp6q
    }
}

fn modules(modules: &BTreeMap<String, Arc<str>>) -> BTreeMap<&str, &str> {
    (modules.iter())
        .map(|(name, source)| (name.as_str(), &**source))
        .collect()
}

// § one ewmweve2j@xq6jf
fn limits(limits: Limits) -> guestbox::Limits {
    guestbox::Limits {
        memory: limits.memory,
        compute: limits.code_time,
        // A script says no more than it may hold.
        // § one ewmweve2j.b@34c09
        text: limits.memory,
    }
}

/// Luau writes `@name` for a module that is no path.
const FILE: &str = "must match @?[A-Za-z0-9._/-]{1,200}";

fn is_file(name: &str) -> bool {
    let name = name.strip_prefix('@').unwrap_or(name);
    let allowed = |c: u8| c.is_ascii_alphanumeric() || b"._/-".contains(&c);
    (1..=200).contains(&name.len()) && name.bytes().all(allowed)
}

/// A script checked, with the kit it was made from. Cheap to clone.
pub struct Script<L>(Arc<Loaded>, PhantomData<L>);

impl<L> Clone for Script<L> {
    fn clone(&self) -> Self {
        Self(self.0.clone(), PhantomData)
    }
}

struct Loaded {
    tongue: Tongue,
    limits: Limits,
    steps: BTreeMap<String, KitStep>,
    functions: BTreeMap<String, Call>,
    modules: BTreeMap<String, Arc<str>>,
    name: String,
    source: String,
}

impl Loaded {
    /// Runs `f` with the engine and the script as it takes it, given `input`.
    fn with<T>(
        &self,
        input: &Value,
        f: impl FnOnce(&Guest, &guestbox::Script<'_>) -> std::result::Result<T, guestbox::Error>,
    ) -> Result<T> {
        let calls = verbs::calls(self);
        let calls: Vec<&str> = calls.iter().map(String::as_str).collect();
        let given = guestbox::Script {
            name: &self.name,
            source: &self.source,
            input,
            calls: &calls,
            // § one nq6x404d6.a@8kfnx
            modules: modules(&self.modules),
        };
        f(self.tongue.engine()?, &given).map_err(|e| Error::ConfigError(e.to_string()))
    }

    /// Loads the script once, so that one that cannot is refused before a run starts.
    fn check(&self) -> Result<()> {
        // § cx659q59m@j2c2t
        let world = verbs::functions::without_a_run(self);
        let end = self.with(&Value::Null, |guest, script| {
            guest.check(script, limits(self.limits), world)
        })?;
        match failures::Raised::default().ended(self, end, |_, _| {}) {
            Ok(_) => Ok(()),
            Err(Error::Code(f)) => {
                // The error of a module says its own place.
                let own = f.message.strip_prefix(&format!("{}: ", self.name));
                let module = |said: &&str| {
                    let at = said.split_once(':').map(|(name, _)| name);
                    at.is_some_and(|name| self.modules.contains_key(name))
                };
                let said = own.filter(module).unwrap_or(&f.message);
                Err(Error::ConfigError(said.to_owned()))
            }
            Err(e) => Err(e),
        }
    }

    // § one jf7z8nn5j@bsfhb
    /// Starts the script for a replay.
    fn start(&self, input: &Value, world: World) -> Result<(guestbox::Running, guestbox::Turn)> {
        self.with(input, |guest, script| {
            guest.start(script, limits(self.limits), world)
        })
    }
}

impl<L: Language> Script<L> {
    /// The script's workflow, served under `name`: give it to a worker as any workflow, and set
    /// its version, step timeout, retention or budget on it.
    ///
    /// # Panics
    ///
    /// As `Workflow::new`, for a name outside the rules.
    pub fn workflow(&self, name: &str) -> Workflow<Value> {
        let script = self.clone();
        Workflow::new(name, move |c: Context, input: Value| script.run(c, input))
    }

    /// One replay of the script within the run of `c`, given `input`: what the workflow of
    /// [`Script::workflow`] runs. A workflow of the embedder's own calls it to run a script that
    /// its input holds: every replay of the run finds the same one.
    pub fn run(&self, c: Context, input: Value) -> BoxFuture<'static, Result<Value>> {
        // § one g45dkhq03@08ba3
        let script = self.0.clone();
        Box::pin(async move { drive::Drive::start(script, c, &input)?.await })
    }
}
