//! The Luau runner: workflows written in Luau, run from their source and replayed against the
//! core as the host's own code. No step compiles them, and nothing is read from a file.
//!
//! An embedder says in a [`Kit`] what its scripts find beside Substantial's verbs: steps, plain
//! functions and modules. A script returns its workflow, a function of the context and the
//! input:
//!
//! ```luau
//! return function(c, input)
//!   local scout = c:start("order", { task = "scout" })
//!   c:wait_until(function() return scout:done() end, { timeout = minutes(5) })
//!   return c:sh("git rev-parse HEAD")
//! end
//! ```

mod call;
mod order;
mod value;
mod verbs;
mod vm;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use serde_json::Value;

use self::call::{Body, Call};
pub use self::call::{Function, StepFunction};
use crate::error::{Error, Result};
use crate::names::check_step_name;
use crate::workflow::{Context, Retry, Workflow};

/// The globals of a script, beside the functions of its kit.
const GLOBALS: [&str; 36] = [
    "_VERSION",
    "__walk",
    "assert",
    "bit32",
    "buffer",
    "days",
    "error",
    "fail",
    "getmetatable",
    "hours",
    "ipairs",
    "math",
    "minutes",
    "next",
    "null",
    "object",
    "os",
    "pairs",
    "pcall",
    "print",
    "rawequal",
    "rawget",
    "rawlen",
    "rawset",
    "require",
    "select",
    "setmetatable",
    "string",
    "table",
    "tonumber",
    "tostring",
    "type",
    "typeof",
    "utf8",
    "vector",
    "xpcall",
];

/// The bounds every replay of a script runs within.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// The memory its instance may hold, in bytes.
    pub memory: usize,
    /// How long its code may compute between two verbs, in processor time.
    pub code_time: Duration,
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
    body: Body,
    /// Its undo, and how many arguments it takes.
    undo: Option<(usize, Body)>,
    options: StepOptions,
}

/// What the scripts of an embedder find beside Substantial's verbs, and the bounds they run
/// within. Making a script of it is a `ConfigError` for a name given twice, one a script cannot
/// call, or one it already has.
#[derive(Clone)]
pub struct Kit {
    limits: Limits,
    steps: BTreeMap<String, KitStep>,
    functions: BTreeMap<String, Call>,
    /// The source of each module.
    modules: BTreeMap<String, Arc<str>>,
    signatures: BTreeMap<String, String>,
    types: String,
    /// The first thing wrong with what it was given.
    wrong: Option<String>,
}

impl Kit {
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            steps: BTreeMap::new(),
            functions: BTreeMap::new(),
            modules: BTreeMap::new(),
            signatures: BTreeMap::new(),
            types: String::new(),
            wrong: None,
        }
    }

    fn check(&mut self, right: bool, wrong: impl FnOnce() -> String) {
        if !right {
            self.wrong.get_or_insert_with(wrong);
        }
    }

    /// Adds the step `name`, which a script calls as `c:<name>(..)`: `f` runs once, its value
    /// recorded, so it may have any effect. Its arguments are JSON, a missing one read as `null`.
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
        let callable = is_name(name) && !verbs::NAMES.contains(&name);
        self.check(callable && check_step_name(name).is_ok(), || {
            format!("a script cannot call a step as c:{name}()")
        });
        let step = KitStep {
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
        self.check(is_name(name) && !GLOBALS.contains(&name), || {
            format!("a script cannot call a function as {name}()")
        });
        let new = self.functions.insert(name.to_owned(), f.call()).is_none();
        self.check(new, || format!("the function {name:?} is given twice"));
        self
    }

    /// Adds the module that `require("<name>")` gives, from its Luau source.
    pub fn module(mut self, name: &str, source: &str) -> Self {
        self.check(is_file(name), || format!("the module name {name:?} {FILE}"));
        let new = self.modules.insert(name.to_owned(), source.into());
        self.check(new.is_none(), || {
            format!("the module {name:?} is given twice")
        });
        self
    }

    /// The type of a step or a function in `definitions`, such as `(command: string) -> string`,
    /// `(...any) -> any` without it.
    pub fn signature(mut self, name: &str, signature: &str) -> Self {
        self.signatures
            .insert(name.to_owned(), signature.trim().to_owned());
        self
    }

    /// Adds definitions of the embedder's own to `definitions`, such as the types its signatures
    /// name.
    pub fn types(mut self, definitions: &str) -> Self {
        self.types.push_str(definitions.trim());
        self.types.push('\n');
        self
    }

    /// The definitions of all a script finds, for a type checker of Luau: Substantial's verbs and
    /// functions, and this kit's.
    pub fn definitions(&self) -> String {
        // § gymgpvmf8@apnqh
        let signature = |name: &String| {
            let given = self.signatures.get(name).map(String::as_str);
            given.unwrap_or("(...any) -> any")
        };
        let steps: String = (self.steps.keys())
            .map(|name| format!("  {name}: {},\n", method(signature(name))))
            .collect();
        let functions: String = (self.functions.keys())
            .map(|name| format!("declare {name}: {}\n", signature(name)))
            .collect();
        let own = include_str!("definitions.d.luau").replace("  -- steps\n", &steps);
        format!("{}{own}{functions}", self.types)
        // § end gymgpvmf8
    }

    /// The script `source`, which returns its workflow, a function of the context and the input.
    /// `name` is what its errors call it, such as `flow.luau`. `ConfigError`, naming the line,
    /// for a source that does not compile, fails as it loads or returns no function.
    pub fn script(&self, name: &str, source: &str) -> Result<Script> {
        // § cx659q59m@g1tgw
        let mut kit = self.clone();
        let positive = self.limits.memory > 0 && !self.limits.code_time.is_zero();
        kit.check(positive, || {
            format!("a script's bounds are positive: {:?}", self.limits)
        });
        kit.check(is_file(name), || format!("the script name {name:?} {FILE}"));
        kit.check(!self.modules.contains_key(name), || {
            format!("the script {name:?} has the name of a module")
        });
        for name in self.signatures.keys() {
            let known = self.steps.contains_key(name) || self.functions.contains_key(name);
            kit.check(known, || {
                format!("a signature for {name:?}, which is no step or function")
            });
        }
        if let Some(wrong) = kit.wrong {
            return Err(Error::ConfigError(wrong));
        }
        let modules = (self.modules.iter())
            .map(|(name, source)| Ok((name.clone(), vm::compile(name, source)?)))
            .collect::<Result<_>>()?;
        let script = Script(Arc::new(Loaded {
            limits: self.limits,
            steps: self.steps.clone(),
            functions: self.functions.clone(),
            modules,
            name: name.to_owned(),
            code: vm::compile(name, source)?,
        }));
        script.check()?;
        Ok(script)
        // § end cx659q59m
    }
}

/// `(a: A) -> B` as the type of a method of the context.
fn method(signature: &str) -> String {
    // `<T>(a: T) -> T`, of any type.
    if signature.starts_with('<')
        && let Some(at) = signature.find('(')
    {
        return format!("{}{}", &signature[..at], method(&signature[at..]));
    }
    match signature.strip_prefix('(').map(str::trim_start) {
        Some(rest) if rest.starts_with(')') => format!("(self: Context{rest}"),
        Some(rest) => format!("(self: Context, {rest}"),
        None => signature.to_owned(),
    }
}

/// Luau writes `@name` for a module that is no path.
const FILE: &str = "must match @?[A-Za-z0-9._/-]{1,200}";

fn is_file(name: &str) -> bool {
    let name = name.strip_prefix('@').unwrap_or(name);
    let allowed = |c: u8| c.is_ascii_alphanumeric() || b"._/-".contains(&c);
    (1..=200).contains(&name.len()) && name.bytes().all(allowed)
}

/// Whether Luau reads `name` as a name.
fn is_name(name: &str) -> bool {
    const KEYWORDS: [&str; 21] = [
        "and", "break", "do", "else", "elseif", "end", "false", "for", "function", "if", "in",
        "local", "nil", "not", "or", "repeat", "return", "then", "true", "until", "while",
    ];
    !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
        && !KEYWORDS.contains(&name)
}

/// A script compiled, with the kit it was made from. Cheap to clone.
#[derive(Clone)]
pub struct Script(Arc<Loaded>);

struct Loaded {
    limits: Limits,
    steps: BTreeMap<String, KitStep>,
    functions: BTreeMap<String, Call>,
    /// The bytecode of each module.
    modules: BTreeMap<String, Vec<u8>>,
    name: String,
    code: Vec<u8>,
}

impl Script {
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
        // § one g45dkhq03@xschv
        let script = self.clone();
        Box::pin(async move { script.replay(c, input).await })
    }
}
