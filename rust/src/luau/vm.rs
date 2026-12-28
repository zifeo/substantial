//! The instance of a replay, which runs a script's code: made anew for each, and dropped with it.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::Poll;
use std::time::Duration;

use futures::future::BoxFuture;
use mlua::chunk::{ChunkMode, Compiler};
use mlua::{
    Function, IntoLuaMulti, Lua, MultiValue, Table, Thread, UserData, UserDataFields,
    UserDataMethods, Value as Lua_, VmState,
};
use serde_json::Value;

use super::value::{NULL, kind, to_json, to_lua};
use super::{GLOBALS, Limits, Loaded, Script, order, verbs};
use crate::code_time::{CodeTime, Timed};
use crate::error::{Error, Failure, Result};
use crate::workflow::{Context, failure_of};

/// The functions the prelude replaces: the compiler turns some into instructions that never read
/// their globals, unless told that these change.
const REPLACED: [&str; 7] = [
    "assert",
    "error",
    "next",
    "pairs",
    "print",
    "setmetatable",
    "tostring",
];

/// Of these two, it reads the globals only in a source that writes them.
const WRITES: &str = "if nil then pcall, xpcall = pcall, xpcall end ";

/// The interrupts of Luau, one per call or turn of a loop, between two readings of the clock: few,
/// as each turn may call a function of Luau that goes through megabytes.
const INTERRUPTS: u32 = 64;

/// The bytecode of `source`, its walks given to the prelude.
pub(super) fn compile(name: &str, source: &str) -> Result<Vec<u8>> {
    let refused = |e: mlua::Error| {
        let text = describe(&e);
        let text = text.trim_start_matches("syntax error: ");
        let at = text.find(|c: char| c.is_ascii_digit()).unwrap_or(0);
        Error::ConfigError(format!("{name}:{}", &text[at..]))
    };
    let compiler = Compiler::new().set_mutable_globals(REPLACED);
    compiler.compile(source).map_err(refused)?;
    if let Some((line, why)) = order::refused(source) {
        return Err(Error::ConfigError(format!("{name}:{line}: {why}")));
    }
    let walked = order::walked(source)
        .ok_or_else(|| Error::ConfigError(format!("{name}: its loops are not read")))?;
    compiler
        .compile(format!("{WRITES}{walked}"))
        .map_err(refused)
}

/// The code ran past its time.
#[derive(Debug, thiserror::Error)]
#[error("the code computed for more than {0:?} between two verbs")]
struct Spent(Duration);

/// A function given to `wait_until` called a verb.
#[derive(Debug, thiserror::Error)]
#[error(
    "the function given to wait_until calls {0}, where it may only read what the script holds, and \
     ask whether a child is done"
)]
struct Asks(String);

/// The verbs that a handler may call: they wait for nothing.
const AT_ONCE: [&str; 4] = ["chain", "log", "patched", "publish"];

#[derive(Debug, thiserror::Error)]
#[error(
    "a handler calls c:{0}(), which waits: it may read and change what the script holds, publish \
     and log"
)]
struct Handles(String);

/// Whether `e` is an error that no script catches: of a bound, or of a wait inside a `wait_until`.
fn uncaught(e: &mlua::Error) -> bool {
    // § one ewmweve2j.a@h7e0v
    match e {
        mlua::Error::CallbackError { cause, .. } => uncaught(cause),
        mlua::Error::MemoryError(_) => true,
        other => {
            other.downcast_ref::<Spent>().is_some()
                || other.downcast_ref::<Asks>().is_some()
                || other.downcast_ref::<Handles>().is_some()
        }
    }
}

/// What the functions an instance gives its script share.
#[derive(Clone)]
pub(super) struct Host {
    pub(super) ctx: Context,
    pub(super) objects: Objects,
    pub(super) time: Arc<CodeTime>,
    /// Whose function runs aside from the script's own code, if one does.
    aside: Arc<Mutex<Option<Aside>>>,
    script: Arc<str>,
    traceback: Function,
    /// The last error of Substantial that left a branch of `c:all`, whose line is noted already.
    left: Arc<Mutex<Option<String>>>,
    /// `Context::heard`, as last seen.
    heard: Arc<AtomicU64>,
    /// The context of each thread that runs in a saga, by the thread's address.
    sagas: Arc<Mutex<HashMap<usize, Context>>>,
    /// The verb each thread waits in, by the thread's address.
    waiting: Arc<Mutex<HashMap<usize, Weak<dyn Stop>>>>,
}

/// A verb that waits, which its branch stops. The instance drops one that nothing awaits anymore only
/// once it collects its garbage: until then a `receive` that lost a race would still be pending.
trait Stop: Send + Sync {
    fn stop(&self);
}

struct Verb<T>(Mutex<Option<BoxFuture<'static, T>>>);

impl<T> Stop for Verb<T> {
    fn stop(&self) {
        let verb = self.0.lock().expect("never poisoned").take();
        // Unlocked: it may hold branches of its own, which stop here too.
        drop(verb);
    }
}

/// What asks a function of the script to run between two of its verbs.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Aside {
    WaitUntil,
    Handle,
}

/// A thread of the script beside its own, until dropped, which stops the verb it waits in: another
/// may take its address then.
pub(super) struct Branch {
    host: Host,
    thread: usize,
}

impl Drop for Branch {
    fn drop(&mut self) {
        (self.host.sagas.lock().expect("never poisoned")).remove(&self.thread);
        let waiting = (self.host.waiting.lock().expect("never poisoned")).remove(&self.thread);
        if let Some(verb) = waiting.and_then(|verb| verb.upgrade()) {
            verb.stop();
        }
    }
}

impl Host {
    /// Whether the run consumed something since this was last asked.
    pub(super) fn heard(&self) -> bool {
        let heard = self.ctx.heard();
        self.heard.swap(heard, Ordering::Relaxed) != heard
    }

    /// The context of the code that runs, the one of its saga if it is in one.
    pub(super) fn context(&self, lua: &Lua) -> Context {
        let thread = lua.current_thread().to_pointer() as usize;
        let sagas = self.sagas.lock().expect("never poisoned");
        sagas.get(&thread).unwrap_or(&self.ctx).clone()
    }

    /// This host for the code that runs, whose steps join its saga.
    pub(super) fn within(&self, lua: &Lua) -> Self {
        Self {
            ctx: self.context(lua),
            ..self.clone()
        }
    }

    /// Has the steps of `thread` called through `ctx`.
    pub(super) fn scope(&self, thread: &Thread, ctx: Context) -> Branch {
        let thread = thread.to_pointer() as usize;
        (self.sagas.lock().expect("never poisoned")).insert(thread, ctx);
        Branch {
            host: self.clone(),
            thread,
        }
    }

    /// `verb`, which the thread that runs waits in, until its branch stops it.
    pub(super) fn waits<T: 'static>(
        &self,
        lua: &Lua,
        verb: impl Future<Output = T> + Send + 'static,
    ) -> BoxFuture<'static, T> {
        let verb = Arc::new(Verb(Mutex::new(Some(Box::pin(verb) as BoxFuture<_>))));
        let thread = lua.current_thread().to_pointer() as usize;
        let stopped: Weak<Verb<T>> = Arc::downgrade(&verb);
        (self.waiting.lock().expect("never poisoned")).insert(thread, stopped);
        Box::pin(std::future::poll_fn(move |cx| {
            let mut verb = verb.0.lock().expect("never poisoned");
            verb.as_mut().map_or(Poll::Pending, |v| v.as_mut().poll(cx))
        }))
    }

    /// `e`, which stopped `branch`, as one of the host, a bug of the script naming its line.
    pub(super) fn stopped(&self, branch: &Thread, e: &mlua::Error) -> Error {
        let trace: String = self.traceback.call(branch.clone()).unwrap_or_default();
        let place = place(&self.script, &trace).or_else(|| place(&self.script, &trace_of(e)));
        if let Some(error) = e.downcast_ref::<Error>() {
            let mut failure = failure_of(error);
            if let Some(place) = place.filter(|_| !matches!(error, Error::Code(_))) {
                failure.message = format!("{place}: {}", failure.message);
            }
            return Error::Code(failure);
        }
        broken(&self.script, e, place)
    }

    /// Notes the line where a branch of `c:all` stopped with `e`, which the call then raises.
    pub(super) fn left(&self, branch: &Thread, e: &mlua::Error) {
        let Some(error) = e.downcast_ref::<Error>() else {
            return;
        };
        let trace: String = self.traceback.call(branch.clone()).unwrap_or_default();
        if let Some(place) = place(&self.script, &trace) {
            self.ctx.raised_at(error, place);
            *self.left.lock().expect("never poisoned") = Some(error.to_string());
        }
    }

    /// Notes where the script calls `verb`, refused in a function given to `wait_until`, and in a
    /// handler if it waits.
    pub(super) fn check(&self, lua: &Lua, verb: &str) -> mlua::Result<()> {
        // § one zzag4p3v4@kya40
        let aside = *self.aside.lock().expect("never poisoned");
        match aside.filter(|a| *a == Aside::WaitUntil || !AT_ONCE.contains(&verb)) {
            Some(Aside::WaitUntil) => Err(mlua::Error::external(Asks(verb.to_owned()))),
            Some(Aside::Handle) => Err(mlua::Error::external(Handles(verb.to_owned()))),
            None => {
                let own = (1..).map_while(|level| {
                    lua.inspect_stack(level, |frame| {
                        let own = frame.source().short_src.as_deref() == Some(&*self.script);
                        frame.current_line().filter(|_| own)
                    })
                });
                if let Some(line) = own.flatten().next() {
                    self.ctx.called_at(format!("{}:{line}", self.script));
                }
                Ok(())
            }
        }
    }

    /// What `holds` answers to a `wait_until`, true for one that fails: its call raises the error.
    /// `failed` takes it.
    pub(super) fn ask(&self, holds: &Function, failed: &Mutex<Option<Failure>>) -> bool {
        // § zzag4p3v4@1ytsj
        match self.run_aside(Aside::WaitUntil, holds, ()) {
            Ok(answer) => !matches!(answer, Lua_::Nil | Lua_::Boolean(false)),
            Err(failure) => {
                *failed.lock().expect("never poisoned") = Some(failure);
                true
            }
        }
        // § end zzag4p3v4
    }

    /// Hands `value` to the script's function `handler`; its error blocks the run.
    pub(super) fn hand(
        &self,
        handler: &Function,
        value: &serde_json::Value,
    ) -> Result<(), Failure> {
        let lua = handler.weak_lua().upgrade();
        let value = to_lua(&lua, &self.objects, value)
            .map_err(|e| failure_of(&broken(&self.script, &e, None)))?;
        // § one zzag4p3v4.a@ckmp2
        self.run_aside(Aside::Handle, handler, value).map(drop)
    }

    /// What `function` returns, run on a thread of its own between two verbs of the script.
    fn run_aside(
        &self,
        aside: Aside,
        function: &Function,
        args: impl IntoLuaMulti,
    ) -> Result<Lua_, Failure> {
        let lua = function.weak_lua().upgrade();
        match self.heard() {
            true => self.time.recorded(),
            false => self.time.enter(),
        }
        *self.aside.lock().expect("never poisoned") = Some(aside);
        let thread = lua.create_thread(function.clone());
        let answer = (thread.as_ref().map_err(Clone::clone)).and_then(|t| t.resume::<Lua_>(args));
        *self.aside.lock().expect("never poisoned") = None;
        self.time.leave();
        match answer {
            Ok(answer) => Ok(answer),
            Err(e) => {
                let trace = thread.and_then(|t| self.traceback.call::<String>(t));
                let place = place(&self.script, &trace.unwrap_or_default())
                    .or_else(|| place(&self.script, &trace_of(&e)));
                let mut failure = failure_of(&self.raised(&e, None));
                let said = &failure.message;
                let said = said
                    .strip_prefix(&format!("{}: ", self.script))
                    .unwrap_or(said);
                if let Some(place) = place
                    && !said.starts_with(&format!("{}:", self.script))
                {
                    failure.message = format!("{place}: {said}");
                }
                Err(failure)
            }
        }
    }

    /// The error of the host that `e`, which left the script at `place`, stands for.
    fn raised(&self, e: &mlua::Error, place: Option<String>) -> Error {
        // § vx0hcm53y@51jqv
        if let Some(error) = e.downcast_ref::<Error>() {
            // That of a function given to `wait_until` names its own line.
            // So did one that left a branch.
            let left = self.left.lock().expect("never poisoned").take();
            let noted = matches!(error, Error::Code(_)) || left == Some(error.to_string());
            let place = place.filter(|_| !noted);
            if let Some(place) = place {
                self.ctx.raised_at(error, place);
            }
            return error.again();
        }
        // § end vx0hcm53y
        broken(&self.script, e, place)
    }
}

/// The error of the script's own code, its text starting with the script's line.
fn broken(script: &str, e: &mlua::Error, place: Option<String>) -> Error {
    // § vx0hcm53y.a@27xty
    let text = describe(e);
    let place = place.unwrap_or_else(|| script.to_owned());
    let own = text
        .strip_prefix(script)
        .is_some_and(|rest| rest.starts_with(':'));
    Error::Code(Failure {
        kind: "LuauError".into(),
        message: if own {
            text
        } else {
            format!("{place}: {text}")
        },
        retryable: false,
        details: None,
    })
    // § end vx0hcm53y.a
}

/// The text of an error, without its stack.
fn describe(e: &mlua::Error) -> String {
    let text = match e {
        mlua::Error::CallbackError { cause, .. } => return describe(cause),
        mlua::Error::RuntimeError(text) | mlua::Error::SyntaxError { message: text, .. } => {
            text.clone()
        }
        mlua::Error::MemoryError(_) => "the script needs more memory than its bound".into(),
        other => other.to_string(),
    };
    let text = text.split("\nstack traceback:").next().unwrap_or_default();
    match text == "attempt to yield across metamethod/C-call boundary" {
        true => "a verb waits inside a function that Luau calls itself, such as the comparator of \
                 table.sort, the function given to string.gsub or a metamethod"
            .into(),
        false => own_text(text),
    }
}

/// `text` without what a script did not write: the lines of the prelude, and the addresses of
/// tables and functions, others at each replay.
fn own_text(text: &str) -> String {
    let mut own = String::with_capacity(text.len());
    let mut rest = text;
    while !rest.is_empty() {
        let word = !own.ends_with(|c: char| c.is_ascii_alphanumeric() || c == '_');
        if let Some(after) = rest.strip_prefix("[substantial]:") {
            let digits = after.bytes().take_while(u8::is_ascii_digit).count();
            if let Some(after) = after[digits..].strip_prefix(": ").filter(|_| digits > 0) {
                rest = after;
                continue;
            }
        }
        let kinds = ["table", "function", "userdata", "thread", "buffer"];
        let addressed = kinds.iter().find_map(|kind| {
            let after = rest.strip_prefix(kind)?.strip_prefix(": 0x")?;
            let digits = after.bytes().take_while(u8::is_ascii_hexdigit).count();
            (digits >= 8).then(|| (*kind, &after[digits..]))
        });
        if let Some((kind, after)) = addressed.filter(|_| word) {
            own.push_str(kind);
            rest = after;
            continue;
        }
        let next = rest.chars().next().map_or(0, char::len_utf8);
        own.push_str(&rest[..next]);
        rest = &rest[next..];
    }
    own
}

/// The stack an error carries.
fn trace_of(e: &mlua::Error) -> String {
    match e {
        mlua::Error::CallbackError { traceback, .. } => traceback.clone(),
        other => other.to_string(),
    }
}

/// The innermost line of the script in a stack, `<script>:<line>`.
fn place(script: &str, trace: &str) -> Option<String> {
    // § vx0hcm53y.c@wvac2
    trace.lines().find_map(|line| {
        let rest = line.trim_start().strip_prefix(script)?.strip_prefix(':')?;
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        (digits > 0).then(|| format!("{script}:{}", &rest[..digits]))
    })
}

/// An error of Substantial as a script reads it once `pcall` caught it.
struct Caught(Error);

impl Caught {
    fn failure(&self) -> Failure {
        failure_of(&self.0)
    }
}

/// The fields of a failure inside another, for a script.
fn inner(lua: &Lua, f: &Failure) -> mlua::Result<Table> {
    let table = lua.create_table()?;
    table.raw_set("kind", f.kind.as_str())?;
    table.raw_set("message", f.message.as_str())?;
    Ok(table)
}

impl UserData for Caught {
    fn add_fields<F: UserDataFields<Self>>(fields: &mut F) {
        fields.add_field_method_get("kind", |_, e| {
            Ok(match &e.0 {
                Error::StepFailed { .. } => "StepFailed".to_owned(),
                _ => e.failure().kind,
            })
        });
        fields.add_field_method_get("message", |_, e| Ok(e.failure().message));
        fields.add_field_method_get("cause", |lua, e| match &e.0 {
            Error::StepFailed { cause, .. } => inner(lua, cause).map(Some),
            Error::RunFailed { cause: Some(f), .. } => inner(lua, f).map(Some),
            _ => Ok(None),
        });
        fields.add_field_method_get("error", |lua, e| match &e.0 {
            Error::RunFailed { error, .. } => inner(lua, error).map(Some),
            Error::UndoFailed { error, .. } => inner(lua, error).map(Some),
            _ => Ok(None),
        });
        fields.add_field_method_get("step", |_, e| match &e.0 {
            Error::UndoFailed { step, .. } => Ok(Some(step.clone())),
            _ => Ok(None),
        });
        fields.add_field_method_get("status", |_, e| match &e.0 {
            Error::RunFailed { status, .. } | Error::RunEnded { status, .. } => {
                Ok(Some(status.to_string()))
            }
            _ => Ok(None),
        });
    }

    fn add_methods<M: UserDataMethods<Self>>(methods: &mut M) {
        methods.add_meta_method("__tostring", |_, e, ()| {
            let f = e.failure();
            Ok(format!("{}: {}", f.kind, f.message))
        });
    }
}

/// Whether a script may catch `e`: a failure of what it asked, never control flow or a failure
/// of its worker.
fn catchable(e: &Error) -> bool {
    // § one arrjxmqv3@5q1fk
    matches!(
        e,
        Error::StepFailed { .. }
            | Error::Failed(_)
            | Error::Fail(_)
            | Error::RunFailed { .. }
            | Error::RunNotFound { .. }
            | Error::RunEnded { .. }
            | Error::WaitTimeout { .. }
            | Error::BudgetExceeded { .. }
            | Error::RolledBack(_)
            | Error::UndoFailed { .. }
            | Error::InvalidArgument(_)
            | Error::ValueTooLarge { .. }
    )
}

/// What `pcall` gives for `value`, an error it caught; `Err` for one that a script cannot catch.
fn caught(script: &str, value: Lua_) -> mlua::Result<Result<Caught, Lua_>> {
    match value {
        Lua_::Error(e) => {
            if let Some(error) = e.downcast_ref::<Error>() {
                return match catchable(error) {
                    true => Ok(Ok(Caught(error.again()))),
                    false => Err(*e),
                };
            }
            if uncaught(&e) {
                return Err(*e);
            }
            let text = describe(&e);
            let text = match place(script, &trace_of(&e)) {
                Some(place) => format!("{place}: {text}"),
                None => text,
            };
            Err(mlua::Error::runtime(text))
        }
        // § one ewmweve2j.a@hm9g4
        Lua_::String(s) if s.as_bytes() == b"not enough memory" => {
            Err(mlua::Error::MemoryError(String::new()))
        }
        other => Ok(Err(other)),
    }
}

/// The metatable of JSON objects, and the most bytes of JSON a script's value may take.
#[derive(Clone)]
pub(super) struct Objects {
    pub(super) meta: Table,
    pub(super) most: usize,
}

/// An instance of a script, its code loaded.
struct Vm {
    lua: Lua,
    script: Arc<str>,
    objects: Objects,
    traceback: Function,
}

impl Vm {
    /// An instance of `script`; without `ctx`, to load its code alone.
    fn new(script: &Loaded, ctx: Option<Context>) -> mlua::Result<(Self, Option<(Host, Table)>)> {
        let lua = Lua::new();
        let Limits { memory, code_time } = script.limits;
        lua.set_memory_limit(memory)?;
        let time = Arc::new(CodeTime::default());
        time.enter();
        let (told, interrupts) = (time.clone(), AtomicU32::new(0));
        // § ewmweve2j@6mt2x
        lua.set_interrupt(move |_| {
            let seen = interrupts.fetch_add(1, Ordering::Relaxed);
            if seen.is_multiple_of(INTERRUPTS) && told.spent() > code_time {
                return Err(mlua::Error::external(Spent(code_time)));
            }
            Ok(VmState::Continue)
        });
        // § end ewmweve2j
        let objects = Objects {
            meta: lua.create_table()?,
            most: memory,
        };
        objects.meta.set_readonly(true);
        let globals = lua.globals();
        let traceback: Function = globals.get::<Table>("debug")?.get("traceback")?;
        let name: Arc<str> = script.name.as_str().into();
        let host = ctx.map(|ctx| Host {
            ctx,
            objects: objects.clone(),
            time,
            aside: Arc::default(),
            script: name.clone(),
            traceback: traceback.clone(),
            left: Arc::default(),
            heard: Arc::default(),
            sagas: Arc::default(),
            waiting: Arc::default(),
        });

        globals.set("null", Lua_::LightUserData(NULL))?;
        globals.set("require", require(&lua, script)?)?;
        let given = lua.create_table()?;
        given.set("globals", &globals)?;
        given.set("objects", &objects.meta)?;
        let allowed = GLOBALS.iter().map(|name| (*name, true));
        given.set("allowed", lua.create_table_from(allowed)?)?;
        errors(&lua, &given, &name)?;
        let metatable = |_: &Lua, value: Lua_| {
            Ok(match value {
                Lua_::Table(t) => t.metatable(),
                _ => None,
            })
        };
        given.set("metatable", lua.create_function(metatable)?)?;
        let spent = move |_: &Lua, ()| Err::<(), _>(mlua::Error::external(Spent(code_time)));
        given.set("spent", lua.create_function(spent)?)?;
        let log = host.as_ref().map(|h| h.ctx.log.clone());
        given.set(
            "log",
            lua.create_function(move |_, text: mlua::LuaString| {
                if let Some(log) = &log {
                    log.info(text.to_string_lossy());
                }
                Ok(())
            })?,
        )?;
        let (verbs, child) = (lua.create_table()?, lua.create_table()?);
        if let Some(host) = &host {
            verbs::add(&lua, host, script, &verbs, &child, &given)?;
        }
        given.set("verbs", verbs)?;
        given.set("child", child)?;
        let context: Table = lua
            .load(prelude()?)
            .set_name("=[substantial]")
            .set_mode(ChunkMode::Binary)
            .call(given)?;
        for (name, call) in &script.functions {
            let (call, name_) = (call.clone(), name.clone());
            let objects = objects.clone();
            let function = lua.create_function(move |lua, args: MultiValue| {
                let args = verbs::arguments(&objects, &args)?;
                let value =
                    call(args).map_err(|e| mlua::Error::runtime(format!("{name_}: {e}")))?;
                to_lua(lua, &objects, &value)
            })?;
            globals.set(name.as_str(), function)?;
        }
        lua.sandbox(true)?;
        let vm = Self {
            lua,
            script: name,
            objects,
            traceback,
        };
        Ok((vm, host.map(|host| (host, context))))
    }

    /// The place of the script where `thread` stopped.
    fn stopped(&self, thread: &Thread, e: &mlua::Error) -> Option<String> {
        // The stack of an instance out of memory takes some.
        let _ = self.lua.set_memory_limit(0);
        let trace: String = self.traceback.call(thread.clone()).unwrap_or_default();
        place(&self.script, &trace).or_else(|| place(&self.script, &trace_of(e)))
    }

    /// The workflow the script returns, once its code ran.
    fn load(&self, code: &[u8]) -> Result<Function, Error> {
        let internal = |e: mlua::Error| broken(&self.script, &e, None);
        let chunk = self
            .lua
            .load(code)
            .set_name(format!("={}", self.script))
            .set_mode(ChunkMode::Binary)
            .into_function()
            .map_err(internal)?;
        let thread = self.lua.create_thread(chunk).map_err(internal)?;
        match thread.resume::<Lua_>(()) {
            Ok(Lua_::Function(workflow)) => Ok(workflow),
            Ok(other) => Err(Error::Code(Failure {
                kind: "LuauError".into(),
                message: format!(
                    "{}:1: the script returns a {}, not its workflow, a function(c, input)",
                    self.script,
                    kind(&other)
                ),
                retryable: false,
                details: None,
            })),
            Err(e) => Err(broken(&self.script, &e, self.stopped(&thread, &e))),
        }
    }
}

/// The prelude's bytecode, compiled once per process.
fn prelude() -> mlua::Result<&'static [u8]> {
    static CODE: OnceLock<mlua::Result<Vec<u8>>> = OnceLock::new();
    let compiled = CODE.get_or_init(|| {
        let source = include_str!("prelude.lua");
        Compiler::new()
            .set_mutable_globals(REPLACED)
            .compile(source)
    });
    compiled.as_deref().map_err(Clone::clone)
}

/// `require`, which gives the modules of the kit alone, each run once.
fn require(lua: &Lua, script: &Loaded) -> mlua::Result<Function> {
    let modules = script.modules.clone();
    // `None` while the module runs.
    let loaded: Mutex<HashMap<String, Option<Lua_>>> = Mutex::default();
    lua.create_function(move |lua, name: String| {
        // § nq6x404d6.a@hband
        let Some(code) = modules.get(&name) else {
            let known: Vec<&str> = modules.keys().map(String::as_str).collect();
            return Err(mlua::Error::runtime(format!(
                "no module {name:?}, only {known:?}"
            )));
        };
        // § end nq6x404d6.a
        let held = || loaded.lock().expect("never locked across a call of Luau");
        match held().get(&name) {
            Some(Some(value)) => return Ok(value.clone()),
            Some(None) => {
                return Err(mlua::Error::runtime(format!(
                    "the module {name:?} requires itself"
                )));
            }
            None => {}
        }
        held().insert(name.clone(), None);
        let value = lua
            .load(code.as_slice())
            .set_name(format!("={name}"))
            .set_mode(ChunkMode::Binary)
            .call::<Lua_>(());
        match &value {
            Ok(value) => held().insert(name, Some(value.clone())),
            Err(_) => held().remove(&name),
        };
        value
    })
}

/// The functions of the prelude's `pcall`, `error` and `fail`.
fn errors(lua: &Lua, given: &Table, script: &Arc<str>) -> mlua::Result<()> {
    let name = script.clone();
    given.set(
        "caught",
        lua.create_function(move |lua, value: Lua_| match caught(&name, value) {
            Ok(Ok(error)) => lua.create_userdata(error).map(Lua_::UserData),
            Ok(Err(value)) => Ok(value),
            // The text of an error of the kit or of the runner, which stays catchable.
            Err(mlua::Error::RuntimeError(text)) => lua.create_string(text).map(Lua_::String),
            Err(e) => Err(e),
        })?,
    )?;
    let is_caught =
        |_: &Lua, value: Lua_| Ok(matches!(value, Lua_::UserData(u) if u.is::<Caught>()));
    given.set("is_caught", lua.create_function(is_caught)?)?;
    let raise = |_: &Lua, error: mlua::UserDataRef<Caught>| -> mlua::Result<()> {
        Err(mlua::Error::external(error.0.again()))
    };
    given.set("raise", lua.create_function(raise)?)?;
    let fail = |_: &Lua, (kind, message): (String, String)| -> mlua::Result<()> {
        Err(mlua::Error::external(Error::fail(kind, message)))
    };
    given.set("fail", lua.create_function(fail)?)
}

impl Script {
    /// Loads the script once, so that one that cannot is refused before a run starts.
    pub(super) fn check(&self) -> Result<()> {
        let refused = |e: Error| match e {
            Error::Code(f) => Error::ConfigError(f.message),
            other => other,
        };
        let (vm, _) =
            Vm::new(&self.0, None).map_err(|e| refused(broken(&self.0.name, &e, None)))?;
        vm.load(&self.0.code).map(drop).map_err(refused)
    }

    pub(super) async fn replay(&self, ctx: Context, input: Value) -> Result<Value> {
        // § one d0cbwysgx@x0tpx
        let made = Vm::new(&self.0, Some(ctx));
        let (vm, given) = made.map_err(|e| broken(&self.0.name, &e, None))?;
        let (host, context) = given.expect("a context gives a host");
        let workflow = vm.load(&self.0.code)?;
        let line = workflow.info().line_defined.unwrap_or(1);
        let internal = |e: mlua::Error| broken(&vm.script, &e, None);
        let input = to_lua(&vm.lua, &vm.objects, &input).map_err(internal)?;
        let thread = vm.lua.create_thread(workflow).map_err(internal)?;
        let running = thread.clone().into_async::<Lua_>((context, input));
        // What it took to load is not the code's between two verbs.
        host.time.recorded();
        let code = running.map_err(internal)?;
        let time = host.time.clone();
        match (Timed { code, time }).await {
            Ok(value) => to_json(&vm.objects, &value).map_err(|what| {
                Error::Code(Failure {
                    kind: "Json".into(),
                    message: format!("{}:{line}: the workflow returns {what}", vm.script),
                    retryable: false,
                    details: None,
                })
            }),
            Err(e) => Err(host.raised(&e, vm.stopped(&thread, &e))),
        }
    }
}
