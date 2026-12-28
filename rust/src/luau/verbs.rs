//! The verbs of a script's context: those of the host's, under the same names. A duration or a
//! time is a number of seconds.

use std::collections::{BTreeMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use chrono::DateTime;
use futures::future::BoxFuture;
use mlua::{FromLua, FromLuaMulti, Function, IntoLuaMulti, Lua, MultiValue, Table, Value as Lua_};
use serde_json::{Value, json};

use super::Loaded;
use super::value::{NULL, kind, to_json, to_lua, to_object};
use super::vm::{Host, Objects};
use crate::code_time::recorded;
use crate::error::{Error, Failure, Result};
use crate::shared::call_millis;
use crate::shared::cost::Budget;
use crate::worker::replay::ends;
use crate::workflow::schedule::Fires;
use crate::workflow::{Context, Handlers, failure, refusing};

/// The names of a context, which no step may take.
pub(super) const NAMES: [&str; 28] = [
    "all",
    "cancel",
    "chain",
    "child",
    "continue_as_new",
    "continue_as_new_to",
    "cost",
    "handle",
    "handle_all",
    "iterate",
    "log",
    "now",
    "patched",
    "poll",
    "publish",
    "race",
    "random",
    "receive",
    "result",
    "rollback",
    "saga",
    "schedule",
    "send",
    "sleep",
    "sleep_until",
    "start",
    "uuid",
    "wait_until",
];

/// The verbs that may answer with nothing recorded.
const READS: [&str; 3] = ["child", "result", "wait_until"];

/// The names a verb answered for: only its first answer of one is recorded.
type Answered = Mutex<HashSet<String>>;

/// Whether what `verb` answered is news to the run: those of `READS` may have recorded nothing.
fn news(
    host: &Host,
    verb: &str,
    chain: Option<String>,
    answered: &Answered,
    answer: &Result<Value>,
) -> bool {
    let heard = host.heard();
    let new = match (verb, answer) {
        // One that did not hold saw its timeout pass.
        ("wait_until", answer) => matches!(answer, Ok(Value::Bool(false))),
        // Recorded by itself: the chain has not answered yet.
        (_, Err(Error::WaitTimeout { .. })) => false,
        _ => chain.is_some_and(|c| answered.lock().expect("never poisoned").insert(c)),
    };
    !READS.contains(&verb) || new || heard
}

type Answer = BoxFuture<'static, Result<Value>>;

fn raise(e: Error) -> mlua::Error {
    mlua::Error::external(e)
}

fn invalid(what: String) -> mlua::Error {
    raise(Error::InvalidArgument(what))
}

/// The arguments of a kit's step or function, as JSON.
pub(super) fn arguments(objects: &Objects, args: &MultiValue) -> mlua::Result<Vec<Value>> {
    (args.iter().enumerate())
        .map(|(i, arg)| {
            to_json(objects, arg).map_err(|what| invalid(format!("argument {} is {what}", i + 1)))
        })
        .collect()
}

fn seconds(n: f64) -> mlua::Result<Duration> {
    // § xvqmavert.a@jnf2n
    Duration::try_from_secs_f64(n)
        .map_err(|_| invalid(format!("{n} is not a duration in seconds, zero or more")))
}

/// The options of a verb, a table of `known` names.
struct Options(Option<Table>);

impl Options {
    fn new(options: Option<Table>, known: &[&str]) -> mlua::Result<Self> {
        for pair in options.iter().flat_map(|t| t.pairs::<Lua_, Lua_>()) {
            let (key, _) = pair?;
            let key = key.to_string()?;
            if !known.contains(&key.as_str()) {
                return Err(invalid(format!("no option {key:?}, only {known:?}")));
            }
        }
        Ok(Self(options))
    }

    /// The option `name`, of one type: Luau would read `"false"` as true.
    fn get<T: FromLua>(&self, name: &str, what: &str) -> mlua::Result<Option<T>> {
        let Some(options) = &self.0 else {
            return Ok(None);
        };
        let value = options.raw_get::<Lua_>(name)?;
        match kind(&value) {
            "nil" => Ok(None),
            given if given == what => options.raw_get::<Option<T>>(name),
            given => Err(invalid(format!(
                "the option {name} is a {given}, not a {what}"
            ))),
        }
    }

    fn timeout(&self) -> mlua::Result<Option<Duration>> {
        self.get("timeout", "number")?.map(seconds).transpose()
    }
}

/// Where the verbs of one table go.
struct Verbs<'a> {
    lua: &'a Lua,
    host: &'a Host,
    table: &'a Table,
}

impl Verbs<'_> {
    /// Adds a verb that may wait: `start` reads its arguments and makes its future.
    fn waits<A, F>(&self, name: &str, start: F) -> mlua::Result<()>
    where
        A: FromLuaMulti + 'static,
        F: Fn(&Host, A) -> mlua::Result<Answer> + Send + Sync + 'static,
    {
        let (host, verb) = (self.host.clone(), name.to_owned());
        let answered: Arc<Answered> = Arc::default();
        let function = self
            .lua
            .create_async_function(move |lua: Lua, args: MultiValue| {
                let host = host.within(&lua);
                let chain = args.front().and_then(|a| a.as_string()?.to_str().ok());
                let (chain, answered) = (chain.map(|c| c.to_owned()), answered.clone());
                let args = A::from_lua_multi(args, &lua);
                let started = (host.check(&lua, &verb)).and_then(|()| start(&host, args?));
                // The instance holds the futures of its verbs: one holding the instance would keep
                // both for good.
                let (weak, verb, waiting) = (lua.weak(), verb.clone(), host.clone());
                waiting.waits(&lua, async move {
                    let answer = started?.await;
                    if recorded(&answer, news(&host, &verb, chain, &answered, &answer)) {
                        host.time.recorded();
                    }
                    to_lua(&weak.upgrade(), &host.objects, &answer.map_err(raise)?)
                })
            })?;
        self.table.raw_set(name, function)
    }

    /// Adds a verb that answers at once.
    fn at_once<A, R, F>(&self, name: &str, verb: F) -> mlua::Result<()>
    where
        A: FromLuaMulti,
        R: IntoLuaMulti,
        F: Fn(&Lua, &Host, A) -> mlua::Result<R> + Send + 'static,
    {
        let (host, called) = (self.host.clone(), name.to_owned());
        let function = self.lua.create_function(move |lua, args: A| {
            host.check(lua, &called)?;
            verb(lua, &host, args)
        })?;
        self.table.raw_set(name, function)
    }
}

fn done(what: Result<()>) -> Result<Value> {
    what.map(|()| Value::Null)
}

/// Adds the verbs of the context to `context`, with the steps of `script`, and those of a child,
/// which take its chain first, to `child`; to `prelude`, what it alone calls.
// § one xvqmavert@02m4h
pub(super) fn add(
    lua: &Lua,
    host: &Host,
    script: &Loaded,
    context: &Table,
    child: &Table,
    prelude: &Table,
) -> mlua::Result<()> {
    let c = Verbs {
        lua,
        host,
        table: context,
    };
    c.at_once("chain", |_, host, ()| Ok(host.ctx.chain().to_owned()))?;
    c.at_once("publish", |_, host, (key, value): (String, Lua_)| {
        let value = to_json(&host.objects, &value)
            .map_err(|what| invalid(format!("the value published is {what}")))?;
        host.ctx.publish(&key, value).map_err(raise)?;
        host.time.recorded();
        Ok(())
    })?;
    let patches = Answered::default();
    c.at_once("patched", move |_, host, id: String| {
        let patched = host.ctx.patched(&id).map_err(raise)?;
        if patched && patches.lock().expect("never poisoned").insert(id) {
            host.time.recorded();
        }
        Ok(patched)
    })?;
    c.at_once("iterate", iterate)?;
    context.raw_set("all", side_by_side(lua, host, Until::All)?)?;
    context.raw_set("race", side_by_side(lua, host, Until::First)?)?;
    context.raw_set("saga", saga(lua, host)?)?;
    c.waits("rollback", |host, reason: String| {
        let ctx = host.ctx.clone();
        Ok(Box::pin(async move { Err(ctx.rollback(&reason).await) }))
    })?;
    c.at_once("handle", |_, host, (name, f): (String, Function)| {
        handle(host, vec![(name, f)])
    })?;
    c.at_once("handle_all", |_, host, handlers: Table| {
        let handlers = handlers.pairs::<String, Function>();
        let mut handlers = handlers.collect::<mlua::Result<Vec<_>>>()?;
        // A table is walked in no order of its own.
        handlers.sort_by(|(a, _), (b, _)| a.cmp(b));
        handle(host, handlers)
    })?;
    // The prelude's `poll` and `schedule` run the loop, and these answer what it needs.
    c.at_once("poll", |_, _, options: Option<Table>| {
        let options = Options::new(options, &["every", "timeout"])?;
        // § one c5kkpjdz5@q0zk1
        let duration = |name: &str| {
            let given = options.get::<f64>(name, "number")?;
            given.ok_or_else(|| invalid(format!("c:poll needs the option {name}, in seconds")))
        };
        let (every, timeout) = (duration("every")?, duration("timeout")?);
        call_millis(seconds(timeout)?).map_err(raise)?;
        call_millis(seconds(every)?).map_err(raise)?;
        match every == 0.0 {
            true => Err(invalid("every is a positive duration, not 0".into())),
            false => Ok((every, timeout)),
        }
    })?;
    let scheduled = Arc::new(futures::lock::Mutex::new(None::<Fires>));
    let made = scheduled.clone();
    c.at_once("schedule", move |_, host, options: Option<Table>| {
        let options = Options::new(options, &["upgrade"])?;
        let upgrade = options.get::<bool>("upgrade", "boolean")? == Some(true);
        // Locked while a turn is awaited.
        match made.try_lock() {
            Some(mut made) if made.is_none() => {
                *made = Some(host.ctx.fires(upgrade).map_err(raise)?);
                Ok(())
            }
            _ => Err(invalid(
                "c:schedule is called once: it is the workflow's one loop".into(),
            )),
        }
    })?;
    // The time of the next turn: an instance makes no function that waits once it is closed.
    let of_prelude = Verbs {
        lua,
        host,
        table: prelude,
    };
    of_prelude.waits("next_fire", move |_, ()| {
        let scheduled = scheduled.clone();
        Ok(Box::pin(async move {
            let mut fires = scheduled.lock().await;
            let fires = fires.as_mut().expect("made by schedule");
            Ok(json!(
                fires.next().await?.timestamp_millis() as f64 / 1000.0
            ))
        }))
    })?;
    c.at_once("log", |_, host, (level, message): (String, String)| {
        let log = &host.ctx.log;
        match level.as_str() {
            "trace" => log.trace(message),
            "debug" => log.debug(message),
            "info" => log.info(message),
            "warn" => log.warn(message),
            "error" => log.error(message),
            _ => {
                return Err(invalid(format!(
                    "the level {level:?} of c:log is none of trace, debug, info, warn and error"
                )));
            }
        }
        Ok(())
    })?;
    c.waits("now", |host, ()| {
        let ctx = host.ctx.clone();
        Ok(Box::pin(async move {
            Ok(json!(ctx.now().await?.timestamp_millis() as f64 / 1000.0))
        }))
    })?;
    c.waits("random", |host, ()| {
        let ctx = host.ctx.clone();
        Ok(Box::pin(async move { Ok(json!(ctx.random().await?)) }))
    })?;
    c.waits("uuid", |host, ()| {
        let ctx = host.ctx.clone();
        Ok(Box::pin(async move { Ok(json!(ctx.uuid().await?)) }))
    })?;
    c.waits("cost", |host, ()| {
        let ctx = host.ctx.clone();
        Ok(Box::pin(async move {
            Ok(serde_json::to_value(ctx.cost().await?)?)
        }))
    })?;
    c.waits("sleep", |host, n: f64| {
        let (ctx, d) = (host.ctx.clone(), seconds(n)?);
        Ok(Box::pin(async move { done(ctx.sleep(d).await) }))
    })?;
    c.waits("sleep_until", |host, n: f64| {
        let ctx = host.ctx.clone();
        let time = DateTime::from_timestamp_millis((n * 1000.0).round() as i64)
            .filter(|_| n.is_finite())
            .ok_or_else(|| invalid(format!("{n} is not a time in seconds since 1970")))?;
        Ok(Box::pin(async move { done(ctx.sleep_until(time).await) }))
    })?;
    c.waits("receive", |host, (name, o): (String, Option<Table>)| {
        let mut receive = host.ctx.receive::<Value>(&name);
        if let Some(timeout) = Options::new(o, &["timeout"])?.timeout()? {
            receive = receive.timeout(timeout);
        }
        Ok(receive.into_future())
    })?;
    c.waits("result", |host, (chain, o): (String, Option<Table>)| {
        let mut result = host.ctx.result::<Value>(&chain);
        if let Some(timeout) = Options::new(o, &["timeout"])?.timeout()? {
            result = result.timeout(timeout);
        }
        Ok(result.into_future())
    })?;
    c.waits(
        "send",
        |host, (chain, name, value, o): (String, String, Lua_, Option<Table>)| {
            send(host, &chain, &name, &value, o)
        },
    )?;
    c.waits("start", start)?;
    c.waits("child", |host, chain: String| {
        let ctx = host.ctx.clone();
        Ok(Box::pin(async move {
            Ok(json!(ctx.child::<Value>(&chain).await?.chain()))
        }))
    })?;
    c.waits(
        "wait_until",
        |host, (holds, o): (Function, Option<Table>)| {
            let asked = host.clone();
            let failed: Arc<Mutex<Option<Failure>>> = Arc::default();
            let told = failed.clone();
            let mut wait = host.ctx.wait_until(move || asked.ask(&holds, &told));
            if let Some(timeout) = Options::new(o, &["timeout"])?.timeout()? {
                wait = wait.timeout(timeout);
            }
            let untold = Untold(host.ctx.clone(), failed.clone());
            Ok(Box::pin(async move {
                let _untold = untold;
                let held = wait.await?;
                match failed.lock().expect("never poisoned").take() {
                    Some(failure) => Err(Error::Code(failure)),
                    None => Ok(json!(held)),
                }
            }))
        },
    )?;
    c.waits("cancel", |host, reason: String| {
        let ctx = host.ctx.clone();
        Ok(Box::pin(async move { Err(ctx.cancel(&reason).await) }))
    })?;
    c.waits("continue_as_new", |host, input: Lua_| {
        let (ctx, input) = (host.ctx.clone(), input_of(host, &input)?);
        Ok(Box::pin(
            async move { Err(ctx.continue_as_new(input).await) },
        ))
    })?;
    c.waits(
        "continue_as_new_to",
        |host, (workflow, input, o): (String, Lua_, Option<Table>)| {
            let version = Options::new(o, &["version"])?.get("version", "number")?;
            let input = input_of(host, &input)?;
            let next = host.ctx.continue_as_new_named(workflow, version, input);
            Ok(Box::pin(async move { Err(next) }))
        },
    )?;
    for (name, step) in &script.steps {
        let (called, step) = (name.clone(), step.clone());
        c.waits(name, move |host, args: MultiValue| {
            let args = arguments(&host.objects, &args)?;
            let given = serde_json::to_vec(&args).map_err(|e| invalid(e.to_string()))?;
            // § one xvqmavert.b@ewmex
            let body =
                (step.body)(args.clone()).map_err(|e| invalid(format!("c:{called}: {e}")))?;
            let mut attempts = host.ctx.step_of::<Value>(&called, given, body);
            if let Some((takes, undo)) = step.undo.clone() {
                attempts = attempts.undo_of(move |value| {
                    // § one a5c1mfs8d@85q3b
                    let given = [value].into_iter().chain(args.iter().cloned());
                    let body = undo(given.take(takes).collect());
                    body.unwrap_or_else(|e| refusing(failure("Json", e, false)))
                });
            }
            if let Some(retry) = step.options.retry {
                attempts = attempts.retry(retry);
            }
            if let Some(timeout) = step.options.timeout {
                attempts = attempts.timeout(timeout);
            }
            if let Some(timeout) = step.options.heartbeat_timeout {
                attempts = attempts.heartbeat_timeout(timeout);
            }
            Ok(attempts.into_future())
        })?;
    }

    let of_child = Verbs {
        lua,
        host,
        table: child,
    };
    let host = host.clone();
    // The one verb that a function given to `wait_until` may call.
    child.raw_set(
        "done",
        lua.create_function(move |_, chain: String| Ok(host.ctx.held::<Value>(chain).done()))?,
    )?;
    of_child.waits("result", |host, chain: String| {
        let child = host.ctx.held::<Value>(chain);
        Ok(Box::pin(async move { child.result().await }))
    })?;
    of_child.waits("cancel", |host, (chain, reason): (String, String)| {
        let child = host.ctx.held::<Value>(chain);
        Ok(Box::pin(async move { done(child.cancel(&reason).await) }))
    })?;
    of_child.waits(
        "send",
        |host, (chain, name, value, o): (String, String, Lua_, Option<Table>)| {
            send(host, &chain, &name, &value, o)
        },
    )
}

/// The error of a function given to `wait_until`, until the wait raises it: in a branch stopped
/// before, it blocks the run as it would have.
struct Untold(Context, Arc<Mutex<Option<Failure>>>);

impl Drop for Untold {
    fn drop(&mut self) {
        if let Some(failure) = self.1.lock().expect("never poisoned").take() {
            self.0.fail_code(failure);
        }
    }
}

/// Binds functions of the script to the messages of their names.
fn handle(host: &Host, handlers: Vec<(String, Function)>) -> mlua::Result<()> {
    let mut bound = Handlers::new();
    for (name, f) in handlers {
        let host = host.clone();
        bound = bound.of_code(&name, move |_, value| host.hand(&f, &value));
    }
    host.ctx.handle_all(bound).map_err(raise)
}

/// `c:saga`: runs its function on a thread whose steps are the saga's, and undoes them once a
/// failure leaves it. A bug of the script undoes nothing: it blocks the run, which goes on from
/// there once the script is corrected.
fn saga(lua: &Lua, host: &Host) -> mlua::Result<Function> {
    let host = host.clone();
    lua.create_async_function(move |lua: Lua, f: Function| {
        let host = host.clone();
        let started = host.check(&lua, "saga").and_then(|()| {
            let outer = host.context(&lua);
            let scoped = outer.begin_saga().map_err(raise)?;
            let thread = lua.create_thread(f)?;
            let inside = host.scope(&thread, scoped.clone());
            let run = thread.clone().into_async::<Lua_>(())?;
            Ok((outer, scoped, thread, inside, run))
        });
        let waiting = host.clone();
        waiting.waits(&lua, async move {
            let (outer, scoped, thread, _inside, run) = started?;
            let ended = run.await;
            // § one ctp0q370t.a@vhgqq, ctp0q370t.b@xset9
            let failed = match &ended {
                Ok(_) => false,
                Err(e) => {
                    let error = e.downcast_ref::<Error>();
                    let undoes = |e: &Error| ends(e) || matches!(e, Error::Cancelled(_));
                    match error {
                        Some(Error::ContinuedAsNew(_)) => false,
                        Some(error) if undoes(error) => {
                            host.left(&thread, e);
                            true
                        }
                        // § one xvqmavert.d@jd54k
                        _ => return Err(raise(host.stopped(&thread, e))),
                    }
                }
            };
            outer.end_saga(&scoped, failed).await.map_err(raise)?;
            ended
        })
    })
}

/// When functions run side by side end their call: a failure of one ends either.
#[derive(Clone, Copy, PartialEq)]
enum Until {
    All,
    First,
}

impl Until {
    fn verb(self) -> &'static str {
        match self {
            Until::All => "all",
            Until::First => "race",
        }
    }
}

/// Runs each function of a list on a thread of its own. `c:all` answers what they return in their
/// order, `c:race` what the first to end returns. They run in turns, each until it waits, so a replay
/// runs them alike. The first to raise ends the call with its error; the others go no further.
fn side_by_side(lua: &Lua, host: &Host, until: Until) -> mlua::Result<Function> {
    let host = host.clone();
    lua.create_async_function(move |lua: Lua, functions: Table| {
        let host = host.clone();
        let started = host.check(&lua, until.verb()).and_then(|()| {
            let ctx = host.context(&lua);
            let mut branches = Vec::new();
            for i in 1..=functions.raw_len() {
                let Lua_::Function(f) = functions.raw_get(i)? else {
                    return Err(invalid(format!(
                        "c:{} takes functions, and item {i} is none",
                        until.verb()
                    )));
                };
                let thread = lua.create_thread(f)?;
                let inside = host.scope(&thread, ctx.clone());
                let run = thread.clone().into_async::<Lua_>(())?;
                // Dropped in this order: another thread may take the address of one that is gone.
                branches.push(Some((inside, thread, run)));
            }
            match (until, branches.is_empty()) {
                (Until::First, true) => Err(invalid("c:race takes a function at least".into())),
                _ => Ok(branches),
            }
        });
        let (weak, waiting) = (lua.weak(), host.clone());
        waiting.waits(&lua, async move {
            let mut branches = started?;
            let mut values = vec![Lua_::Nil; branches.len()];
            // § one xvqmavert.c@714sx
            let first = std::future::poll_fn(|cx| {
                for (branch, value) in branches.iter_mut().zip(&mut values) {
                    let Some((_, thread, run)) = branch else {
                        continue;
                    };
                    match std::pin::Pin::new(run).poll(cx) {
                        Poll::Pending => continue,
                        Poll::Ready(Ok(ended)) if until == Until::First => {
                            return Poll::Ready(Ok(Some(ended)));
                        }
                        Poll::Ready(Ok(ended)) => *value = ended,
                        Poll::Ready(Err(e)) => {
                            host.left(thread, &e);
                            return Poll::Ready(Err(e));
                        }
                    }
                    *branch = None;
                }
                match branches.iter().all(Option::is_none) {
                    true => Poll::Ready(Ok(None)),
                    false => Poll::Pending,
                }
            })
            .await?;
            if let Some(first) = first {
                return Ok(first);
            }
            let list = weak.upgrade().create_table_with_capacity(values.len(), 0)?;
            for (i, value) in values.into_iter().enumerate() {
                let value = match value {
                    Lua_::Nil => Lua_::LightUserData(NULL),
                    value => value,
                };
                list.raw_set(i + 1, value)?;
            }
            Ok(Lua_::Table(list))
        })
    })
}

fn input_of(host: &Host, input: &Lua_) -> mlua::Result<Value> {
    to_object(&host.objects, input).map_err(|what| invalid(format!("the input is {what}")))
}

fn send(
    host: &Host,
    chain: &str,
    name: &str,
    value: &Lua_,
    options: Option<Table>,
) -> mlua::Result<Answer> {
    let value =
        to_json(&host.objects, value).map_err(|what| invalid(format!("the message is {what}")))?;
    let mut send = host.ctx.send(chain, name, value);
    if let Some(id) = Options::new(options, &["id"])?.get::<String>("id", "string")? {
        send = send.id(&id);
    }
    Ok(Box::pin(async move { done(send.await) }))
}

/// Answers the child's chain, which the prelude makes a handle of.
fn start(
    host: &Host,
    (workflow, input, options): (String, Lua_, Option<Table>),
) -> mlua::Result<Answer> {
    let options = Options::new(options, &["abandon", "budget", "id", "version"])?;
    let input = input_of(host, &input)?;
    let mut start = (host.ctx).start_named(workflow, options.get("version", "number")?, input);
    if let Some(id) = options.get::<String>("id", "string")? {
        start = start.id(&id);
    }
    if let Some(budget) = options.get::<Lua_>("budget", "table")? {
        let limits = to_object(&host.objects, &budget).map_err(|e| e.to_string());
        let limits = limits
            .and_then(|l| serde_json::from_value(l).map_err(|e| e.to_string()))
            .map_err(|e| invalid(format!("the budget is {e}")))?;
        start = start.budget(Budget::from_iter::<BTreeMap<String, u64>>(limits));
    }
    if options.get::<bool>("abandon", "boolean")? == Some(true) {
        start = start.abandon();
    }
    Ok(Box::pin(async move { Ok(json!(start.await?.chain())) }))
}

/// A loop's iterator: each turn gives the script the state the one before left, once it went
/// through JSON, so that a turn reads the same whether the run was compressed before it or not.
fn iterate(
    lua: &Lua,
    host: &Host,
    (first, options): (Lua_, Option<Table>),
) -> mlua::Result<Function> {
    let upgrade =
        Options::new(options, &["upgrade"])?.get::<bool>("upgrade", "boolean")? == Some(true);
    let first = to_object(&host.objects, &first)
        .map_err(|what| invalid(format!("the state of iterate is {what}")))?;
    let mut first = Some(host.ctx.iteration(first).map_err(raise)?);
    let (host, held) = (host.clone(), Arc::new(Mutex::new(None::<Lua_>)));
    lua.create_function_mut(move |lua, _: MultiValue| {
        // § bbacdefae@r4k0c
        host.check(lua, "iterate")?;
        let last = held.lock().expect("never poisoned").take();
        let state = match (first.take(), last) {
            (Some(first), _) => first,
            (None, Some(last)) => {
                let state = to_object(&host.objects, &last).map_err(|what| {
                    raise(Error::NotCompressible(format!(
                        "the state of iterate is {what}"
                    )))
                })?;
                host.ctx.boundary(&state, upgrade).map_err(raise)?;
                state
            }
            (None, None) => return Err(mlua::Error::runtime("the loop has already ended")),
        };
        let state = to_lua(lua, &host.objects, &state)?;
        *held.lock().expect("never poisoned") = Some(state.clone());
        Ok(state)
        // § end bbacdefae
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_definitions_give_the_verbs_and_no_other() {
        let given = include_str!("definitions.d.luau");
        let context = given.split("export type Context = {\n").nth(1).unwrap();
        let context = context.split("  -- steps").next().unwrap();
        let mut verbs: Vec<&str> = (context.lines())
            .filter(|line| line.starts_with("  ") && line.as_bytes()[2].is_ascii_lowercase())
            .map(|line| line.trim().split(':').next().unwrap())
            .collect();
        verbs.sort_unstable();
        assert_eq!(verbs, super::NAMES);
    }
}
