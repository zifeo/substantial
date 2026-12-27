//! The verbs of a script's context: those of the host's, under the same names. A duration or a
//! time is a number of seconds.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::DateTime;
use futures::future::BoxFuture;
use mlua::{FromLua, FromLuaMulti, Function, IntoLuaMulti, Lua, MultiValue, Table, Value as Lua_};
use serde_json::{Value, json};

use super::Loaded;
use super::value::{kind, to_json, to_lua, to_object};
use super::vm::{Host, Objects};
use crate::cost::Budget;
use crate::error::{Error, Result};

/// The names of a context, which no step may take.
pub(super) const NAMES: [&str; 19] = [
    "cancel",
    "chain",
    "child",
    "continue_as_new",
    "continue_as_new_to",
    "cost",
    "iterate",
    "now",
    "patched",
    "publish",
    "random",
    "receive",
    "result",
    "send",
    "sleep",
    "sleep_until",
    "start",
    "uuid",
    "wait_until",
];

/// The verbs that may answer with nothing recorded.
const READS: [&str; 3] = ["child", "result", "wait_until"];

/// Whether the run recorded something for `verb`, which answered so: a loop of the others never ends.
fn recorded(host: &Host, verb: &str, first: bool, answer: &Result<Value>) -> bool {
    match answer {
        Ok(value) if READS.contains(&verb) => {
            // A `wait_until` that did not hold saw its timeout pass.
            first || host.heard() || (verb == "wait_until" && *value == Value::Bool(false))
        }
        Ok(_) | Err(Error::StepFailed { .. } | Error::WaitTimeout { .. }) => true,
        Err(Error::RunNotFound { .. } | Error::RunEnded { .. } | Error::RunFailed { .. }) => {
            first || !READS.contains(&verb)
        }
        Err(_) => false,
    }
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
    // § ezpsa0z4y.a@9qbwp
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
        // The chains asked for, whose first answer is recorded.
        let asked: Arc<Mutex<HashSet<String>>> = Arc::default();
        let function = self
            .lua
            .create_async_function(move |lua: Lua, args: MultiValue| {
                let host = host.clone();
                let chain = args.front().and_then(|a| a.as_string()?.to_str().ok());
                let first = (READS.contains(&&*verb) && verb != "wait_until")
                    && chain.is_some_and(|c| {
                        let mut asked = asked.lock().expect("never poisoned");
                        asked.insert(c.to_owned())
                    });
                let args = A::from_lua_multi(args, &lua);
                let started = (host.check(&lua, &verb)).and_then(|()| start(&host, args?));
                // The instance holds the futures of its verbs: one holding the instance would keep
                // both for good.
                let lua = lua.weak();
                let verb = verb.clone();
                async move {
                    let answer = started?.await;
                    if let Some(failure) = host.failed() {
                        return Err(raise(Error::Code(failure)));
                    }
                    if recorded(&host, &verb, first, &answer) {
                        host.time.recorded();
                    }
                    to_lua(&lua.upgrade(), &host.objects, &answer.map_err(raise)?)
                }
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
/// which take its chain first, to `child`.
// § one ezpsa0z4y@w9qb4
pub(super) fn add(
    lua: &Lua,
    host: &Host,
    script: &Loaded,
    context: &Table,
    child: &Table,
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
    c.at_once("patched", |_, host, id: String| {
        host.ctx.patched(&id).map_err(raise)
    })?;
    c.at_once("iterate", iterate)?;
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
            let mut wait = host.ctx.wait_until(move || asked.ask(&holds));
            if let Some(timeout) = Options::new(o, &["timeout"])?.timeout()? {
                wait = wait.timeout(timeout);
            }
            Ok(Box::pin(async move { Ok(json!(wait.await?)) }))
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
            // § one ezpsa0z4y.b@wsnq8
            let body = (step.body)(args).map_err(|e| invalid(format!("c:{called}: {e}")))?;
            let mut attempts = host.ctx.step_of::<Value>(&called, given, body);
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
    let state_of = |host: &Host, state: &Lua_| {
        to_object(&host.objects, state)
            .map_err(|what| invalid(format!("the state of iterate is {what}")))
    };
    let mut first = Some(
        (host.ctx)
            .iteration(state_of(host, &first)?)
            .map_err(raise)?,
    );
    let (host, held) = (host.clone(), Arc::new(Mutex::new(None::<Lua_>)));
    lua.create_function_mut(move |lua, _: MultiValue| {
        // § bbacdefae@a6r6d
        host.check(lua, "iterate")?;
        let last = held.lock().expect("never poisoned").take();
        let state = match (first.take(), last) {
            (Some(first), _) => first,
            (None, Some(last)) => {
                let state = state_of(&host, &last)?;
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
