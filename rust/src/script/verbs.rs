//! The verbs of a script's context, on the host's. The preludes give them the names and the form of
//! their language. A duration or a time is a number of seconds.

pub(super) mod functions;

use std::collections::BTreeMap;
use std::future::ready;
use std::sync::Arc;
use std::time::Duration;

use chrono::DateTime;
use guestbox::Call;
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

use super::Loaded;
use super::drive::{Shared, Waits};
use crate::error::{Error, Result};
use crate::shared::cost::Budget;
use crate::worker::replay::ends;
use crate::workflow::{Context, failure, refusing};

/// The calls of the preludes, beside the steps of the kit, `step:<name>`.
const CALLS: [&str; 25] = [
    "boundary",
    "cancel",
    "child",
    "child_cancel",
    "child_result",
    "continue_as_new",
    "continue_as_new_to",
    "cost",
    "fire",
    "heard",
    "iterate",
    "message",
    "now",
    "random",
    "receive",
    "result",
    "rollback",
    "saga_begin",
    "saga_end",
    "send",
    "sleep",
    "sleep_until",
    "start",
    "uuid",
    "wait_until",
];

/// The calls that a script may make, its verbs and its steps.
pub(super) fn calls(script: &Loaded) -> Vec<String> {
    let steps = script.steps.keys().map(|name| format!("step:{name}"));
    CALLS.iter().map(|&s| s.to_owned()).chain(steps).collect()
}

fn invalid(what: impl Into<String>) -> Error {
    Error::InvalidArgument(what.into())
}

/// The arguments of a call, in order.
struct Args {
    verb: String,
    given: std::vec::IntoIter<Value>,
}

impl Args {
    fn new(verb: String, given: Vec<Value>) -> Self {
        Self {
            verb,
            given: given.into_iter(),
        }
    }

    fn value(&mut self) -> Value {
        self.given.next().unwrap_or_default()
    }

    fn next<T: DeserializeOwned>(&mut self, what: &str) -> Result<T> {
        serde_json::from_value(self.value())
            .map_err(|e| invalid(format!("{what} of {}: {e}", self.verb)))
    }

    fn timeout(&mut self) -> Result<Option<Duration>> {
        let n: Option<f64> = self.next("the timeout")?;
        n.map(seconds).transpose()
    }
}

fn seconds(n: f64) -> Result<Duration> {
    // § one xvqmavert.a@j5t8m
    Duration::try_from_secs_f64(n)
        .map_err(|_| invalid(format!("{n} is not a duration in seconds, zero or more")))
}

/// A time as a script has it.
fn time<T: chrono::TimeZone>(at: DateTime<T>) -> Value {
    json!(at.timestamp_millis() as f64 / 1000.0)
}

/// Whether the run may have recorded nothing for the answer to `call`: of a chain, the first answer
/// alone is recorded.
pub(super) fn reads(shared: &Shared, call: &Call) -> bool {
    match call.name.as_str() {
        "boundary" | "iterate" | "message" | "heard" | "saga_begin" | "saga_end" | "wait_until" => {
            true
        }
        "child" | "child_result" | "result" => {
            let chain = call
                .args
                .first()
                .and_then(Value::as_str)
                .unwrap_or_default();
            let asked = format!("{} {chain}", call.name);
            !shared.state().seen.insert(asked)
        }
        _ => false,
    }
}

fn verb(answer: impl Future<Output = Result<Value>> + Send + 'static) -> Waits {
    Waits::Verb(Box::pin(answer))
}

/// A verb that gives nothing.
fn done(answer: impl Future<Output = Result<()>> + Send + 'static) -> Waits {
    verb(async move { answer.await.map(|()| Value::Null) })
}

/// Makes the call `name` of a prelude.
// § one xvqmavert@mmwv8
pub(super) fn call(
    script: &Loaded,
    shared: &Arc<Shared>,
    name: String,
    args: Vec<Value>,
) -> Result<Waits> {
    let ctx = shared.ctx.clone();
    let mut args = Args::new(name, args);
    if let Some(name) = args.verb.strip_prefix("step:").map(str::to_owned) {
        let saga: Option<u64> = args.next("the saga")?;
        return step(script, &shared.context(saga)?, &name, args.given.collect());
    }
    Ok(match args.verb.as_str() {
        "sleep" => {
            let d = seconds(args.next("the duration")?)?;
            done(async move { ctx.sleep(d).await })
        }
        "sleep_until" => {
            let at: f64 = args.next("the time")?;
            let at = DateTime::from_timestamp_millis((at * 1000.0).round() as i64)
                .ok_or_else(|| invalid(format!("{at} is not a time in seconds since 1970")))?;
            done(async move { ctx.sleep_until(at).await })
        }
        "now" => verb(async move { ctx.now().await.map(time) }),
        "random" => verb(async move { ctx.random().await.map(Value::from) }),
        "uuid" => verb(async move { ctx.uuid().await.map(Value::from) }),
        "cost" => verb(async move { Ok(serde_json::to_value(ctx.cost().await?)?) }),
        "receive" => {
            let (name, timeout): (String, _) = (args.next("the name")?, args.timeout()?);
            let mut receive = ctx.receive::<Value>(&name);
            if let Some(timeout) = timeout {
                receive = receive.timeout(timeout);
            }
            verb(receive.into_future())
        }
        "message" => Waits::Message,
        "heard" => Waits::Heard(ctx.heard()),
        "wait_until" => {
            let (key, timeout): (u64, _) = (args.next("the condition")?, args.timeout()?);
            let told = shared.clone();
            let mut wait = ctx.wait_until(move || told.state().held.contains(&key));
            if let Some(timeout) = timeout {
                wait = wait.timeout(timeout);
            }
            verb(async move { wait.await.map(Value::Bool) })
        }
        "start" => start(shared, &mut args)?,
        "child" => {
            let chain: String = args.next("the chain")?;
            verb(async move { Ok(ctx.child::<Value>(&chain).await?.chain().into()) })
        }
        "child_result" => {
            let child = ctx.held::<Value>(args.next("the chain")?);
            verb(async move { child.result().await })
        }
        "child_cancel" => {
            let child = ctx.held::<Value>(args.next("the chain")?);
            let reason: String = args.next("the reason")?;
            done(async move { child.cancel(&reason).await })
        }
        "result" => {
            let (chain, timeout): (String, _) = (args.next("the chain")?, args.timeout()?);
            let mut result = ctx.result::<Value>(&chain);
            if let Some(timeout) = timeout {
                result = result.timeout(timeout);
            }
            verb(result.into_future())
        }
        "send" => {
            let (chain, name): (String, String) = (args.next("the chain")?, args.next("the name")?);
            let mut send = ctx.send(&chain, &name, args.value());
            if let Some(id) = args.next::<Option<String>>("the id")? {
                send = send.id(&id);
            }
            done(send.into_future())
        }
        "continue_as_new" => {
            let input = args.value();
            verb(async move { Err(ctx.continue_as_new(input).await) })
        }
        "continue_as_new_to" => {
            let (workflow, input) = (args.next("the workflow")?, args.value());
            let next = ctx.continue_as_new_named(workflow, args.next("the version")?, input);
            verb(ready(Err(next)))
        }
        "cancel" => {
            let reason: String = args.next("the reason")?;
            verb(async move { Err(ctx.cancel(&reason).await) })
        }
        "rollback" => {
            let reason: String = args.next("the reason")?;
            verb(async move { Err(ctx.rollback(&reason).await) })
        }
        "iterate" => verb(ready(ctx.iteration(args.value()))),
        "boundary" => {
            let (state, upgrade): (_, bool) = (args.value(), args.next("upgrade")?);
            // § one bbacdefae@66p10
            verb(ready(ctx.boundary(&state, upgrade).map(|()| state)))
        }
        "fire" => fire(shared, args.next("upgrade")?)?,
        "saga_begin" => {
            let key: u64 = args.next("the saga")?;
            let around = shared.context(args.next("the saga around")?)?;
            let scoped = around.begin_saga()?;
            shared.state().sagas.insert(key, (around, scoped));
            verb(ready(Ok(Value::Null)))
        }
        "saga_end" => end_saga(shared, args.next("the saga")?, args.next("the failure")?)?,
        other => {
            return Err(Error::Protocol(format!(
                "the prelude makes no call {other}"
            )));
        }
    })
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Start {
    id: Option<String>,
    version: Option<u32>,
    budget: Option<BTreeMap<String, u64>>,
    abandon: bool,
}

fn start(shared: &Shared, args: &mut Args) -> Result<Waits> {
    let (workflow, input): (String, _) = (args.next("the workflow")?, args.value());
    let options = args.next::<Option<Start>>("the options")?;
    let options = options.unwrap_or_default();
    let mut child = (shared.ctx).start_named(workflow, options.version, input);
    if let Some(id) = options.id {
        child = child.id(&id);
    }
    if let Some(budget) = options.budget {
        child = child.budget(budget.into_iter().collect::<Budget>());
    }
    if options.abandon {
        child = child.abandon();
    }
    Ok(verb(async move { Ok(child.await?.chain().into()) }))
}

/// The time of the next turn of the schedule, which its first call opens.
fn fire(shared: &Shared, upgrade: bool) -> Result<Waits> {
    let made = shared.state().fires.clone();
    let fires = match made {
        Some(fires) => fires,
        None => {
            let fires = shared.ctx.fires(upgrade)?;
            let fires = Arc::new(futures::lock::Mutex::new(fires));
            shared.state().fires.insert(fires).clone()
        }
    };
    Ok(verb(
        async move { fires.lock().await.next().await.map(time) },
    ))
}

/// Ends the saga `key`, its steps undone where `failed`, the kind and the message of the error that
/// left it, is a failure. It gives `false` for a bug of the script, which undoes nothing: it blocks the
/// run, which goes on from there once the script is corrected.
fn end_saga(shared: &Shared, key: u64, failed: Option<(String, String)>) -> Result<Waits> {
    let failure = match &failed {
        None => None,
        // § one xvqmavert.d@tacxm
        Some((kind, message)) => match shared.raised().known(kind, message) {
            Some(e) if ends(&e) => Some(e),
            _ => return Ok(verb(ready(Ok(Value::Bool(false))))),
        },
    };
    let saga = shared.state().sagas.remove(&key);
    let (around, scoped) = saga.ok_or_else(|| invalid("the saga has ended"))?;
    // § one ctp0q370t.a@4554s, ctp0q370t.b@ga1d3
    Ok(verb(async move {
        around.end_saga(&scoped, failure.is_some()).await?;
        failure.map_or(Ok(Value::Null), Err)
    }))
}

fn step(script: &Loaded, ctx: &Context, name: &str, args: Vec<Value>) -> Result<Waits> {
    let step = script.steps.get(name).cloned();
    let step = step.ok_or_else(|| invalid(format!("no step {name:?}")))?;
    let given = serde_json::to_vec(&args)?;
    // § one jykpjtmsh.a@6kc92
    step.contract
        .check_arguments(&args)
        .map_err(|e| invalid(format!("{}: {e}", script.tongue.call(name))))?;
    // § one xvqmavert.b@jxp0e
    let body = (step.body)(args.clone())
        .map_err(|e| invalid(format!("{}: {e}", script.tongue.call(name))))?;
    // § one jykpjtmsh.b@16sen
    let mut attempts = ctx.step_of::<Value>(name, given, step.contract.checked(body));
    // § xvqmavert.b@bk1pk
    if let Some((takes, undo)) = step.undo {
        attempts = attempts.undo_of(move |value| {
            // § a5c1mfs8d@nqtnh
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
    let answer = attempts.into_future();
    // § end xvqmavert.b
    Ok(verb(async move {
        // § jykpjtmsh.b@vcrt6
        let value = answer.await?;
        step.contract.recorded(value)
    }))
}
