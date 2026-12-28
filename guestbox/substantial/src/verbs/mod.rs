//! The verbs of a script's context, on the host's. The preludes give them the form of their language.

mod args;
pub(crate) mod bodies;
pub(crate) mod functions;
mod start;

use std::future::ready;
use std::sync::Arc;

use chrono::DateTime;
use guestbox::Call;
use serde_json::{Value, json};
use substantial::{Context, Error, Result};

use self::args::{Args, invalid};
use self::bodies::{Next, fires, iterate, saga};
use self::start::{checked, named, start};
use crate::Kit;
use crate::drive::{Shared, Waits};
use crate::loops::Loop;

/// The calls of the preludes, beside the steps of the kit, `step:<name>`.
pub(crate) const CALLS: [&str; 25] = [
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

/// The calls on a chain that may answer with nothing recorded, as `wait_until` may.
const READS: [&str; 3] = ["child", "child_result", "result"];

fn verb(answer: impl Future<Output = Result<Value>> + Send + 'static) -> Waits {
    Waits::Verb(Box::pin(answer))
}

fn time(at: DateTime<chrono::Utc>) -> Value {
    json!(at.timestamp_millis() as f64 / 1000.0)
}

/// Whether an answer to `call` may come with nothing recorded.
pub(crate) fn reads(shared: &Shared, call: &Call) -> bool {
    let first = |chain: &Value| match chain.as_str() {
        Some(chain) => shared.state().seen.insert(format!("{} {chain}", call.name)),
        None => false,
    };
    match call.name.as_str() {
        // Those of an empty loop: a turn, a saga or a wait of which the history says nothing.
        "wait_until" | "iterate" | "boundary" | "saga_begin" | "saga_end" => true,
        name if READS.contains(&name) => !call.args.first().is_some_and(first),
        _ => false,
    }
}

/// Whether the run recorded something for a verb that answered so: a loop of the others never ends.
pub(crate) fn recorded(shared: &Shared, reads: bool, answer: &Result<Value>) -> bool {
    let news = std::mem::take(&mut shared.state().news);
    match answer {
        // A `wait_until` that did not hold saw its timeout pass.
        Ok(value) => !reads || news || *value == Value::Bool(false),
        Err(Error::RunNotFound { .. } | Error::RunEnded { .. } | Error::RunFailed { .. }) => {
            !reads || news
        }
        Err(Error::StepFailed { .. } | Error::WaitTimeout { .. }) => true,
        Err(_) => false,
    }
}

/// Makes the call `name` of a prelude.
pub(crate) fn call(
    kit: &Kit,
    shared: &Arc<Shared>,
    name: String,
    args: Vec<Value>,
) -> Result<Waits> {
    let ctx = shared.ctx.clone();
    let mut args = Args {
        verb: name,
        given: args.into_iter(),
    };
    if let Some(name) = args.verb.strip_prefix("step:").map(str::to_owned) {
        let saga: Option<u64> = args.next("the saga")?;
        return step(kit, &shared.context(saga)?, &name, args.given.collect());
    }
    Ok(match args.verb.as_str() {
        "sleep" => {
            let d = args.seconds("the duration")?;
            verb(async move { ctx.sleep(d).await.map(|()| Value::Null) })
        }
        "sleep_until" => {
            let at: f64 = args.next("the time")?;
            let at = DateTime::from_timestamp_millis((at * 1000.0).round() as i64);
            let at = at.ok_or_else(|| invalid("sleep_until takes a time"))?;
            verb(async move { ctx.sleep_until(at).await.map(|()| Value::Null) })
        }
        "now" => verb(async move { ctx.now().await.map(time) }),
        "random" => verb(async move { ctx.random().await.map(Value::from) }),
        "uuid" => verb(async move { ctx.uuid().await.map(Value::from) }),
        "cost" => verb(async move { Ok(serde_json::to_value(ctx.cost().await?)?) }),
        "receive" => {
            let (name, timeout): (String, _) = (args.next("the name")?, args.timeout()?);
            let receive = ctx.receive::<Value>(&name);
            verb(async move {
                match timeout {
                    Some(timeout) => receive.timeout(timeout).await,
                    None => receive.await,
                }
            })
        }
        "message" => Waits::Message,
        "heard" => Waits::Heard,
        "wait_until" => {
            let (key, timeout): (u64, _) = (args.next("the condition")?, args.timeout()?);
            let told = shared.clone();
            let wait = ctx.wait_until(move || told.state().held.contains(&key));
            verb(async move {
                Ok(Value::Bool(match timeout {
                    Some(timeout) => wait.timeout(timeout).await?,
                    None => wait.await?,
                }))
            })
        }
        "start" => start(shared, &mut args)?,
        "child" => {
            let (chain, held): (String, _) = (args.next("the chain")?, shared.clone());
            verb(async move { Ok(held.keeps(ctx.child(&chain).await?)) })
        }
        "child_result" => {
            let child = shared.child(&args.next::<String>("the chain")?)?;
            verb(async move { child.result().await })
        }
        "child_cancel" => {
            let child = shared.child(&args.next::<String>("the chain")?)?;
            let reason: String = args.next("the reason")?;
            verb(async move { child.cancel(&reason).await.map(|()| Value::Null) })
        }
        "result" => {
            let (chain, timeout): (String, _) = (args.next("the chain")?, args.timeout()?);
            let result = ctx.result::<Value>(&chain);
            verb(async move {
                match timeout {
                    Some(timeout) => result.timeout(timeout).await,
                    None => result.await,
                }
            })
        }
        "send" => {
            let (chain, name): (String, String) = (args.next("the chain")?, args.next("the name")?);
            let (value, id) = (args.value(), args.next::<Option<String>>("the id")?);
            let send = ctx.send(&chain, &name, value);
            verb(async move {
                match id {
                    Some(id) => send.id(&id).await?,
                    None => send.await?,
                }
                Ok(Value::Null)
            })
        }
        "continue_as_new" => {
            let input = args.value();
            verb(async move { Err(ctx.continue_as_new(input).await) })
        }
        "continue_as_new_to" => {
            let (name, input): (String, _) = (args.next("the workflow")?, args.value());
            let version = args.next("the version")?;
            checked(&name)?;
            verb(async move { Err(ctx.continue_as_new_to(&named(&name, version), input).await) })
        }
        "cancel" => {
            let reason: String = args.next("the reason")?;
            verb(async move { Err(ctx.cancel(&reason).await) })
        }
        "rollback" => {
            let reason: String = args.next("the reason")?;
            verb(async move { Err(ctx.rollback(&reason).await) })
        }
        "iterate" => {
            let (key, first) = (args.next("the loop")?, args.value());
            let upgrade: bool = args.next("upgrade")?;
            under_way(
                shared,
                key,
                Loop::new(|inside| iterate(ctx, first, upgrade, inside)),
            )
        }
        "boundary" => goes_on(shared, args.next("the loop")?, Next::Continue(args.value()))?,
        "fire" => {
            let (key, upgrade): (u64, bool) = (args.next("the loop")?, args.next("upgrade")?);
            // Read before the arms, which take the state too.
            let goes = shared.state().loops.contains_key(&key);
            match goes {
                true => goes_on(shared, key, Next::Continue(Value::Null))?,
                false => under_way(shared, key, Loop::new(|inside| fires(ctx, upgrade, inside))),
            }
        }
        "saga_begin" => {
            let (key, parent): (u64, Option<u64>) =
                (args.next("the saga")?, args.next("the saga around")?);
            let (around, held) = (shared.context(parent)?, shared.clone());
            under_way(
                shared,
                key,
                Loop::new(|inside| saga(around, held, key, inside)),
            )
        }
        "saga_end" => {
            let (key, failed): (u64, Option<(String, String)>) =
                (args.next("the saga")?, args.next("the failure")?);
            let next = match failed {
                None => Next::Break,
                Some((kind, message)) => {
                    let raised = guestbox::Raised {
                        kind,
                        message,
                        line: None,
                    };
                    match shared.raised().left("", raised) {
                        // A bug of the script, what a verb refused included, undoes nothing: the prelude ends
                        // the script with it, and its run goes on in the saga once corrected.
                        Error::Code(_)
                        | Error::InvalidArgument(_)
                        | Error::ValueTooLarge { .. } => {
                            return Ok(verb(ready(Ok(Value::Bool(false)))));
                        }
                        e => Next::Failed(e),
                    }
                }
            };
            goes_on(shared, key, next)?
        }
        other => {
            return Err(Error::Protocol(format!(
                "the prelude makes no call {other}"
            )));
        }
    })
}

fn under_way(shared: &Shared, key: u64, started: Loop<Next>) -> Waits {
    shared.state().loops.insert(key, started);
    Waits::Loop(key)
}

fn goes_on(shared: &Shared, key: u64, next: Next) -> Result<Waits> {
    let state = shared.state();
    let under_way = state.loops.get(&key);
    under_way
        .ok_or_else(|| invalid("the loop has ended"))?
        .answer(next);
    Ok(Waits::Loop(key))
}

fn step(kit: &Kit, ctx: &Context, name: &str, args: Vec<Value>) -> Result<Waits> {
    let known = kit.steps.get(name).cloned();
    let known = known.ok_or_else(|| invalid(format!("no step {name:?}")))?;
    let (body, given) = (known.body, args.clone());
    let mut step = ctx.step::<Value, _, _, _>(name, move || body(given.clone()));
    if let Some(undo) = known.undo {
        step = step.undo(move |value| {
            let mut given = vec![value];
            given.extend(args.iter().cloned());
            let undone = undo(given);
            async move { undone.await.map(|_| ()) }
        });
    }
    if let Some(retry) = known.options.retry {
        step = step.retry(retry);
    }
    if let Some(timeout) = known.options.timeout {
        step = step.timeout(timeout);
    }
    if let Some(timeout) = known.options.heartbeat_timeout {
        step = step.heartbeat_timeout(timeout);
    }
    Ok(verb(step.into_future()))
}
