//! One script in each runner, and what its run records.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::scripts::Move;
use chrono::{TimeZone, Utc};
use guestbox::Guest;
use guestbox_substantial::{Kit, StepOptions};
use serde_json::{Value, json};
use substantial::testing::Env;
use substantial::{Context, Error, HistoryEvent, Permanent, Preset, Trial, Workflow, luau};

const MEMORY: usize = 16 << 20;
const COMPUTE: Duration = Duration::from_millis(500);

pub fn guest() -> Guest {
    static GUEST: Mutex<Option<Guest>> = Mutex::new(None);
    let mut guest = GUEST.lock().unwrap();
    let load = || {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/dist/luau.wasm");
        let wasm = std::fs::read(path).unwrap_or_else(|e| panic!("{path}: {e}, run prepare.sh"));
        Guest::compile(&wasm).unwrap()
    };
    guest.get_or_insert_with(load).clone()
}

/// What the undos of a run did, in order.
pub type Undone = Arc<Mutex<Vec<String>>>;

fn no(why: &str) -> anyhow::Error {
    Permanent::new(anyhow::anyhow!(why.to_owned())).into()
}

fn unbook(undone: &Undone, booked: &str, what: &str) -> Result<(), anyhow::Error> {
    undone.lock().unwrap().push(format!("{what}: {booked}"));
    match what {
        "castle" => Err(no("no way back")),
        _ => Ok(()),
    }
}

const LIB: &str = "return { boom = function() local t = nil return t.x end, two = 2 }";

pub fn native(source: &str, undone: &Undone) -> Result<Workflow<Value>, Error> {
    let limits = luau::Limits {
        memory: MEMORY,
        code_time: COMPUTE,
    };
    let undone = undone.clone();
    let kit = luau::Kit::new(limits)
        .step(
            "double",
            |n: u64| async move { Ok::<_, anyhow::Error>(n * 2) },
        )
        .step(
            "refuse",
            |why: String| async move { Err::<Value, _>(no(&why)) },
        )
        .step("echo", |v: Value| async move { Ok::<_, anyhow::Error>(v) })
        .step("book", |what: String, nights: u32| async move {
            Ok::<_, anyhow::Error>(format!("{what} for {nights}"))
        })
        .undo("book", move |booked: String, what: String| {
            let done = unbook(&undone, &booked, &what);
            async move { done }
        })
        .function("picky", |n: u32| match n {
            0 => Err(anyhow::anyhow!("not zero")),
            n => Ok(n),
        })
        .module("lib", LIB);
    Ok(kit.script("flow.luau", source)?.workflow("flow"))
}

pub fn sandboxed(source: &str, undone: &Undone) -> Workflow<Value> {
    let limits = guestbox::Limits {
        memory: MEMORY,
        compute: COMPUTE,
        text: 1 << 20,
    };
    let options = StepOptions::default();
    let undone = undone.clone();
    let text = |v: &Value| v.as_str().unwrap().to_owned();
    Kit::new(guest(), limits)
        .step("double", options, |args| async move {
            Ok::<_, anyhow::Error>(json!(args[0].as_u64().unwrap() * 2))
        })
        .step("refuse", options, move |args| async move {
            Err::<Value, _>(no(&text(&args[0])))
        })
        .step("echo", options, |args| async move {
            Ok::<_, anyhow::Error>(args.into_iter().next().unwrap_or_default())
        })
        .step("book", options, move |args| async move {
            Ok::<_, anyhow::Error>(format!("{} for {}", text(&args[0]), args[1]).into())
        })
        .undo("book", move |args| {
            let done = unbook(&undone, &text(&args[0]), &text(&args[1]));
            async move { done.map(|()| Value::Null) }
        })
        .function("picky", |args| match args[0].as_u64() {
            Some(0) => Err(guestbox::Failure::new("Error", "not zero")),
            _ => Ok(args[0].clone()),
        })
        .module("lib", LIB)
        .workflow("flow", "flow.luau", source)
}

/// Ends with the answer it receives.
fn asked() -> Workflow<Value> {
    Workflow::new("asked", |c: Context, _: Value| async move {
        c.receive::<Value>("answer").await
    })
}

/// How a run went: how each of its chains stands with its events, what it ended with, what its undos
/// did.
#[derive(Debug, PartialEq)]
pub struct Told {
    chains: BTreeMap<String, (String, Vec<(String, Value)>)>,
    pub ended: String,
    undone: Vec<String>,
}

/// What both record: the native runner's steps alone record their arguments, and the id of a message is
/// drawn anew for each run.
pub fn events(history: Vec<HistoryEvent>) -> Vec<(String, Value)> {
    let event = |mut e: HistoryEvent| {
        let data = e.data.as_object_mut().unwrap();
        data.remove("args");
        data.remove("id");
        if let Some(Value::String(said)) = e.data.pointer_mut("/error/message") {
            *said = unplaced(said);
        }
        (e.kind, e.data)
    };
    history.into_iter().map(event).collect()
}

/// Runs `flow`, moved by `moves`. `other` replays what it recorded at each rest, and is the same.
pub async fn told(
    flow: &Workflow<Value>,
    other: Option<&Workflow<Value>>,
    undone: &Undone,
    moves: &[Move],
    compress: &str,
) -> Told {
    let env = Env::open(Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap());
    let env = env.await.unwrap();
    let worker = env.worker(vec![flow.clone(), asked()]);
    let worker = worker.preset(Preset::Script);
    worker
        .set("continue_as_new_after", compress)
        .start()
        .unwrap();
    let run = env.start(flow, json!({ "n": 21 })).id("r").await.unwrap();
    env.settle().await.unwrap();
    for next in moves.iter().map(Some).chain([None]) {
        if let Some(other) = other {
            match run.try_with(other.clone()).await {
                // A run that went on as another workflow is none of `other`.
                Ok(Trial::Same) | Err(Error::InvalidArgument(_)) => {}
                trial => panic!("{trial:?}"),
            }
        }
        match next {
            Some(Move::Advance(seconds)) => {
                env.advance(Duration::from_secs(*seconds)).await.unwrap();
            }
            Some(Move::Send(chain, name, value)) => {
                let value: Value = serde_json::from_str(value).unwrap();
                let to = env.run(asked(), chain);
                to.send(name, value).await.unwrap();
            }
            Some(Move::Cancel(reason)) => run.cancel(reason).await.unwrap(),
            None => break,
        }
        env.settle().await.unwrap();
    }
    let mut chains = BTreeMap::new();
    for chain in ["r", "r.child", "r.1", "r.2"] {
        let run = env.run(asked(), chain);
        let Ok(status) = run.status().await else {
            continue;
        };
        let events = events(run.history().await.unwrap());
        chains.insert(chain.to_owned(), (format!("{status:?}"), events));
    }
    // In the machine's time: the run's own does not move.
    let ended = tokio::time::timeout(Duration::from_secs(5), run.result().raise_on_block());
    let ended = match ended.await {
        Err(_) => "still waits".to_owned(),
        Ok(Ok(value)) => value.to_string(),
        Ok(Err(Error::RunBlocked { error, .. })) => format!("blocked by {error}"),
        Ok(Err(Error::RunFailed { status, error, .. })) => {
            unplaced(&format!("{status} by {error}"))
        }
        Ok(Err(e)) => format!("{e:?}"),
    };
    env.close().await;
    let undone = std::mem::take(&mut *undone.lock().unwrap());
    Told {
        chains,
        ended,
        undone,
    }
}

/// `said` without its line, for the one error that the sandbox gives without: a step's which failed
/// the run.
fn unplaced(said: &str) -> String {
    match said.split_once("flow.luau:") {
        Some((kind, rest)) if rest.contains(": step ") => {
            let (_, step) = rest.split_once(": ").unwrap();
            format!("{kind}{step}")
        }
        _ => said.to_owned(),
    }
}

pub fn whole(body: &str) -> String {
    format!("return function(c, input)\n{body}\nend")
}

/// Runs `body` in both. Where `judged`, each replays what the other recorded, and is the same.
pub async fn both(body: &str, moves: &[Move], compress: &str, judged: bool) -> (Told, Told) {
    let undone = Undone::default();
    let source = whole(body);
    let (native, ours) = (native(&source, &undone), sandboxed(&source, &undone));
    let native = native.unwrap_or_else(|e| panic!("{body}: {e}"));
    let judge = |other| judged.then_some(other);
    let theirs = told(&native, judge(&ours), &undone, moves, compress).await;
    let ours = told(&ours, judge(&native), &undone, moves, compress).await;
    (theirs, ours)
}
