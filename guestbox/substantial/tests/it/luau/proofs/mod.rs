//! One script taken through what a long run meets: compressed at every turn, killed at every store
//! operation, followed change by change, and copied from one namespace to another in the middle.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use chrono::{TimeZone, Utc};
use guestbox::Limits;
use guestbox_substantial::{Kit, StepOptions};
use serde_json::{Value, json};
use substantial as s;
use substantial::__internal::{
    self as internal, Capabilities, Cas, Create, ListWait, Listing, MemoryStore, Object, Store,
    StoreFuture,
};
use substantial::testing::Env;
use substantial::{Change, Error, HistoryEvent, Imported, RunStatus, Trial};

mod copies;
mod killed;
mod view;

use super::runners::guest;

const LONG: Duration = Duration::from_secs(30);

fn script(sub: &s::Substantial, workflows: Vec<s::Workflow<Value>>) -> s::WorkerBuilder {
    sub.worker(workflows)
        .preset(s::Preset::Script)
        .set("max_idle", "50ms")
}

/// Each turn runs a command and starts two scouts at once; the first to answer has the other
/// cancelled. A third child, of the first turn, is awaited at the last.
const SEARCH: &str = r#"
    return function(c, input)
      for state in c:iterate({ turn = 0, notes = {}, long = "" }) do
        state.turn += 1
        local id = `{c:chain()}.{state.turn}`
        if state.turn == 1 then
          state.long = c:start("scout", { ask = "long" }, { id = `{c:chain()}.long` }):chain()
        end
        local head = c:sh(`head {state.turn}`)
        local fast = c:start("scout", { ask = "fast" }, { id = `{id}.fast` })
        local slow = c:start("scout", { ask = "slow" }, { id = `{id}.slow` })
        c:wait_until(function() return fast:done() or slow:done() end)
        slow:cancel("the other answered")
        local ok, e = pcall(function() return slow:result() end)
        c:sleep(minutes(5))
        local note = { head = head, fast = fast:result(), slow = e.status, word = c:receive("word") }
        table.insert(state.notes, note)
        c:publish("notes", state.notes)
        if state.turn == input.turns then
          return { notes = state.notes, long = c:child(state.long):result() }
        end
      end
    end
"#;

type Ran = Arc<Mutex<Vec<String>>>;

fn kit(ran: &Ran) -> Kit {
    let limits = Limits {
        memory: 32 << 20,
        compute: Duration::from_secs(5),
        text: 1 << 20,
    };
    let ran = ran.clone();
    Kit::new(guest(), limits).step("sh", StepOptions::default(), move |args| {
        let command = args[0].as_str().unwrap().to_owned();
        ran.lock().unwrap().push(command.clone());
        async move { Ok::<_, anyhow::Error>(format!("ran {command}").into()) }
    })
}

fn search(ran: &Ran) -> s::Workflow<Value> {
    kit(ran).workflow("search", "search.luau", SEARCH)
}

fn scout() -> s::Workflow<Value> {
    s::Workflow::new("scout", |c: s::Context, _: Value| async move {
        c.receive::<Value>("answer").await
    })
}

fn expected(turns: u32) -> Value {
    let note = |turn: u32| {
        json!({
            "head": format!("ran head {turn}"), "fast": format!("fast {turn}"),
            "slow": "cancelled", "word": format!("word {turn}"),
        })
    };
    let notes: Vec<Value> = (1..=turns).map(note).collect();
    json!({ "notes": notes, "long": "at last" })
}

async fn opened() -> Env {
    let t0 = Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap();
    Env::open(t0).await.unwrap()
}

/// Serves both workflows, every loop compressed at each of its turns.
fn serve(env: &Env, ran: &Ran) {
    env.worker(vec![search(ran), scout()])
        .preset(s::Preset::Script)
        .set("continue_as_new_after", "0")
        .start()
        .unwrap();
}

/// What the world does in turn `turn`, in four moves, each followed by a settle.
async fn moves(env: &Env, turn: u32, step: u32) {
    let scouted = |id: &str| env.run(scout(), &format!("r.{turn}.{id}"));
    match step {
        0 => {
            let fast = scouted("fast");
            fast.send("answer", format!("fast {turn}")).await.unwrap();
        }
        1 => {
            let run = env.run(scout(), "r");
            run.send("word", format!("word {turn}")).await.unwrap();
        }
        2 if turn == 2 => {
            let long = env.run(scout(), "r.long");
            long.send("answer", "at last").await.unwrap();
        }
        2 => {}
        _ => env.advance(s::minutes(5)).await.unwrap(),
    }
    env.settle().await.unwrap();
}

#[tokio::test]
async fn a_loop_compressed_at_every_turn_starts_cancels_and_records() {
    let (env, ran) = (opened().await, Ran::default());
    serve(&env, &ran);
    let run = env.start(&search(&ran), json!({ "turns": 3 }));
    let run = run.id("r").await.unwrap();
    env.settle().await.unwrap();
    for turn in 1..=3 {
        for step in 0..4 {
            moves(&env, turn, step).await;
        }
    }
    assert_eq!(run.result().await.unwrap(), expected(3));
    assert_eq!(*ran.lock().unwrap(), ["head 1", "head 2", "head 3"]);
    env.check().await.unwrap();
}
