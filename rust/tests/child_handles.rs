//! `c.child`: a run gets the handle of a child that an earlier run of its chain started. The ports
//! of `python/tests/test_child_handles.py`, under the same names.

use std::ops::ControlFlow;

use chrono::{TimeZone, Utc};
use futures::TryStreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use substantial::testing::Env;
use substantial::{Context, Error, IntoWorkflows, Preset, RunStatus, Workflow, minutes};

async fn opened() -> Env {
    Env::open(Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap())
        .await
        .unwrap()
}

/// Serves `workflows`, every loop of theirs compressed at each of its turns.
fn every_turn(env: &Env, workflows: impl IntoWorkflows) {
    env.worker(workflows)
        .preset(Preset::Script)
        .set("continue_as_new_after", "0")
        .start()
        .unwrap();
}

async fn done(env: Env) {
    env.check().await.unwrap();
    env.close().await;
}

fn waiter() -> Workflow<String> {
    Workflow::without_input("waiter", |c| async move { c.receive("go").await })
}

#[derive(Default, Serialize, Deserialize)]
struct State {
    turn: u32,
    children: Vec<String>,
}

/// A loop of three turns: `first` at the first, whose chains the state keeps, `last` at the third,
/// which gives the workflow's result.
fn turns<A, B>(
    name: &str,
    first: fn(Context) -> A,
    last: fn(Context, Vec<String>) -> B,
) -> Workflow<Value>
where
    A: Future<Output = substantial::Result<Vec<String>>> + Send + 'static,
    B: Future<Output = substantial::Result<Value>> + Send + 'static,
{
    Workflow::without_input(name, move |c: Context| async move {
        let turn = |c: Context, mut state: State| async move {
            state.turn += 1;
            if state.turn == 1 {
                state.children = first(c).await?;
            }
            Ok(match state.turn {
                3 => ControlFlow::Break(state),
                _ => ControlFlow::Continue(state),
            })
        };
        let state = c.iterate(State::default(), turn).await?;
        last(c, state.children).await
    })
}

fn awaits() -> Workflow<Value> {
    turns(
        "awaits",
        |c| async move { Ok(vec![c.start(&waiter(), ()).await?.chain().to_owned()]) },
        |c, children| async move {
            let child = c.child::<String>(&children[0]).await?;
            let before = child.done();
            let asked = child.clone();
            c.wait_until(move || asked.done()).await?;
            Ok(json!([
                before,
                child.result().await?,
                child.result().await?
            ]))
        },
    )
}

#[tokio::test]
async fn a_later_run_awaits_a_child_of_an_earlier_one() {
    let env = opened().await;
    every_turn(&env, (awaits(), waiter()));
    let run = env.start(&awaits(), ()).id("r").await.unwrap();
    env.settle().await.unwrap();
    let children: Vec<_> = env.runs(waiter()).try_collect().await.unwrap();
    assert_eq!(run.status().await.unwrap(), RunStatus::Suspended);
    let child = env.run(waiter(), &children[0].chain);
    child.send("go", "found").await.unwrap();
    // § one zesc0qve3@6znjz
    assert_eq!(
        run.result().await.unwrap(),
        json!([false, "found", "found"])
    );
    done(env).await;
}

fn cancels() -> Workflow<Value> {
    turns(
        "cancels",
        |c| async move { Ok(vec![c.start(&waiter(), ()).await?.chain().to_owned()]) },
        |c, children| async move {
            let child = c.child::<String>(&children[0]).await?;
            child.cancel("no longer needed").await?;
            match child.result().await {
                Err(Error::RunFailed { status, error, .. }) => {
                    Ok(json!([status.to_string(), error.message]))
                }
                other => Err(Error::fail("Unexpected", format!("{other:?}"))),
            }
        },
    )
}

#[tokio::test]
async fn a_later_run_cancels_a_child_of_an_earlier_one() {
    let env = opened().await;
    every_turn(&env, (cancels(), waiter()));
    let run = env.start(&cancels(), ()).await.unwrap();
    let ended = run.result().await.unwrap();
    // § one zesc0qve3@y5420
    assert_eq!(ended, json!(["cancelled", "no longer needed"]));
    done(env).await;
}

#[derive(Serialize, Deserialize)]
struct Number {
    n: i32,
}

fn quick() -> Workflow<i32> {
    Workflow::new("quick", |_, Number { n }: Number| async move {
        match n {
            0.. => Ok(n),
            _ => Err(Error::fail("Negative", format!("{n} is negative"))),
        }
    })
}

fn reads() -> Workflow<Value> {
    turns(
        "reads",
        |c| async move {
            let ended = c.start(&quick(), Number { n: 7 }).await?;
            let failed = c.start(&quick(), Number { n: -7 }).await?;
            let chains = vec![ended.chain().to_owned(), failed.chain().to_owned()];
            // Their ends are consumed here, by the run that started them.
            c.wait_until(move || ended.done() && failed.done()).await?;
            Ok(chains)
        },
        |c, children| async move {
            let ended = c.child::<i32>(&children[0]).await?;
            let failed = c.child::<i32>(&children[1]).await?;
            let done = [ended.done(), failed.done()];
            c.receive::<Value>("go").await?;
            match failed.result().await {
                Err(Error::RunFailed { error, .. }) => {
                    Ok(json!([done, ended.result().await?, error.kind]))
                }
                other => Err(Error::fail("Unexpected", format!("{other:?}"))),
            }
        },
    )
}

#[tokio::test]
async fn a_later_run_reads_the_end_that_an_earlier_one_consumed() {
    let env = opened().await;
    every_turn(&env, (reads(), quick()));
    let run = env.start(&reads(), ()).id("r").await.unwrap();
    env.settle().await.unwrap();
    let history = run.history().await.unwrap();
    let kinds: Vec<&str> = history.iter().map(|e| e.kind.as_str()).collect();
    // One read each, recorded, so that the replay after the message reads none.
    // § one zesc0qve3.b@4sabf
    assert_eq!(kinds, ["watched", "watched"]);
    run.send("go", ()).await.unwrap();
    assert_eq!(
        run.result().await.unwrap(),
        json!([[true, true], 7, "Negative"])
    );
    done(env).await;
}

#[derive(Serialize, Deserialize)]
struct Asked {
    chain: String,
}

#[derive(Serialize, Deserialize)]
struct Turn {
    turn: u32,
}

/// Its first run ends with a message consumed that nothing read.
fn later() -> Workflow<String> {
    Workflow::new("later", |c: Context, input: Turn| async move {
        if input.turn == 0 {
            c.receive::<Value>("go").await?;
            return Err(c.continue_as_new(Turn { turn: 1 }).await);
        }
        c.receive("word").timeout(minutes(1)).await
    })
}

#[tokio::test]
async fn a_message_no_run_read_goes_to_the_next() {
    let env = opened().await;
    let run = env.start(later(), Turn { turn: 0 }).await.unwrap();
    run.send("word", "kept").await.unwrap();
    run.send("go", ()).await.unwrap();
    let worker = env.worker(later()).preset(Preset::Script);
    worker.start().unwrap();
    env.settle().await.unwrap();
    // § one er426j04s.b@ckb8q
    assert_eq!(run.result().await.unwrap(), "kept");
    done(env).await;
}

fn asks() -> Workflow<String> {
    Workflow::new("asks", |c: Context, input: Asked| async move {
        match c.child::<Value>(&input.chain).await {
            Err(e @ Error::RunNotFound { .. }) => Ok(e.to_string()),
            other => Err(Error::fail("Unexpected", format!("{:?}", other.err()))),
        }
    })
}

#[tokio::test]
async fn a_chain_that_is_no_child_has_no_handle() {
    let env = opened().await;
    env.worker((asks(), waiter()))
        .preset(Preset::Script)
        .start()
        .unwrap();
    env.start(&waiter(), ()).id("stranger").await.unwrap();
    env.settle().await.unwrap();
    for chain in ["stranger", "nobody"] {
        let input = Asked {
            chain: chain.into(),
        };
        let run = env.start(&asks(), input).await.unwrap();
        // § one zesc0qve3.a@ft820
        assert!(run.result().await.unwrap().contains(chain));
    }
    let stranger = env.run(waiter(), "stranger");
    stranger.send("go", "on").await.unwrap();
    env.settle().await.unwrap();
    done(env).await;
}

#[derive(Serialize, Deserialize)]
struct Twice {
    turn: u32,
    chain: String,
}

/// Its last run asks twice at once for a child whose end the first consumed.
fn twice() -> Workflow<Value> {
    Workflow::new("twice", |c: Context, input: Twice| async move {
        if input.turn == 0 {
            let child = c.start(&quick(), json!({ "n": 7 })).await?;
            child.result().await?;
            let chain = child.chain().to_owned();
            return Err(c.continue_as_new(Twice { turn: 1, chain }).await);
        }
        let ask = || async {
            let lost = c.result::<Value>("nobody").await;
            Ok(matches!(lost, Err(Error::RunNotFound { .. })))
        };
        let child = || c.child::<i32>(&input.chain);
        let (one, two, a, b) = tokio::try_join!(child(), child(), ask(), ask())?;
        let go: String = c.receive("go").await?;
        Ok(json!([
            one.result().await?,
            two.result().await?,
            a && b,
            go
        ]))
    })
}

#[tokio::test]
async fn two_calls_at_once_for_one_chain_are_replayed_alike() {
    let env = opened().await;
    let worker = env.worker((twice(), quick())).preset(Preset::Script);
    worker.start().unwrap();
    let chain = String::new();
    let run = env.start(twice(), Twice { turn: 0, chain }).await.unwrap();
    env.settle().await.unwrap();
    run.send("go", "on").await.unwrap();
    env.settle().await.unwrap();
    let ended = run.result().raise_on_block().await.unwrap();
    assert_eq!(ended, json!([7, 7, true, "on"]));
    done(env).await;
}
