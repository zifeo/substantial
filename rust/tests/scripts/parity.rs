//! A workflow of JavaScript goes on from what the same one in Rust recorded, and records the same.

use std::ops::ControlFlow;

use crate::common::{Flow, javascript, kit};
use serde_json::{Value, json};
use substantial::{Context, Error, Result, Trial, Workflow, minutes, seconds};

/// What the world does once the run waits.
#[derive(Clone, Copy)]
enum Move {
    Advance(u64),
    Send(&'static str, u64),
    Cancel,
}

type Told = Vec<(String, Value)>;

/// The events of a run of `flow` moved by `moves`, each of its states one that `other` accepts.
async fn told(flow: &Workflow<Value>, other: &Workflow<Value>, moves: &[Move]) -> Told {
    let moved = Flow::start(flow, json!({ "n": 21 })).await;
    for next in moves {
        same(&moved, other).await;
        match *next {
            Move::Advance(s) => moved.env.advance(seconds(s)).await.unwrap(),
            Move::Send(name, value) => {
                moved.run.send(name, value).id(name).await.unwrap();
            }
            Move::Cancel => moved.run.cancel("enough").await.unwrap(),
        }
        moved.env.settle().await.unwrap();
    }
    same(&moved, other).await;
    let events = moved.run.history().await.unwrap();
    moved.env.close().await;
    let event = |mut e: substantial::HistoryEvent| {
        // The steps of a script record their arguments, and the error that leaves it names its line.
        if let Value::Object(data) = &mut e.data {
            data.remove("args");
        }
        if let Some(Value::String(m)) = e.data.pointer_mut("/error/message")
            && let Some((_, said)) = m.strip_prefix("flow.js:").and_then(|m| m.split_once(": "))
        {
            *m = said.to_owned();
        }
        (e.kind, e.data)
    };
    events.into_iter().map(event).collect()
}

async fn same(flow: &Flow, other: &Workflow<Value>) {
    let trial = flow.run.try_with(other.clone()).await.unwrap();
    assert!(matches!(trial, Trial::Same), "{trial:?}");
}

async fn check<F, Fut>(native: F, body: &str, moves: &[Move])
where
    F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value>> + Send + 'static,
{
    let native = Workflow::new("flow", native);
    let scripted = javascript(&kit(&Default::default()), body);
    let ours = told(&scripted, &native, moves).await;
    let theirs = told(&native, &scripted, moves).await;
    assert_eq!(ours, theirs, "{body}");
}

async fn double(c: &Context, n: u64) -> Result<u64> {
    c.step(
        "double",
        move || async move { Ok::<_, anyhow::Error>(n * 2) },
    )
    .await
}

#[tokio::test]
async fn steps_and_sleeps() {
    let native = |c: Context, input: Value| async move {
        let n = double(&c, input["n"].as_u64().unwrap()).await?;
        c.sleep(minutes(1)).await?;
        let (a, b) = futures::try_join!(double(&c, n), double(&c, 1))?;
        Ok(json!([a, b]))
    };
    let body = "const n = await c.double(input.n); await c.sleep(minutes(1));
        return Promise.all([c.double(n), c.double(1)])";
    check(native, body, &[Move::Advance(60)]).await;
}

#[tokio::test]
async fn messages_handlers_and_conditions() {
    let native = |c: Context, _: Value| async move {
        let first = c.receive::<Value>("go").await?;
        let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (pushed, asked) = (seen.clone(), seen.clone());
        c.handle("note", move |v: Value| pushed.lock().unwrap().push(v))?;
        let held = c
            .wait_until(move || !asked.lock().unwrap().is_empty())
            .timeout(seconds(30))
            .await?;
        let late = c.wait_until(|| false).timeout(seconds(5)).await?;
        let seen = seen.lock().unwrap().clone();
        Ok(json!([first, held, late, seen]))
    };
    let body = "const first = await c.receive('go'), seen = [];
        c.handle('note', (v) => { seen.push(v) });
        const held = await c.waitUntil(() => seen.length > 0, { timeout: 30 });
        const late = await c.waitUntil(() => false, { timeout: 5 });
        return [first, held, late, seen]";
    let moves = [
        Move::Send("go", 1),
        Move::Advance(2),
        Move::Send("note", 2),
        Move::Advance(5),
    ];
    check(native, body, &moves).await;
}

#[tokio::test]
async fn a_loop_and_what_it_publishes() {
    let native = |c: Context, _: Value| async move {
        let state = c
            .iterate(json!({ "turn": 0 }), |c, state: Value| async move {
                let turn = state["turn"].as_u64().unwrap() + 1;
                c.publish("turn", turn)?;
                double(&c, turn).await?;
                let state = json!({ "turn": turn });
                Ok(match turn {
                    3 => ControlFlow::Break(state),
                    _ => ControlFlow::Continue(state),
                })
            })
            .await?;
        Ok(state)
    };
    let body = "for await (const state of c.iterate({ turn: 0 })) {
          state.turn += 1; c.publish('turn', state.turn); await c.double(state.turn);
          if (state.turn === 3) return state;
        }";
    check(native, body, &[]).await;
}

#[tokio::test]
async fn a_child_and_a_message_to_it() {
    let native = |c: Context, _: Value| async move {
        let asked = crate::common::asked();
        let child = c.start(&asked, json!({})).await?;
        child.send("answer", 5).await?;
        child.result().await
    };
    let body = "const child = await c.start('asked'); await child.send('answer', 5); return child.result()";
    check(native, body, &[]).await;
}

#[tokio::test]
async fn a_failure_and_a_cancel() {
    let native = |_: Context, _: Value| async move { Err(Error::fail("Refused", "not today")) };
    check(native, "throw new Fail('Refused', 'not today')", &[]).await;
    let native = |c: Context, _: Value| async move {
        c.sleep(minutes(5)).await?;
        Ok(json!(null))
    };
    check(
        native,
        "await c.sleep(minutes(5)); return null",
        &[Move::Cancel],
    )
    .await;
}

#[tokio::test]
async fn the_reads_of_the_world() {
    let native = |c: Context, _: Value| async move {
        let at = c.now().await?.timestamp_millis();
        let (n, id) = (c.random().await?, c.uuid().await?);
        Ok(json!([at, n, id, c.patched("fix")?]))
    };
    let body =
        "return [(await c.now()).getTime(), await c.random(), await c.uuid(), c.patched('fix')]";
    check(native, body, &[]).await;
}
