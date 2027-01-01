//! An error of the code that is no end blocks its run: what its steps did is recorded, the run reads blocked
//! with its error, and it goes on once code that runs it is deployed (I-20). The ports of
//! `python/tests/test_blocking.py`, under the same names.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, TimeZone, Utc};
use futures::TryStreamExt;
use prost::Message;
use serde::Deserialize;
use serde_json::json;
use substantial::__internal::layout;
use substantial::observe::Blocked;
use substantial::testing::Env;
use substantial::{
    Context, Error, Observed, Preset, RunInfo, RunStatus, WaitingOn, Workflow, seconds,
};

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap()
}

#[derive(Deserialize)]
struct N {
    n: i64,
}

fn doubling(fixed: bool, doubled: &Arc<Mutex<Vec<i64>>>) -> Workflow<i64> {
    let doubled = doubled.clone();
    Workflow::new("doubling", move |c: Context, N { n }: N| {
        let doubled = doubled.clone();
        async move {
            let x = c
                .step("double", move || {
                    doubled.lock().unwrap().push(n);
                    async move { Ok::<_, Error>(n * 2) }
                })
                .await?;
            if !fixed {
                return Err(anyhow::anyhow!("bug at {x}").into());
            }
            Ok(x)
        }
    })
}

async fn listed<O>(env: &Env, workflow: &Workflow<O>) -> Vec<RunInfo> {
    env.runs(workflow).try_collect().await.unwrap()
}

#[tokio::test]
async fn an_error_of_the_code_blocks_the_run_until_a_fix() {
    let doubled = Arc::new(Mutex::new(Vec::new()));
    let told = Arc::new(Mutex::new(Vec::new()));
    let ends = Arc::new(Mutex::new(Vec::new()));
    let (seen, ended) = (told.clone(), ends.clone());
    let env = Env::open(t0())
        .observe(move |e| match e {
            Observed::Blocked(b) => seen.lock().unwrap().push(b.clone()),
            Observed::Replay(r) => ended.lock().unwrap().push(r.end),
            _ => {}
        })
        .await
        .unwrap();
    let broken = doubling(false, &doubled);
    let worker = env.worker(&broken).preset(Preset::Script).start().unwrap();
    let run = env.start(&broken, json!({"n": 2})).id("d").await.unwrap();
    env.settle().await.unwrap();
    // § hzew2nw4v@epst4
    assert_eq!(run.status().await.unwrap(), RunStatus::Blocked);
    let [info] = <[RunInfo; 1]>::try_from(listed(&env, &broken).await).unwrap();
    assert_eq!(info.waiting_on, WaitingOn::Blocked);
    let error = info.error.unwrap();
    assert_eq!(
        (error.kind.as_str(), error.message.as_str()),
        ("Error", "bug at 4")
    );
    assert_eq!(info.due_at, Some(env.now() + seconds(1)));
    // § end hzew2nw4v
    let history = run.history().await.unwrap();
    // § esrj9sk56.f@095v0
    let kinds: Vec<_> = history.iter().map(|e| e.kind.as_str()).collect();
    assert_eq!(kinds, ["step"], "recorded before the block");
    // § end esrj9sk56.f
    let blocked = told.lock().unwrap().clone();
    assert_eq!(
        blocked,
        [Blocked {
            workflow: "doubling".into(),
            run: "d".into(),
            error,
        }]
    );
    // § yp7fv5sa7@y0fpj
    assert_eq!(*ends.lock().unwrap(), ["blocked"]);
    env.advance(seconds(1)).await.unwrap();
    let [info] = <[RunInfo; 1]>::try_from(listed(&env, &broken).await).unwrap();
    assert_eq!(
        info.due_at,
        Some(env.now() + seconds(2)),
        "the backoff doubles"
    );
    worker.shutdown().await.unwrap();
    assert_eq!(env.__keys("queues/doubling/blocked/").len(), 1);
    let fixed = doubling(true, &doubled);
    let worker = env.worker(&fixed).preset(Preset::Script).start().unwrap();
    env.advance(seconds(2)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), 4);
    // § s8czpwhjh@09sk1
    let (_, head) = env
        .__objects()
        .into_iter()
        .find(|(k, _)| k == "runs/d")
        .expect("a head");
    let head = match layout::Run::decode(head.as_slice()).unwrap().kind {
        Some(layout::run::Kind::Head(head)) => head,
        other => panic!("runs/d: {other:?}"),
    };
    assert_eq!(head.blocked, None, "the fix cleared the head's block");
    assert_eq!(env.__keys("queues/doubling/blocked/"), Vec::<String>::new());
    // § end s8czpwhjh
    worker.shutdown().await.unwrap();
    let doubled = doubled.lock().unwrap().clone();
    assert_eq!(
        doubled,
        [2],
        "the step before the bug runs once, whatever the tries"
    );
    let kinds: Vec<String> = (run.history().await.unwrap().into_iter())
        .map(|e| e.kind)
        .collect();
    assert_eq!(kinds, ["step", "completed"]);
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    env.close().await;
}

/// Steps then waits for `go`, or, changed, waits for `go` then steps: the same name and no
/// version.
fn waiting(first: bool) -> Workflow<i64> {
    Workflow::without_input("waiting", move |c| async move {
        let one = || async { Ok::<_, Error>(1) };
        if first {
            c.step("one", one).await?;
            c.receive::<()>("go").await?;
        } else {
            c.receive::<()>("go").await?;
            c.step("one", one).await?;
        }
        Ok(1)
    })
}

#[tokio::test]
async fn a_divergence_blocks_the_run_until_the_code_is_rolled_back() {
    let env = Env::open(t0()).await.unwrap();
    let worker = env
        .worker(waiting(true))
        .preset(Preset::Script)
        .start()
        .unwrap();
    let run = env.start(waiting(true), ()).await.unwrap();
    env.settle().await.unwrap();
    worker.shutdown().await.unwrap();
    run.send("go", ()).await.unwrap();
    let worker = env
        .worker(waiting(false))
        .preset(Preset::Script)
        .start()
        .unwrap();
    env.settle().await.unwrap();
    assert_eq!(run.status().await.unwrap(), RunStatus::Blocked);
    let [info] = <[RunInfo; 1]>::try_from(listed(&env, &waiting(false)).await).unwrap();
    let error = info.error.unwrap();
    assert_eq!(error.kind, "NonDeterminism", "{error:?}");
    worker.shutdown().await.unwrap();
    let worker = env
        .worker(waiting(true))
        .preset(Preset::Script)
        .start()
        .unwrap();
    env.advance(seconds(1)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), 1);
    worker.shutdown().await.unwrap();
    env.close().await;
}

/// `waiting`, whose code catches what its body raises and fails on purpose, as code that wraps a
/// whole workflow in a handler does.
fn catching(first: bool) -> Workflow<i64> {
    Workflow::without_input("waiting", move |c| async move {
        let one = || async { Ok::<_, Error>(1) };
        let body = async {
            if first {
                c.step("one", one).await?;
                c.receive::<()>("go").await?;
            } else {
                c.receive::<()>("go").await?;
                c.step("one", one).await?;
            }
            Ok::<_, Error>(1)
        };
        match body.await {
            Err(e @ Error::NonDeterminism(_)) => Err(Error::fail("Caught", e.to_string())),
            other => other,
        }
    })
}

#[tokio::test]
async fn a_divergence_the_code_catches_and_fails_on_still_blocks_the_run() {
    let env = Env::open(t0()).await.unwrap();
    let worker = env
        .worker(catching(true))
        .preset(Preset::Script)
        .start()
        .unwrap();
    let run = env.start(catching(true), ()).await.unwrap();
    env.settle().await.unwrap();
    worker.shutdown().await.unwrap();
    run.send("go", ()).await.unwrap();
    let worker = env
        .worker(catching(false))
        .preset(Preset::Script)
        .start()
        .unwrap();
    env.settle().await.unwrap();
    // § rbwstdetg.e@dj41q
    assert_eq!(run.status().await.unwrap(), RunStatus::Blocked);
    let [info] = <[RunInfo; 1]>::try_from(listed(&env, &catching(false)).await).unwrap();
    assert_eq!(info.error.unwrap().kind, "NonDeterminism");
    // § end rbwstdetg.e
    worker.shutdown().await.unwrap();
    let worker = env
        .worker(catching(true))
        .preset(Preset::Script)
        .start()
        .unwrap();
    env.advance(seconds(1)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), 1);
    worker.shutdown().await.unwrap();
    env.close().await;
}

#[tokio::test]
async fn fail_ends_the_run_failed() {
    let env = Env::open(t0()).await.unwrap();
    let refusing = Workflow::without_input("refusing", |_c| async move {
        Err::<(), _>(Error::fail("Refused", "not today"))
    });
    let worker = env
        .worker(&refusing)
        .preset(Preset::Script)
        .start()
        .unwrap();
    let run = env.start(&refusing, ()).await.unwrap();
    // § esrj9sk56.d@p4eez
    let Err(Error::RunFailed { error, .. }) = run.result().await else {
        panic!("a Fail ends the run failed");
    };
    assert_eq!(
        (error.kind.as_str(), error.message.as_str()),
        ("Refused", "not today")
    );
    assert_eq!(run.status().await.unwrap(), RunStatus::Failed);
    // § end esrj9sk56.d
    worker.shutdown().await.unwrap();
    env.close().await;
}

#[tokio::test]
async fn a_result_json_cannot_hold_blocks_the_run() {
    let env = Env::open(t0()).await.unwrap();
    // JSON keys are strings: a map keyed by pairs does not encode.
    let pairs = Workflow::without_input("pairs", |_c| async move {
        Ok(std::collections::BTreeMap::from([((1, 2), 3)]))
    });
    let worker = env.worker(&pairs).preset(Preset::Script).start().unwrap();
    let run = env.start(&pairs, ()).await.unwrap();
    let ended = run.result().await;
    let Err(Error::Stuck(m)) = &ended else {
        panic!("a result JSON cannot hold ended {ended:?}");
    };
    assert!(m.contains("blocked by Json"), "{m}");
    worker.shutdown().await.unwrap();
    env.close().await;
}

#[tokio::test]
async fn a_bug_in_a_saga_undoes_its_steps_once() {
    let undone = Arc::new(Mutex::new(Vec::new()));
    let booking = |catches: bool| {
        let undone = undone.clone();
        Workflow::without_input("booking", move |c: Context| {
            let undone = undone.clone();
            async move {
                let booked = c.saga(|c| async move {
                    let step = c.step("book", || async { Ok::<_, Error>("inn".to_owned()) });
                    step.undo(move |v: String| {
                        undone.lock().unwrap().push(v);
                        async { Ok::<_, Error>(()) }
                    })
                    .await?;
                    Err::<(), _>(Error::InvalidArgument("a bug".into()))
                });
                match booked.await {
                    Err(Error::InvalidArgument(_)) if catches => Ok("undone".to_owned()),
                    other => other.map(|()| "booked".to_owned()),
                }
            }
        })
    };
    let env = Env::open(t0()).await.unwrap();
    let broken = booking(false);
    let worker = env.worker(&broken).preset(Preset::Script).start().unwrap();
    let run = env.start(&broken, ()).await.unwrap();
    for _ in 0..4 {
        env.advance(seconds(10)).await.unwrap();
    }
    assert_eq!(*undone.lock().unwrap(), ["inn"], "whatever the tries");
    worker.shutdown().await.unwrap();
    let fixed = booking(true);
    let worker = env.worker(&fixed).preset(Preset::Script).start().unwrap();
    env.advance(seconds(60)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), "undone");
    assert_eq!(*undone.lock().unwrap(), ["inn"]);
    worker.shutdown().await.unwrap();
    env.close().await;
}

#[tokio::test]
async fn code_that_ends_before_its_history_blocks_the_run() {
    let steps = |count: u32| {
        Workflow::without_input("steps", move |c: Context| async move {
            for i in 0..count {
                c.step(&format!("s{i}"), || async { Ok::<_, Error>(1) })
                    .await?;
            }
            if count == 3 {
                c.receive::<()>("go").await?;
            }
            Ok(count)
        })
    };
    let env = Env::open(t0()).await.unwrap();
    let (long, short) = (steps(3), steps(1));
    let worker = env.worker(&long).preset(Preset::Script).start().unwrap();
    let run = env.start(&long, ()).await.unwrap();
    env.settle().await.unwrap();
    worker.shutdown().await.unwrap();
    run.send("go", ()).await.unwrap();
    let worker = env.worker(&short).preset(Preset::Script).start().unwrap();
    env.settle().await.unwrap();
    // § one rbwstdetg@ep75w
    let [info] = <[RunInfo; 1]>::try_from(listed(&env, &short).await).unwrap();
    assert_eq!(info.error.expect("blocked").kind, "NonDeterminism");
    worker.shutdown().await.unwrap();
    let worker = env.worker(&long).preset(Preset::Script).start().unwrap();
    env.advance(seconds(60)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), 3);
    worker.shutdown().await.unwrap();
    env.close().await;
}
