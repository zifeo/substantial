//! Branches that end, or go on, while others do, and what the core refuses of a run, which no try mends.
//! The ports of `python/tests/test_races.py` that the code of this host can write.

use std::ops::ControlFlow;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use futures::future::BoxFuture;
use serde::{Deserialize, Serialize};
use serde_json::json;
use substantial::testing::Env;
use substantial::{Context, Error, Preset, Workflow, minutes, seconds};

async fn env() -> Env {
    Env::open(Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap())
        .await
        .unwrap()
}

/// Takes jobs, and counts the seconds that pass without one.
fn ticking(timeout: Option<Duration>) -> Workflow<Vec<String>> {
    Workflow::without_input("ticking", move |c| async move {
        let (mut jobs, mut ticks) = (Vec::new(), 0);
        while jobs.len() < 3 && ticks < 9 {
            let job = match timeout {
                Some(timeout) => c.receive("job").timeout(timeout),
                None => c.receive("job"),
            };
            tokio::select! {
                biased;
                job = job => jobs.push(job?),
                slept = c.sleep(seconds(1)) => { slept?; ticks += 1 }
            }
        }
        Ok(jobs)
    })
}

#[tokio::test]
async fn a_receive_given_up_takes_no_message() {
    for timeout in [None, Some(minutes(5))] {
        let (env, flow) = (env().await, ticking(timeout));
        env.worker(&flow).preset(Preset::Service).start().unwrap();
        let run = env.start(&flow, ()).await.unwrap();
        env.advance(Duration::from_millis(2_500)).await.unwrap();
        run.send("job", "first").await.unwrap();
        env.settle().await.unwrap();
        env.advance(Duration::from_millis(1_500)).await.unwrap();
        run.send("job", "second").await.unwrap();
        run.send("job", "third").await.unwrap();
        env.advance(seconds(9)).await.unwrap();
        // § one p6tzbmjaq.b@122g1
        assert_eq!(run.result().await.unwrap(), ["first", "second", "third"]);
        env.check().await.unwrap();
        env.close().await;
    }
}

type Log = Arc<Mutex<Vec<String>>>;

fn did(c: &Context, log: &Log, name: &'static str) -> BoxFuture<'static, substantial::Result<()>> {
    let (did, undid) = (log.clone(), log.clone());
    let step = c.step(name, move || {
        did.lock().unwrap().push(name.into());
        async { Ok::<_, Error>(name.to_owned()) }
    });
    let undone = step.undo(move |name: String| {
        undid.lock().unwrap().push(format!("undo {name}"));
        async { Ok::<_, Error>(()) }
    });
    Box::pin(async move { undone.await.map(drop) })
}

/// The branch that failed leaves the saga around both, whose undos reach the steps the inner one ended,
/// though `try_join!` drops it before it ends.
#[tokio::test]
async fn a_saga_undoes_the_steps_of_one_dropped_inside_it() {
    let ran = Log::default();
    let log = ran.clone();
    let flow = Workflow::without_input("nested", move |c: Context| {
        let log = log.clone();
        async move {
            let ended = c.saga(|c| async move {
                did(&c, &log, "outer").await?;
                let (inner, fails) = (c.clone(), c.clone());
                let inner = inner.saga(|c| async move {
                    did(&c, &log, "early").await?;
                    c.sleep(minutes(1)).await?;
                    did(&c, &log, "late").await
                });
                let fails = async {
                    fails.sleep(seconds(1)).await?;
                    Err::<(), _>(Error::fail("Full", "no room"))
                };
                tokio::try_join!(inner, fails)?;
                Ok(())
            });
            Ok(ended.await.is_err())
        }
    });
    let env = env().await;
    env.worker(&flow).preset(Preset::Service).start().unwrap();
    let run = env.start(&flow, ()).await.unwrap();
    env.advance(minutes(2)).await.unwrap();
    assert!(run.result().await.unwrap());
    // § one ctp0q370t.d@nmcpw
    assert_eq!(
        *ran.lock().unwrap(),
        ["outer", "early", "undo early", "undo outer"]
    );
    env.check().await.unwrap();
    env.close().await;
}

#[tokio::test]
async fn a_time_before_1970_has_passed() {
    let flow = Workflow::without_input("early", |c| async move {
        c.sleep_until(DateTime::<Utc>::from_timestamp(-14_182_940, 0).unwrap())
            .await?;
        Ok("awake".to_owned())
    });
    let env = env().await;
    env.worker(&flow).preset(Preset::Script).start().unwrap();
    let run = env.start(&flow, ()).await.unwrap();
    env.settle().await.unwrap();
    assert_eq!(run.result().await.unwrap(), "awake");
    env.close().await;
}

/// `Working` is a JSON object and `Idle` a string, which no compression carries.
#[derive(Serialize, Deserialize)]
enum Stage {
    Working { n: u32 },
    Idle,
}

#[tokio::test]
async fn a_loop_state_that_is_no_object_blocks_a_compression() {
    let flow = Workflow::without_input("staged", |c: Context| async move {
        let turn = |_: Context, stage: Stage| async move {
            Ok(match stage {
                Stage::Working { .. } => ControlFlow::Continue(Stage::Idle),
                Stage::Idle => ControlFlow::Break(Stage::Working { n: 2 }),
            })
        };
        Ok(json!(c.iterate(Stage::Working { n: 1 }, turn).await?))
    });
    let env = env().await;
    let worker = env.worker(&flow).preset(Preset::Script);
    worker.set("continue_as_new_after", "0").start().unwrap();
    let run = env.start(&flow, ()).await.unwrap();
    env.settle().await.unwrap();
    let blocked = run.result().raise_on_block().await.unwrap_err();
    let Error::RunBlocked { error, .. } = blocked else {
        panic!("{blocked:?}");
    };
    // § one hy3f1z5jj.c@fyxx8
    assert_eq!(error.kind, "NotCompressible");
    assert!(error.message.ends_with("not \"Idle\""), "{error}");
    env.close().await;
}

#[tokio::test]
async fn a_run_failed_under_the_name_of_a_step_s_failure_is_read() {
    let flow = Workflow::without_input("failing", |_| async move {
        Err::<(), _>(Error::fail("StepFailed", "by hand"))
    });
    let env = env().await;
    env.worker(&flow).preset(Preset::Script).start().unwrap();
    let run = env.start(&flow, ()).await.unwrap();
    env.settle().await.unwrap();
    let ended = run.result().await.unwrap_err();
    let Error::RunFailed { error, cause, .. } = ended else {
        panic!("{ended:?}");
    };
    assert_eq!(
        (error.kind.as_str(), error.message.as_str()),
        ("StepFailed", "by hand")
    );
    assert!(cause.is_none());
    env.close().await;
}
