//! Heartbeats of step attempts (I-6): an attempt silent past its heartbeat timeout fails with a
//! retryable `StepTimeout`, one that beats goes on.

mod common;
mod shop;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{LONG, script};
use substantial::{Context, Error, Retry, RunStatus, Substantial, Workflow, heartbeat, minutes};

const BEAT: Duration = Duration::from_millis(150);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_body_cannot_outrun_its_timer_by_finishing_in_one_poll() {
    let sub = Substantial::create("memory://one-poll").await.unwrap();
    let busy = Workflow::without_input("busy", |c| async move {
        let mut results = Vec::new();
        for beats in [false, true] {
            let step = c.step("work", move || async move {
                // No yield at which the timer could interrupt the body.
                std::thread::sleep(Duration::from_millis(35));
                if beats {
                    heartbeat()?;
                }
                Ok::<_, Error>("late".to_owned())
            });
            let short = Duration::from_millis(10);
            let step = if beats {
                step.heartbeat_timeout(short).timeout(LONG)
            } else {
                step.timeout(short)
            };
            results.push(match step.await {
                Err(Error::StepFailed { cause, .. }) if cause.retryable => {
                    format!("{}: {}", cause.kind, cause.message)
                }
                other => format!("{other:?}"),
            });
        }
        Ok(results)
    });
    let worker = script(&sub, &busy).start().unwrap();
    let run = sub.start(&busy, ()).await.unwrap();
    let results = run.result().timeout(LONG).await.unwrap();
    worker.shutdown().await.unwrap();
    assert_eq!(
        results,
        [
            "StepTimeout: attempt past 10ms",
            "StepTimeout: no heartbeat within 10ms"
        ]
    );
}

/// A step that runs 500 ms, beating every 50 ms when `beats`: `ok`, or its cause's type and
/// message.
async fn working(
    c: &Context,
    name: &str,
    beats: bool,
    own: Option<Duration>,
) -> Result<String, Error> {
    let step = c.step(name, move || async move {
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            if beats {
                heartbeat()?;
            }
        }
        Ok::<_, Error>(())
    });
    let step = match own {
        Some(t) => step.heartbeat_timeout(t),
        None => step,
    };
    match step.timeout(Duration::from_secs(5)).await {
        Ok(()) => Ok("ok".into()),
        Err(Error::StepFailed { cause, .. }) => Ok(format!("{}: {}", cause.kind, cause.message)),
        Err(e) => Err(e),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silent_attempt_fails_and_a_beating_one_goes_on() {
    let sub = Substantial::create("memory://heartbeats").await.unwrap();
    let own = Workflow::without_input("own", |c| async move {
        Ok((
            working(&c, "silent", false, Some(BEAT)).await?,
            working(&c, "beating", true, Some(BEAT)).await?,
            working(&c, "unset", false, None).await?,
        ))
    });
    let inherited = Workflow::without_input("inherited", |c| async move {
        Ok((
            working(&c, "silent", false, None).await?,
            working(&c, "patient", false, Some(Duration::from_secs(2))).await?,
        ))
    })
    .with_heartbeat_timeout(BEAT);
    let worker = script(&sub, (own.clone(), inherited.clone()))
        .start()
        .unwrap();
    let silent = "StepTimeout: no heartbeat within 150ms".to_owned();
    let ended = sub
        .start(&own, ())
        .await
        .unwrap()
        .result()
        .timeout(LONG)
        .await;
    // § vvp37rp40@xej4p
    assert_eq!(ended.unwrap(), (silent.clone(), "ok".into(), "ok".into()));
    let ended = sub
        .start(&inherited, ())
        .await
        .unwrap()
        .result()
        .timeout(LONG)
        .await;
    assert_eq!(ended.unwrap(), (silent, "ok".into()));
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_silent_attempt_is_retried_and_an_undo_has_its_steps_heartbeat() {
    let sub = Substantial::create("memory://heartbeats-retried")
        .await
        .unwrap();
    let attempts = Arc::new(AtomicU32::new(0));
    let counted = attempts.clone();
    let retried = Workflow::without_input("retried", move |c| {
        let counted = counted.clone();
        async move {
            let step = c.step("flaky", move || {
                let n = counted.fetch_add(1, Ordering::SeqCst);
                async move {
                    for _ in 0..10 {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        if n > 0 {
                            heartbeat()?;
                        }
                    }
                    Ok::<_, Error>(n)
                }
            });
            let retry = Retry {
                max_attempts: 2,
                initial: Duration::from_millis(10),
                max: Duration::from_millis(10),
                multiplier: 1.0,
                deadline: None,
            };
            step.retry(retry).heartbeat_timeout(BEAT).await
        }
    });
    let undone = Workflow::without_input("undone", |c| async move {
        c.step("charge", || async { Ok::<_, Error>(1) })
            .heartbeat_timeout(BEAT)
            .undo(|_: u32| async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                Ok::<_, Error>(())
            })
            .await?;
        match c.rollback("refused").await {
            Error::UndoFailed { step, error } => Ok(format!("{step}: {}", error.message)),
            other => Err(other),
        }
    });
    let worker = script(&sub, (retried.clone(), undone.clone()))
        .start()
        .unwrap();
    let ended = sub
        .start(&retried, ())
        .await
        .unwrap()
        .result()
        .timeout(LONG)
        .await;
    assert_eq!(ended.unwrap(), 1, "the second attempt beat");
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let ended = sub
        .start(&undone, ())
        .await
        .unwrap()
        .result()
        .timeout(LONG)
        .await;
    // § vvp37rp40.b@wtqza
    let ended = ended.unwrap();
    assert!(ended.starts_with("charge.undo: "), "{ended}");
    assert!(ended.contains("no heartbeat within 150ms"), "{ended}");
    worker.shutdown().await.unwrap();
}

#[derive(serde::Deserialize)]
struct Beating {
    timeout_ms: u64,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocking_step_learns_at_its_heartbeat_that_it_was_abandoned() {
    let sub = Substantial::create("memory://heartbeats-abandoned")
        .await
        .unwrap();
    let started = Arc::new(tokio::sync::Semaphore::new(0));
    let beats = Arc::new(Mutex::new(Vec::new()));
    let (s, b) = (started.clone(), beats.clone());
    let beating = Workflow::new("beating", move |c: Context, input: Beating| {
        let (s, b) = (s.clone(), b.clone());
        async move {
            let once = Retry {
                max_attempts: 1,
                initial: Duration::from_millis(10),
                max: Duration::from_millis(10),
                multiplier: 1.0,
                deadline: None,
            };
            c.step_blocking("beat", move || {
                s.add_permits(1);
                // Beats until told the attempt was abandoned, LONG at most.
                for _ in 0..LONG.as_millis() / 10 {
                    std::thread::sleep(Duration::from_millis(10));
                    if let Err(e) = heartbeat() {
                        b.lock().unwrap().push(format!("{e:?}: {e}"));
                        return Err(e);
                    }
                }
                Ok(())
            })
            .timeout(Duration::from_millis(input.timeout_ms))
            .retry(once)
            .await
        }
    });
    let worker = script(&sub, &beating).start().unwrap();
    let abandoned = "Abandoned: the step attempt was abandoned";
    let cancelled = sub
        .start(
            &beating,
            serde_json::json!({ "timeout_ms": LONG.as_millis() }),
        )
        .await
        .unwrap();
    started.acquire().await.unwrap().forget();
    cancelled.cancel("stop").await.unwrap();
    common::eventually("the thread sees the cancel", async || {
        !beats.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(*beats.lock().unwrap(), [abandoned]);
    let ended = cancelled.result().timeout(LONG).await;
    assert!(
        matches!(
            &ended,
            Err(Error::RunFailed {
                status: RunStatus::Cancelled,
                ..
            })
        ),
        "{ended:?}"
    );
    beats.lock().unwrap().clear();
    let late = sub
        .start(&beating, serde_json::json!({ "timeout_ms": 200 }))
        .await
        .unwrap();
    let ended = late.result().timeout(LONG).await;
    match &ended {
        Err(Error::RunFailed {
            cause: Some(cause), ..
        }) => {
            assert_eq!(cause.kind, "StepTimeout", "{ended:?}");
        }
        other => panic!("{other:?}"),
    }
    common::eventually("the thread sees its timeout", async || {
        !beats.lock().unwrap().is_empty()
    })
    .await;
    assert_eq!(*beats.lock().unwrap(), [abandoned]);
    worker.shutdown().await.unwrap();
}

#[test]
fn a_heartbeat_outside_a_step_panics() {
    // § vvp37rp40.a@s1h9x
    assert!(std::panic::catch_unwind(heartbeat).is_err());
}

#[tokio::test]
async fn a_heartbeat_uses_the_same_rounded_milliseconds_as_a_timeout() {
    let env = shop::env().await;
    let flow = Workflow::without_input("rounded", |c| async move {
        let beat = || async { heartbeat() };
        let small = c
            .step("small", beat)
            .heartbeat_timeout(Duration::from_nanos(499))
            .await;
        assert!(matches!(small, Err(Error::InvalidArgument(_))));
        c.step("rounded", beat)
            .heartbeat_timeout(Duration::from_nanos(999_999))
            .await
    });
    let worker = shop::service(&env, &flow);
    env.start(&flow, ()).await.unwrap().result().await.unwrap();
    worker.shutdown().await.unwrap();
    shop::done(env).await;
}

#[test]
fn a_workflow_checks_and_stores_its_timeouts_in_whole_milliseconds() {
    let flow = || Workflow::without_input("rounded", |_| async { Ok(()) });
    let small = Duration::from_nanos(499);
    assert!(std::panic::catch_unwind(|| flow().with_step_timeout(small)).is_err());
    assert!(std::panic::catch_unwind(|| flow().with_heartbeat_timeout(small)).is_err());
    let rounded = Duration::from_nanos(999_999);
    let workflow = flow()
        .with_step_timeout(rounded)
        .with_heartbeat_timeout(rounded);
    assert_eq!(workflow.step_timeout(), Some(Duration::from_millis(1)));
    assert_eq!(workflow.heartbeat_timeout(), Some(Duration::from_millis(1)));
}

#[tokio::test]
async fn a_held_attempt_is_silent_past_its_heartbeat_timeout() {
    let env = shop::env().await;
    let flow = Workflow::without_input("held", |c| async move {
        let step = c.step("export", || async { Ok::<_, Error>(()) });
        match step
            .timeout(minutes(10))
            .heartbeat_timeout(minutes(1))
            .await
        {
            Ok(()) => Ok("ok".to_owned()),
            Err(Error::StepFailed { cause, .. }) => Ok(cause.kind),
            Err(e) => Err(e),
        }
    });
    let worker = shop::service(&env, &flow);
    let hold = env.hold("export");
    let run = env.start(&flow, ()).await.unwrap();
    env.advance(minutes(1) - Duration::from_millis(1))
        .await
        .unwrap();
    assert_eq!(hold.held(), 1, "still within its heartbeat timeout");
    env.advance(Duration::from_millis(1)).await.unwrap();
    assert_eq!(hold.held(), 0);
    assert_eq!(run.result().await.unwrap(), "StepTimeout");
    worker.shutdown().await.unwrap();
    shop::done(env).await;
}
