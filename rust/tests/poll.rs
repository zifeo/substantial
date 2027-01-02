//! `c.poll`: a step tried again until it returns a value or its timeout passes, whose answer alone
//! is recorded. The ports of `python/tests/test_poll.py`, under the same names.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, TimeZone, Utc};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::json;
use substantial::testing::Env;
use substantial::{Context, Error, Preset, Retry, Run, Workflow, hours, minutes, seconds};

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap()
}

async fn done(env: Env) {
    env.check().await.unwrap();
    env.close().await;
}

type Pokes = Arc<AtomicU64>;

fn pokes(p: &Pokes) -> u64 {
    p.load(Ordering::SeqCst)
}

#[derive(Deserialize)]
struct Input {
    n: u64,
    every: u64,
    timeout: Option<u64>,
}

/// Polls `check`, ready from its `n`th poke; without `timeout`, the poll is missing it.
fn poller(pokes: &Pokes) -> Workflow<Option<String>> {
    let pokes = pokes.clone();
    Workflow::new("poller", move |c: Context, input: Input| {
        let pokes = pokes.clone();
        async move {
            let n = input.n;
            let poll = c
                .poll("check", move || {
                    let pokes = pokes.clone();
                    async move {
                        let poked = pokes.fetch_add(1, Ordering::SeqCst) + 1;
                        Ok::<_, Error>((poked >= n).then(|| "ready".to_owned()))
                    }
                })
                .every(minutes(input.every));
            match input.timeout {
                Some(t) => poll.timeout(minutes(t)).await,
                None => poll.await,
            }
        }
    })
}

/// The events of `check`, each by its kind and its occurrence.
async fn checks<O: DeserializeOwned + Send + 'static>(run: &Run<O>) -> Vec<String> {
    let history = run.history().await.unwrap();
    (history.iter())
        .filter(|e| e.data["name"] == "check")
        .map(|e| format!("{} {}", e.kind, e.data["occurrence"]))
        .collect()
}

#[tokio::test]
async fn poll_returns_the_first_value_that_is_not_none() {
    let env = Env::open(t0()).await.unwrap();
    let p = Pokes::default();
    let wf = poller(&p);
    let worker = env.worker(&wf).preset(Preset::Service).start().unwrap();
    let input = json!({"n": 3, "every": 1, "timeout": 10});
    let run = env.start(&wf, input).await.unwrap();
    env.advance(minutes(2)).await.unwrap();
    assert_eq!(run.result().await.unwrap().as_deref(), Some("ready"));
    assert_eq!(pokes(&p), 3);
    assert_eq!(checks(&run).await, ["poll 0", "step 0"]);
    worker.shutdown().await.unwrap();
    done(env).await;
}

#[tokio::test]
async fn poll_returns_none_once_its_timeout_passed() {
    let env = Env::open(t0()).await.unwrap();
    let p = Pokes::default();
    let wf = poller(&p);
    let worker = env.worker(&wf).preset(Preset::Service).start().unwrap();
    let input = json!({"n": 100, "every": 3, "timeout": 10});
    let run = env.start(&wf, input).await.unwrap();
    env.advance(minutes(9)).await.unwrap();
    assert_eq!(pokes(&p), 4);
    env.advance(minutes(1)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), None);
    // At 0, 3, 6 and 9 minutes, and at 10, the sleep bounded by the time left.
    assert_eq!(pokes(&p), 5);
    worker.shutdown().await.unwrap();
    done(env).await;
}

#[tokio::test]
async fn an_empty_try_leaves_no_trace() {
    let env = Env::open(t0()).await.unwrap();
    let p = Pokes::default();
    let wf = poller(&p);
    let worker = env.worker(&wf).preset(Preset::Service).start().unwrap();
    let input = json!({"n": 1000, "every": 1, "timeout": 10_000});
    let run = env.start(&wf, input).await.unwrap();
    env.advance(minutes(1)).await.unwrap();
    let before = run.history().await.unwrap().len();
    let seen = run.changes(None).await.unwrap().cursor;
    env.advance(minutes(500)).await.unwrap();
    assert_eq!(pokes(&p), 502);
    assert_eq!(run.history().await.unwrap().len(), before);
    let since = run.changes(Some(&seen)).await.unwrap();
    assert!(since.items.is_empty());
    worker.shutdown().await.unwrap();
    done(env).await;
}

/// Gives a poll up after 150 s, then sleeps an hour.
#[tokio::test]
async fn a_poll_given_up_tries_no_more() {
    let env = Env::open(t0()).await.unwrap();
    let p = Pokes::default();
    let tried = p.clone();
    let wf = Workflow::without_input("loser", move |c: Context| {
        let p = tried.clone();
        async move {
            let check = move || {
                p.fetch_add(1, Ordering::SeqCst);
                async { Ok::<_, Error>(None::<u64>) }
            };
            let poll = c.poll("check", check).every(minutes(1)).timeout(hours(9));
            tokio::select! {
                biased;
                _ = poll.into_future() => unreachable!("nothing answers it"),
                slept = c.sleep(seconds(150)) => slept?,
            }
            c.sleep(hours(1)).await
        }
    });
    let worker = env.worker(&wf).preset(Preset::Service).start().unwrap();
    let run = env.start(&wf, ()).await.unwrap();
    env.advance(hours(2)).await.unwrap();
    run.result().await.unwrap();
    assert_eq!(pokes(&p), 3);
    worker.shutdown().await.unwrap();
    done(env).await;
}

/// What the host made of `c.poll` when each try was recorded, under the name of `poller`.
fn before(pokes: &Pokes) -> Workflow<Option<String>> {
    let pokes = pokes.clone();
    Workflow::new("poller", move |c: Context, input: Input| {
        let pokes = pokes.clone();
        async move {
            let deadline = c.now().await? + minutes(input.timeout.unwrap());
            loop {
                let pokes = pokes.clone();
                let check = move || {
                    let ready = pokes.fetch_add(1, Ordering::SeqCst) + 1 >= input.n;
                    async move { Ok::<_, Error>(ready.then(|| "ready".to_owned())) }
                };
                let value = c.step("check", check).await?;
                let left = (deadline - c.now().await?).to_std().unwrap_or_default();
                if value.is_some() || left.is_zero() {
                    return Ok(value);
                }
                c.sleep(minutes(input.every).min(left)).await?;
            }
        }
    })
}

#[tokio::test]
async fn a_poll_recorded_before_ends_as_it_began() {
    let env = Env::open(t0()).await.unwrap();
    let p = Pokes::default();
    let (old, new) = (before(&p), poller(&p));
    let worker = env.worker(&old).preset(Preset::Service).start().unwrap();
    let input = json!({"n": 5, "every": 1, "timeout": 10});
    let run = env.start(&old, input).await.unwrap();
    env.advance(seconds(150)).await.unwrap();
    worker.shutdown().await.unwrap();
    let worker = env.worker(&new).preset(Preset::Service).start().unwrap();
    env.advance(minutes(2)).await.unwrap();
    assert_eq!(run.result().await.unwrap().as_deref(), Some("ready"));
    assert_eq!(pokes(&p), 5);
    let steps = ["step 0", "step 1", "step 2", "step 3", "step 4"];
    assert_eq!(checks(&run).await, steps);
    worker.shutdown().await.unwrap();
    done(env).await;
}

#[tokio::test]
async fn a_recorded_poke_never_runs_again() {
    let env = Env::open(t0()).await.unwrap();
    let p = Pokes::default();
    let wf = poller(&p);
    let worker = env
        .worker(&wf)
        .preset(Preset::Service)
        .set("continue_as_new_after", "0")
        .start()
        .unwrap();
    let input = json!({"n": 2, "every": 1, "timeout": 10});
    let run = env.start(&wf, input).await.unwrap();
    env.advance(minutes(1)).await.unwrap();
    assert_eq!(run.result().await.unwrap().as_deref(), Some("ready"));
    assert_eq!(pokes(&p), 2);
    worker.shutdown().await.unwrap();
    done(env).await;
}

fn flaky(pokes: &Pokes) -> Workflow<Option<u64>> {
    let pokes = pokes.clone();
    Workflow::without_input("flaky", move |c| {
        let pokes = pokes.clone();
        async move {
            let retry = Retry {
                max_attempts: 2,
                initial: seconds(1),
                max: seconds(1),
                multiplier: 1.0,
                deadline: None,
            };
            c.poll("check", move || {
                let pokes = pokes.clone();
                async move {
                    let poked = pokes.fetch_add(1, Ordering::SeqCst) + 1;
                    if poked == 1 {
                        return Err(std::io::Error::other("provider down"));
                    }
                    Ok(Some(poked))
                }
            })
            .every(minutes(1))
            .timeout(minutes(5))
            .retry(retry)
            .await
        }
    })
}

#[tokio::test]
async fn each_poke_retries_as_its_step_says() {
    let env = Env::open(t0()).await.unwrap();
    let p = Pokes::default();
    let wf = flaky(&p);
    let worker = env.worker(&wf).preset(Preset::Service).start().unwrap();
    let run = env.start(&wf, ()).await.unwrap();
    env.advance(seconds(1)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), Some(2));
    assert_eq!(checks(&run).await, ["poll 0", "step_retry 0", "step 0"]);
    worker.shutdown().await.unwrap();
    done(env).await;
}

/// A zero `every`, and a missing `timeout`: a `Duration` is never negative.
#[tokio::test]
async fn poll_checks_every_and_timeout() {
    let cases = [
        (
            json!({"n": 1, "every": 0, "timeout": 10}),
            "every is a positive duration",
        ),
        (json!({"n": 1, "every": 1}), "timeout is a duration"),
    ];
    for (input, message) in cases {
        let env = Env::open(t0()).await.unwrap();
        let wf = poller(&Pokes::default());
        let worker = env.worker(&wf).preset(Preset::Service).start().unwrap();
        let run = env.start(&wf, input).await.unwrap();
        let blocked = run.result().await;
        assert!(
            matches!(&blocked, Err(Error::Stuck(m)) if m.contains("blocked by InvalidArgument") && m.contains(message)),
            "{blocked:?}"
        );
        worker.shutdown().await.unwrap();
        done(env).await;
    }
}

#[substantial::step]
async fn poked(n: u64) -> Result<Option<u64>, std::io::Error> {
    Ok((n == 2).then_some(n))
}

#[tokio::test]
async fn poll_step_polls_a_declared_step_and_takes_no_retry() {
    let polls = Workflow::new("polls", |c: Context, input: serde_json::Value| async move {
        let tries = AtomicU64::new(0);
        let poll = c.poll_step(move || poked(tries.fetch_add(1, Ordering::SeqCst)));
        let poll = poll.every(minutes(1)).timeout(minutes(5));
        let retry = Retry {
            max_attempts: 2,
            initial: seconds(1),
            max: seconds(1),
            multiplier: 1.0,
            deadline: None,
        };
        match input["retried"] == true {
            true => poll.retry(retry).await,
            false => poll.await,
        }
    });
    let env = Env::open(t0()).await.unwrap();
    env.worker(&polls).preset(Preset::Script).start().unwrap();
    let run = env.start(&polls, json!({})).await.unwrap();
    env.advance(minutes(2)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), Some(2));
    let tried = run.history().await.unwrap().into_iter();
    assert_eq!(tried.filter(|e| e.data["name"] == "poked").count(), 3);
    let refused = env.start(&polls, json!({ "retried": true })).await.unwrap();
    env.settle().await.unwrap();
    match refused.result().raise_on_block().await {
        Err(Error::RunBlocked { error, .. }) => assert_eq!(error.kind, "InvalidArgument"),
        other => panic!("{other:?}"),
    }
    done(env).await;
}
