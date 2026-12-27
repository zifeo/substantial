//! What a `result` wait tells of a run blocked by an error of its code.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::{LONG, blocked, namespaces, script};
use substantial::__internal as internal;
use substantial::{Context, Error, Workflow};

const SOON: Duration = Duration::from_millis(50);

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_result_tells_of_a_blocked_run() {
    for ns in namespaces() {
        let fixed = Arc::new(AtomicBool::new(false));
        let state = fixed.clone();
        let buggy = Workflow::without_input("buggy", move |_: Context| {
            let fixed = state.load(Ordering::SeqCst);
            async move {
                match fixed {
                    true => Ok("fixed".to_owned()),
                    false => Err(anyhow::anyhow!("a bug").into()),
                }
            }
        });
        let sub = internal::create(ns.store).await.unwrap();
        let run = sub.start(&buggy, ()).await.unwrap();
        let early = run.result().timeout(SOON).await;
        assert!(
            matches!(early, Err(Error::WaitTimeout { blocked: None })),
            "{}: {early:?}",
            ns.name
        );
        // § hzew2nw4v.a@pk0z8
        let waiting = tokio::spawn(run.result().raise_on_block().into_future());
        let worker = script(&sub, buggy.clone()).start().unwrap();
        // Well under the 20 s a listing is held: the block itself wakes the wait.
        let told = tokio::time::timeout(Duration::from_secs(10), waiting).await;
        match told.expect("told of the block").unwrap() {
            Err(
                e @ Error::RunBlocked {
                    run: _,
                    error: _,
                    retry_at: _,
                },
            ) => {
                let shown = e.to_string();
                assert!(
                    shown.contains("blocked: Error: a bug; tried again at 2"),
                    "{shown}"
                );
            }
            other => panic!("{}: {other:?}", ns.name),
        }
        blocked(&sub, &buggy, run.chain()).await;
        worker.shutdown().await.unwrap();
        // Blocked already, and no worker left.
        let again = run.result().raise_on_block().await;
        assert!(
            matches!(again, Err(Error::RunBlocked { .. })),
            "{}: {again:?}",
            ns.name
        );
        // § end hzew2nw4v.a
        // § hzew2nw4v.b@fazjg
        let mut late = run.result().timeout(Duration::from_secs(1)).await;
        if matches!(late, Err(Error::WaitTimeout { blocked: None })) {
            // Shorter than its first read, on a store under load, a wait tells nothing of the run.
            late = run.result().timeout(Duration::from_secs(10)).await;
        }
        match late {
            Err(e @ Error::WaitTimeout { blocked: Some(_) }) => {
                let shown = e.to_string();
                assert!(
                    shown.ends_with("the run is blocked, Error: a bug"),
                    "{shown}"
                );
            }
            other => panic!("{}: {other:?}", ns.name),
        }
        // § end hzew2nw4v.b
        // Without the option the wait goes on through the block, to the end a fix brings.
        fixed.store(true, Ordering::SeqCst);
        let worker = script(&sub, buggy.clone()).start().unwrap();
        assert_eq!(run.result().timeout(LONG).await.unwrap(), "fixed");
        let next = sub.start(&buggy, ()).await.unwrap();
        let ended = next.result().raise_on_block().timeout(LONG).await;
        assert_eq!(ended.unwrap(), "fixed");
        worker.shutdown().await.unwrap();
    }
}

#[cfg(feature = "testing")]
#[tokio::test]
async fn a_test_environment_tells_of_a_blocked_run() {
    use chrono::TimeZone;
    let buggy = Workflow::without_input("buggy", |_: Context| async move {
        Err::<(), Error>(anyhow::anyhow!("a bug").into())
    });
    let now = chrono::Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap();
    let env = substantial::testing::Env::open(now).await.unwrap();
    let run = env.start(&buggy, ()).await.unwrap();
    let worker = (env.worker(buggy).preset(substantial::Preset::Script))
        .start()
        .unwrap();
    let told = run.result().raise_on_block().await;
    assert!(matches!(told, Err(Error::RunBlocked { .. })), "{told:?}");
    let late = run.result().timeout(Duration::from_secs(1)).await;
    assert!(
        matches!(late, Err(Error::WaitTimeout { blocked: Some(_) })),
        "{late:?}"
    );
    worker.shutdown().await.unwrap();
    env.close().await;
}
