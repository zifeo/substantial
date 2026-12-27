//! Linger (I-18): a run that keeps its worker's lease and its paused code between wakeups, and a
//! head created with the lease of the worker that takes the run at once.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use common::{Counting, Kind, LONG, Tally, eventually, script};
use prost::Message;
use substantial::__internal::{self as internal, MemoryStore, Store, layout};
use substantial::{Context, Error, RunStatus, Workflow};

/// How often each workflow's code started, by test: a replay starts it again, a resume does not.
struct Starts {
    pipeline: AtomicU32,
    waiter: AtomicU32,
}

fn kid() -> Workflow<u32> {
    Workflow::without_input("kid", |c: Context| async move {
        c.step("k", || async { Ok::<u32, Error>(1) }).await
    })
}

fn pipeline(starts: Arc<Starts>) -> Workflow<u32> {
    Workflow::without_input("pipeline", move |c: Context| {
        starts.pipeline.fetch_add(1, Ordering::SeqCst);
        async move {
            c.step("a", || async { Ok::<(), Error>(()) }).await?;
            let child = c.start(&kid(), ()).id("k1").await?;
            child.result().await
        }
    })
    .with_linger(Duration::from_secs(60))
}

fn waiter(starts: Arc<Starts>, linger: Duration) -> Workflow<String> {
    Workflow::without_input("waiter", move |c: Context| {
        starts.waiter.fetch_add(1, Ordering::SeqCst);
        async move { c.receive::<String>("go").await }
    })
    .with_linger(linger)
}

/// Suspended with a live lease: a head created with its worker's lease reads `running` until
/// its first commit.
async fn lingers(run: &substantial::Run<String>) -> bool {
    run.status().await.unwrap() == RunStatus::Suspended && run.holder().await.unwrap().is_some()
}

fn starts() -> Arc<Starts> {
    Arc::new(Starts {
        pipeline: AtomicU32::new(0),
        waiter: AtomicU32::new(0),
    })
}

fn counted() -> Arc<Counting> {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let name = format!(
        "linger-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let inner: Arc<dyn Store> = Arc::new(MemoryStore::open(&name).unwrap());
    Counting::new(inner, Duration::from_millis(2))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_started_beside_its_worker_reads_no_head_and_resumes_its_parent() {
    let store = counted();
    let sub = internal::create(store.clone()).await.unwrap();
    let starts = starts();
    let worker = script(&sub, (pipeline(starts.clone()), kid()))
        .start()
        .unwrap();
    // A start reserves only while the worker's loop runs, which its first listing shows.
    eventually("the worker lists", async || {
        store.since(0).iter().any(|op| op.kind == Kind::List)
    })
    .await;
    let mark = store.mark();
    let run = sub
        .start(&pipeline(starts.clone()), ())
        .id("p1")
        .await
        .unwrap();
    assert_eq!(run.result().timeout(LONG).await.unwrap(), 1);
    let ops = store.since(mark);
    let heads_read: Vec<_> = ops
        .iter()
        .filter(|op| op.kind == Kind::Get && op.key.starts_with("runs/"))
        .map(|op| op.key.clone())
        .collect();
    // The client's result reads the parent's head once it ends.
    // § one zt6k8eyhy.a@kbb5m, zt6k8eyhy.b@z68te
    assert!(
        heads_read.iter().all(|k| k == "runs/p1"),
        "heads read: {heads_read:?}"
    );
    let writes: Vec<&str> = ops
        .iter()
        .filter(|op| matches!(op.kind, Kind::Put | Kind::Cas))
        .map(|op| op.key.as_str())
        .collect();
    // The start's head and due entry, the parent's rest marker and commit, the child's head and
    // due entry: each waits for the one before.
    let path: Vec<String> = writes
        .iter()
        .take(6)
        .map(|k| k.split('/').take(3).collect::<Vec<_>>().join("/"))
        .collect();
    // § one zt6k8eyhy@txwwf
    assert_eq!(
        path,
        [
            "runs/p1",
            "queues/pipeline/due",
            "queues/pipeline/rest",
            "runs/p1",
            "runs/k1",
            "queues/kid/due"
        ],
        "{writes:?}"
    );
    println!("job: {:?}", Tally::of(&ops));
    // § one nq3jsk76s@4f47m
    assert_eq!(
        starts.pipeline.load(Ordering::SeqCst),
        1,
        "the parent resumed on its child's end, its code started once"
    );
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lingering_run_names_its_holder_and_is_let_go_at_the_end_of_its_linger() {
    let store = counted();
    let sub = internal::create(store.clone()).await.unwrap();
    let starts = starts();
    let linger = Duration::from_secs(2);
    let worker = script(&sub, waiter(starts.clone(), linger))
        .start()
        .unwrap();
    let run = sub
        .start(&waiter(starts.clone(), linger), ())
        .await
        .unwrap();
    eventually("the run lingers", async || lingers(&run).await).await;
    // § one e7ebw8rxp@2xt5y
    assert_eq!(run.holder().await.unwrap(), Some(worker.id()));
    assert_eq!(run.status().await.unwrap(), RunStatus::Suspended);
    // § one nq3jsk76s.b@pr2m5
    eventually("the linger ends", async || {
        run.holder().await.unwrap().is_none()
    })
    .await;
    // Its wakeup now replays it.
    run.send("go", "now").await.unwrap();
    assert_eq!(run.result().timeout(LONG).await.unwrap(), "now");
    assert_eq!(starts.waiter.load(Ordering::SeqCst), 2);
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lingering_run_renews_its_lease_every_half_claim_ttl_then_clears_it() {
    let store = counted();
    let sub = internal::create(store.clone()).await.unwrap();
    let starts = starts();
    let linger = Duration::from_millis(1200);
    let worker = script(&sub, waiter(starts.clone(), linger))
        .set("claim_ttl", "400ms")
        .start()
        .unwrap();
    let mark = store.mark();
    let run = sub
        .start(&waiter(starts.clone(), linger), ())
        .id("w1")
        .await
        .unwrap();
    eventually("the run lingers", async || lingers(&run).await).await;
    eventually("the linger ends", async || {
        run.holder().await.unwrap().is_none()
    })
    .await;
    let ops = store.since(mark);
    let clear = ops
        .iter()
        .rfind(|op| op.kind == Kind::Cas && op.key == "runs/w1")
        .expect("the cas that clears the lease");
    // The linger's window from the store's own times, so a test that sees it linger late misses
    // no renewal; the suspension's commit, just before the window, is left out.
    let from = clear.started - linger + Duration::from_millis(50);
    let writes: Vec<_> = ops
        .iter()
        .filter(|op| matches!(op.kind, Kind::Put | Kind::Cas | Kind::Delete))
        .filter(|op| op.started >= from && op.started < clear.started)
        .collect();
    assert!(
        writes
            .iter()
            .all(|op| op.kind == Kind::Cas && op.key == "runs/w1"),
        "{writes:?}"
    );
    // A renewal every claim_ttl / 2 of the 1.2 s linger, then the cas that clears the lease: at
    // claim_ttl 30 s, 240 renewals an hour.
    let renewals = writes.len();
    // § one vvp6xkqj4@efqc7
    assert!((4..=6).contains(&renewals), "{writes:?}");
    println!("renewals in a 1.2 s linger at claim_ttl 400ms: {renewals}");
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wakeup_within_the_linger_resumes_the_code() {
    let store = counted();
    let sub = internal::create(store.clone()).await.unwrap();
    let starts = starts();
    let linger = Duration::from_secs(60);
    let worker = script(&sub, waiter(starts.clone(), linger))
        .start()
        .unwrap();
    let run = sub
        .start(&waiter(starts.clone(), linger), ())
        .await
        .unwrap();
    eventually("the run lingers", async || lingers(&run).await).await;
    run.send("go", "now").await.unwrap();
    assert_eq!(run.result().timeout(LONG).await.unwrap(), "now");
    assert_eq!(
        starts.waiter.load(Ordering::SeqCst),
        1,
        "resumed, not replayed"
    );
    assert_eq!(
        run.holder().await.unwrap(),
        None,
        "an ended run holds no lease"
    );
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancel_reaches_a_lingering_run() {
    let store = counted();
    let sub = internal::create(store.clone()).await.unwrap();
    let starts = starts();
    let linger = Duration::from_secs(60);
    let worker = script(&sub, waiter(starts.clone(), linger))
        .start()
        .unwrap();
    let run = sub
        .start(&waiter(starts.clone(), linger), ())
        .await
        .unwrap();
    eventually("the run lingers", async || lingers(&run).await).await;
    run.cancel("stop").await.unwrap();
    match run.result().timeout(LONG).await {
        Err(Error::RunFailed {
            status: RunStatus::Cancelled,
            ..
        }) => {}
        other => panic!("{other:?}"),
    }
    assert_eq!(
        starts.waiter.load(Ordering::SeqCst),
        1,
        "resumed, not replayed"
    );
    assert!(worker.is_alive());
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_shutdown_lets_lingering_runs_go() {
    let sub = internal::create(counted()).await.unwrap();
    let starts = starts();
    let linger = Duration::from_secs(60);
    let worker = script(&sub, waiter(starts.clone(), linger))
        .start()
        .unwrap();
    let run = sub
        .start(&waiter(starts.clone(), linger), ())
        .await
        .unwrap();
    eventually("the run lingers", async || lingers(&run).await).await;
    worker.shutdown().await.unwrap();
    // § one nq3jsk76s.b@3zemm
    assert_eq!(run.holder().await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drain_lets_lingering_runs_go() {
    let sub = internal::create(counted()).await.unwrap();
    let starts = starts();
    let linger = Duration::from_secs(60);
    let worker = script(&sub, waiter(starts.clone(), linger))
        .start()
        .unwrap();
    let run = sub
        .start(&waiter(starts.clone(), linger), ())
        .await
        .unwrap();
    eventually("the run lingers", async || lingers(&run).await).await;
    tokio::time::timeout(
        Duration::from_secs(10),
        worker.drain(Duration::from_secs(1)),
    )
    .await
    .expect("the drain ends without waiting for the linger")
    .unwrap();
    // § one nq3jsk76s.b@ja6mw, m2284agp0.d@m3w99
    assert_eq!(run.holder().await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_starting_to_linger_past_lingering_lets_the_longest_go() {
    let sub = internal::create(counted()).await.unwrap();
    let starts = starts();
    let linger = Duration::from_secs(60);
    let worker = script(&sub, waiter(starts.clone(), linger))
        .set("lingering", "1")
        .start()
        .unwrap();
    let first = sub
        .start(&waiter(starts.clone(), linger), ())
        .id("w1")
        .await
        .unwrap();
    eventually("the first lingers", async || lingers(&first).await).await;
    let second = sub
        .start(&waiter(starts.clone(), linger), ())
        .id("w2")
        .await
        .unwrap();
    eventually("the second lingers", async || lingers(&second).await).await;
    // § one nq3jsk76s.a@c0yyr
    eventually("the first let go for the second", async || {
        first.holder().await.unwrap().is_none()
    })
    .await;
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_worker_leaves_a_lingering_runs_wakeup_to_its_holder() {
    let sub = internal::create(counted()).await.unwrap();
    let starts = starts();
    let linger = Duration::from_secs(60);
    let one = script(&sub, waiter(starts.clone(), linger))
        .start()
        .unwrap();
    let other = script(&sub, waiter(starts.clone(), linger))
        .start()
        .unwrap();
    let run = sub
        .start(&waiter(starts.clone(), linger), ())
        .await
        .unwrap();
    eventually("the run lingers", async || lingers(&run).await).await;
    // Both workers may replay its first wakeup, which takes no claim, one of them losing its
    // commit: only what follows the linger counts.
    let before = starts.waiter.load(Ordering::SeqCst);
    run.send("go", "now").await.unwrap();
    assert_eq!(run.result().timeout(LONG).await.unwrap(), "now");
    // § one nq3jsk76s.c@s76j6
    assert_eq!(
        starts.waiter.load(Ordering::SeqCst),
        before,
        "resumed by its holder, never replayed by the other worker"
    );
    one.shutdown().await.unwrap();
    other.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lingering_run_whose_head_another_writer_changed_is_read_again() {
    let store = counted();
    let sub = internal::create(store.clone()).await.unwrap();
    let starts = starts();
    let linger = Duration::from_secs(60);
    let worker = script(&sub, waiter(starts.clone(), linger))
        .start()
        .unwrap();
    let run = sub
        .start(&waiter(starts.clone(), linger), ())
        .id("w1")
        .await
        .unwrap();
    eventually("the run lingers", async || lingers(&run).await).await;
    // Another writer clears the lease, as a worker that took the run over and let it go would.
    let read = store.get("runs/w1").await.unwrap().unwrap();
    let mut head = layout::Run::decode(read.bytes).unwrap();
    match &mut head.kind {
        Some(layout::run::Kind::Head(head)) => head.lease = None,
        other => panic!("runs/w1: {other:?}"),
    }
    store
        .cas("runs/w1", head.encode_to_vec().into(), &read.etag, None)
        .await
        .unwrap();
    run.send("go", "now").await.unwrap();
    assert_eq!(run.result().timeout(LONG).await.unwrap(), "now");
    // § one nq3jsk76s.d@7ry7k
    assert_eq!(
        starts.waiter.load(Ordering::SeqCst),
        2,
        "its paused code dropped, the run replayed from the head read again"
    );
    worker.shutdown().await.unwrap();
}

#[tokio::test]
async fn linger_settings_are_checked_where_the_worker_starts() {
    // § q6qn4p3r6@897eg
    let sub = internal::create(counted()).await.unwrap();
    let starts = starts();
    let lingers = waiter(starts.clone(), Duration::from_secs(1));
    let refused = script(&sub, lingers.clone())
        .set("lingering", "0")
        .start()
        .err();
    assert!(
        matches!(refused, Some(Error::ConfigError(_))),
        "{refused:?}"
    );
    let refused = script(&sub, kid())
        .set("linger", "1s")
        .set("lingering", "0")
        .start()
        .err();
    assert!(
        matches!(refused, Some(Error::ConfigError(_))),
        "{refused:?}"
    );
    let other = waiter(starts.clone(), Duration::from_secs(2)).with_version(2);
    let refused = script(&sub, (lingers.with_version(1), other)).start().err();
    assert!(
        matches!(&refused, Some(Error::ConfigError(m)) if m.contains("different lingers")),
        "{refused:?}"
    );
    let refused = script(&sub, kid()).set("linger", "-1s").start().err();
    assert!(
        matches!(refused, Some(Error::ConfigError(_))),
        "{refused:?}"
    );
    for linger in [Duration::MAX, Duration::from_micros(1500)] {
        let refused = script(&sub, waiter(starts.clone(), linger)).start().err();
        assert!(
            matches!(&refused, Some(Error::ConfigError(m)) if m.contains("whole milliseconds")),
            "{linger:?}: {refused:?}"
        );
    }
}
