//! Waiting listings of the S3 adapter on `h3+http://`, against the fake h3 server of
//! `fake_h3`.

mod common;
mod fake_h3;

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use common::{Counting, Hidden, Tally, eventually, retry};
use fake_h3::{FakeH3, Inline, Listed, header, signed_headers};
use substantial::__internal::{self as internal, ListWait, Listing, Store};
use substantial::{Context, Preset, Substantial, Workflow};

async fn open(h3: &FakeH3) -> Arc<dyn Store> {
    let unique = hex::encode(rand::random::<[u8; 8]>());
    internal::open(&h3.url(&unique), &FakeH3::credentials(), retry()).unwrap()
}

fn wait(etag: Option<&str>, seconds: u32) -> Option<ListWait> {
    Some(ListWait {
        etag: etag.map(str::to_owned),
        seconds,
        inline: false,
    })
}

/// A wait that asks for the bodies of the keys it lists.
fn inline(etag: Option<&str>, seconds: u32) -> Option<ListWait> {
    Some(ListWait {
        etag: etag.map(str::to_owned),
        seconds,
        inline: true,
    })
}

fn last(h3: &FakeH3) -> Listed {
    h3.listed().pop().expect("a listing")
}

/// Keys of 1 byte, 0 bytes, past 64 KiB, 2 bytes and 0 bytes.
async fn five_keys(s: &dyn Store) {
    let values = [
        Bytes::from_static(b"a"),
        Bytes::new(),
        Bytes::from(vec![7u8; 65_537]),
        Bytes::from_static(b"dd"),
        Bytes::new(),
    ];
    for (key, value) in ["q/a", "q/b", "q/c", "q/d", "q/e"].into_iter().zip(values) {
        s.create(key, value, None).await.unwrap();
    }
}

#[tokio::test]
async fn a_listing_carries_the_bodies_it_asks_for() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    five_keys(&*s).await;
    let plain = s.list("q/", None, 10, wait(None, 0)).await.unwrap();
    assert!(plain.inline.is_empty());
    assert_eq!(header(&last(&h3).headers, "x-herald-inline-bytes"), None);

    let listed = s.list("q/", None, 10, inline(None, 0)).await.unwrap();
    assert_eq!(listed.keys, plain.keys);
    assert_eq!(listed.etag, plain.etag, "the same listing etag");
    let headers = last(&h3).headers;
    assert_eq!(header(&headers, "x-herald-inline-bytes"), Some("65536"));
    assert!(signed_headers(&headers).contains(&"x-herald-inline-bytes".to_owned()));
    // Each body with the ETag a get answers, which a cas then names; past 64 KiB, none.
    let small = ["q/a", "q/b", "q/d", "q/e"];
    assert_eq!(listed.inline.keys().collect::<Vec<_>>(), small);
    for key in small {
        let got = s.get(key).await.unwrap();
        assert_eq!(listed.inline.get(key), got.as_ref(), "{key}");
    }
}

#[tokio::test]
async fn bodies_past_the_budget_of_an_answer_are_left_out() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    five_keys(&*s).await;
    h3.inline_budget(1);
    let listed = s.list("q/", None, 10, inline(None, 0)).await.unwrap();
    // `q/d` does not fit in what `q/a` left, and nothing after it is inlined.
    assert_eq!(listed.inline.keys().collect::<Vec<_>>(), ["q/a", "q/b"]);
    assert_eq!(listed.keys.len(), 5);
}

#[tokio::test]
async fn an_empty_body_written_as_an_empty_element_is_an_empty_value() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    five_keys(&*s).await;
    h3.inline(Inline::SelfClosing);
    let listed = s.list("q/", None, 10, inline(None, 0)).await.unwrap();
    assert_eq!(
        listed.inline.keys().collect::<Vec<_>>(),
        ["q/a", "q/b", "q/d", "q/e"]
    );
    assert_eq!(listed.inline["q/e"], s.get("q/e").await.unwrap().unwrap());
}

#[tokio::test]
async fn a_count_that_differs_from_the_bodies_is_a_store_failure() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    five_keys(&*s).await;
    h3.inline(Inline::Miscounted);
    let failure = s.list("q/", None, 10, inline(None, 0)).await.unwrap_err();
    // § yqchtxhbj.a@hh1c7
    assert!(
        failure.message.contains("x-herald-inline-count"),
        "{failure}"
    );
    assert_eq!(h3.listed().len(), 1, "not retried");
}

#[tokio::test]
async fn a_server_refusing_bodies_answers_listings_without_them() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    s.create("q/a", Bytes::from_static(b"a"), None)
        .await
        .unwrap();
    h3.inline(Inline::Refused);
    // § yqchtxhbj.b@a16kn
    let listed = s.list("q/", None, 10, inline(None, 0)).await.unwrap();
    assert_eq!(listed.keys, ["q/a"]);
    assert!(listed.etag.is_some() && listed.inline.is_empty());
    assert_eq!(header(&last(&h3).headers, "x-herald-inline-bytes"), None);
    // The store asks no more, even of a server that would answer.
    h3.inline(Inline::Answered);
    let again = s.list("q/", None, 10, inline(None, 0)).await.unwrap();
    assert!(again.inline.is_empty());
    assert_eq!(h3.listed().len(), 2, "one listing sent again, one listing");
    assert!(
        h3.listed()
            .iter()
            .all(|l| header(&l.headers, "x-herald-inline-bytes").is_none())
    );
}

#[tokio::test]
async fn a_server_without_bodies_answers_listings_as_before() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    s.create("q/a", Bytes::from_static(b"a"), None)
        .await
        .unwrap();
    h3.inline(Inline::Unknown);
    let listed = s.list("q/", None, 10, inline(None, 0)).await.unwrap();
    assert_eq!(listed.keys, ["q/a"]);
    assert!(listed.etag.is_some() && listed.inline.is_empty());
    assert_eq!(h3.listed().len(), 1);
}

#[tokio::test]
async fn an_immediate_answer_carries_the_etag() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    assert!(s.capabilities().wait);
    s.create("q/a", Bytes::from_static(b"a"), None)
        .await
        .unwrap();
    let plain = s.list("q/", None, 10, None).await.unwrap();
    assert_eq!(plain.etag, None);
    assert_eq!(header(&last(&h3).headers, "x-herald-wait-seconds"), None);

    let started = Instant::now();
    let first = s.list("q/", None, 10, wait(None, 0)).await.unwrap();
    assert_eq!(first.keys, ["q/a"]);
    let etag = first.etag.clone().expect("an etag");
    let headers = last(&h3).headers;
    assert_eq!(header(&headers, "x-herald-wait-seconds"), Some("0"));
    assert_eq!(header(&headers, "x-herald-wait-etag"), None);
    assert!(signed_headers(&headers).contains(&"x-herald-wait-seconds".to_owned()));

    let again = s.list("q/", None, 10, wait(Some(&etag), 0)).await.unwrap();
    assert_eq!(again, first);
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_wait_is_answered_by_a_change() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    s.create("q/a", Bytes::from_static(b"a"), None)
        .await
        .unwrap();
    let etag = s.list("q/", None, 10, wait(None, 0)).await.unwrap().etag;
    let held = {
        let (s, etag) = (s.clone(), etag.clone());
        tokio::spawn(async move { s.list("q/", None, 10, wait(etag.as_deref(), 10)).await })
    };
    eventually("a held listing", async || h3.holds() == 1).await;
    let started = Instant::now();
    s.create("q/b", Bytes::from_static(b"b"), None)
        .await
        .unwrap();
    let woken = held.await.unwrap().unwrap();
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(woken.keys, ["q/a", "q/b"]);
    assert!(woken.etag.is_some() && woken.etag != etag);

    let listed = last(&h3);
    assert!(listed.woken);
    assert_eq!(header(&listed.headers, "x-herald-wait-seconds"), Some("10"));
    assert_eq!(
        header(&listed.headers, "x-herald-wait-etag"),
        etag.as_deref()
    );
    let signed = signed_headers(&listed.headers);
    for name in ["x-herald-wait-etag", "x-herald-wait-seconds"] {
        assert!(signed.contains(&name.to_owned()), "{name} in {signed:?}");
    }
}

#[tokio::test]
async fn a_wait_that_ends_unchanged_keeps_the_etag() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    s.create("q/a", Bytes::from_static(b"a"), None)
        .await
        .unwrap();
    s.create("other/x", Bytes::from_static(b"x"), None)
        .await
        .unwrap();
    let before = s.list("q/", None, 10, wait(None, 0)).await.unwrap();
    let held = {
        let s = s.clone();
        let etag = before.etag.clone();
        tokio::spawn(async move {
            let started = Instant::now();
            // Longer than the SDK's 5 s grace for stalled streams, which must not cut a wait.
            let listing = s.list("q/", None, 10, wait(etag.as_deref(), 6)).await;
            (listing, started.elapsed())
        })
    };
    eventually("a held listing", async || h3.holds() == 1).await;
    s.create("other/y", Bytes::from_static(b"y"), None)
        .await
        .unwrap();
    let (after, elapsed): (Result<Listing, _>, _) = held.await.unwrap();
    assert_eq!(after.unwrap(), before);
    assert!(elapsed >= Duration::from_secs(6), "{elapsed:?}");
    assert!(!last(&h3).woken);
}

#[tokio::test]
async fn a_missing_etag_is_a_store_failure() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    h3.omit_etag();
    let failure = s.list("q/", None, 10, wait(None, 0)).await.unwrap_err();
    assert!(
        failure.message.contains("x-herald-listing-etag"),
        "{failure}"
    );
    assert_eq!(h3.listed().len(), 1, "a missing etag is not retried");
    assert!(s.list("q/", None, 10, None).await.is_ok());
}

#[tokio::test]
async fn waits_h3_cannot_answer_are_refused() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    assert!(s.list("q/", None, 10, wait(None, 21)).await.is_err());
    assert!(s.list("q/", None, 1001, wait(None, 0)).await.is_err());
    assert!(h3.listed().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_start_from_another_client_comes_through_the_wait() {
    let h3 = FakeH3::start().await;
    let url = h3.url("e2e");
    let workflow = Workflow::without_input("answer", |_c| async { Ok(42) });
    let sub = Substantial::create(url.as_str())
        .credentials(FakeH3::credentials())
        .await
        .unwrap();
    let worker = sub
        .worker(&workflow)
        .preset(Preset::Script)
        .set("max_idle", "5min")
        .hidden("wait", "20s")
        .start()
        .unwrap();
    eventually("a held listing", async || h3.holds() >= 1).await;

    let other = Substantial::open(url.as_str())
        .credentials(FakeH3::credentials())
        .await
        .unwrap();
    let started = Instant::now();
    let run = other.start(&workflow, ()).await.unwrap();
    let result = run.result().timeout(Duration::from_secs(10)).await;
    assert_eq!(result.unwrap(), 42);
    assert!(started.elapsed() < Duration::from_secs(10));
    assert!(h3.listed().iter().any(|l| l.woken));
    tokio::time::timeout(Duration::from_secs(30), worker.shutdown())
        .await
        .unwrap()
        .unwrap();
}

#[derive(serde::Serialize, serde::Deserialize)]
struct N {
    n: u32,
}

/// A client waits on its chain's head, through a continuation, instead of polling: each commit
/// rewrites the head, which changes the listing's etag and ends the wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_is_waited_on_its_head_through_a_continuation() {
    let h3 = FakeH3::start().await;
    let countdown = Workflow::new("countdown", |c: Context, input: N| async move {
        c.sleep(Duration::from_secs(1)).await?;
        if input.n > 0 {
            return Err(c.continue_as_new(N { n: input.n - 1 }).await);
        }
        Ok("liftoff".to_owned())
    });
    let sub = Substantial::create(h3.url("results").as_str())
        .credentials(FakeH3::credentials())
        .await
        .unwrap();
    let worker = sub
        .worker(&countdown)
        .preset(Preset::Script)
        .start()
        .unwrap();
    let run = sub.start(&countdown, N { n: 1 }).await.unwrap();
    let value = run.result().timeout(Duration::from_secs(10)).await;
    assert_eq!(value.unwrap(), "liftoff");

    let head = format!("results/runs/{}", run.chain());
    let waits: Vec<Listed> = h3
        .listed()
        .into_iter()
        .filter(|l| l.prefix.starts_with("results/runs/"))
        .collect();
    assert!(
        waits.iter().all(|l| l.prefix == head),
        "the chain's head alone, whatever its run: {waits:?}"
    );
    // A listing for the etag, then one held per commit the wait saw: start to end, 4 commits.
    assert!(
        (2..=6).contains(&waits.len()),
        "{} waits: {waits:?}",
        waits.len()
    );
    assert!(
        waits
            .iter()
            .all(|l| header(&l.headers, "x-herald-wait-seconds").is_some())
    );
    assert!(waits.iter().any(|l| l.woken), "{waits:?}");
    tokio::time::timeout(Duration::from_secs(30), worker.shutdown())
        .await
        .unwrap()
        .unwrap();
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Pad {
    pad: String,
}

/// The operations of the client's `result` wait on a run padded with `pad` bytes of input, held in
/// its head, while two messages from another client make it commit twice before its end.
async fn result_wait(h3: &FakeH3, pad: usize) -> Tally {
    let url = h3.url(&hex::encode(rand::random::<[u8; 8]>()));
    let inner = internal::open(&url, &FakeH3::credentials(), retry()).unwrap();
    let client = Counting::new(inner, Duration::ZERO);
    let sub = internal::create(client.clone()).await.unwrap();
    let other = Substantial::open(url.as_str())
        .credentials(FakeH3::credentials())
        .await
        .unwrap();
    let twice = Workflow::new("twice", |c: Context, input: Pad| async move {
        let a: u32 = c.receive("go").await?;
        let b: u32 = c.receive("go").await?;
        Ok(a + b + input.pad.len() as u32)
    });
    let worker = other.worker(&twice).preset(Preset::Script).start().unwrap();
    let run = other
        .start(
            &twice,
            Pad {
                pad: "x".repeat(pad),
            },
        )
        .await
        .unwrap();
    let waited = sub.run(&twice, run.chain());
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mark = client.mark();
    let waiting =
        tokio::spawn(async move { waited.result().timeout(Duration::from_secs(10)).await });
    for go in 1..=2 {
        tokio::time::sleep(Duration::from_millis(300)).await;
        run.send("go", go).await.unwrap();
    }
    assert_eq!(waiting.await.unwrap().unwrap(), 3 + pad as u32);
    let t = Tally::of(&client.since(mark));
    tokio::time::timeout(Duration::from_secs(30), worker.shutdown())
        .await
        .unwrap()
        .unwrap();
    t
}

/// The listings a wait held that the head's rewrites ended, with the one taking the first etag:
/// each one a commit, or the end, the client saw.
fn listings(t: &Tally) -> usize {
    t.list + t.wait
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_wait_reads_each_commit_from_its_listing() {
    let h3 = FakeH3::start().await;
    let t = result_wait(&h3, 0).await;
    // § y025f8qen.f@08fkv
    assert_eq!(t.get, 1, "the first read alone: {t:?}");
    assert!(listings(&t) >= 2, "{t:?}");
    assert_eq!(t.ops(), t.get + listings(&t), "{t:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_head_listed_without_its_body_is_read() {
    // Past 64 KiB, the head carries no body; within it, none fits a budget of 0.
    for (pad, budget) in [(70_000, 1 << 20), (0, 0)] {
        let h3 = FakeH3::start().await;
        h3.inline_budget(budget);
        let t = result_wait(&h3, pad).await;
        assert_eq!(t.get, 1 + listings(&t), "a read after each listing: {t:?}");
        assert!(h3.listed().iter().all(|l| l.inlined == 0));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_wait_on_a_server_refusing_bodies_reads_each_commit() {
    for refusal in [Inline::Refused, Inline::Unknown] {
        let h3 = FakeH3::start().await;
        h3.inline(refusal);
        let t = result_wait(&h3, 0).await;
        assert_eq!(t.get, 1 + listings(&t), "{refusal:?}: {t:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_result_wait_ended_on_the_same_etag_reads_nothing() {
    let h3 = FakeH3::start().await;
    // No bodies, and holds cut short: each listing that ends unchanged would cost a read.
    h3.inline(Inline::Unknown);
    h3.max_hold(Duration::from_millis(200));
    let url = h3.url(&hex::encode(rand::random::<[u8; 8]>()));
    let inner = internal::open(&url, &FakeH3::credentials(), retry()).unwrap();
    let client = Counting::new(inner, Duration::ZERO);
    let sub = internal::create(client.clone()).await.unwrap();
    let other = Substantial::open(url.as_str())
        .credentials(FakeH3::credentials())
        .await
        .unwrap();
    let once = Workflow::without_input(
        "once",
        |c: Context| async move { c.receive::<u32>("go").await },
    );
    let worker = other.worker(&once).preset(Preset::Script).start().unwrap();
    let run = other.start(&once, ()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mark = client.mark();
    let waited = sub.run(&once, run.chain());
    let waiting =
        tokio::spawn(async move { waited.result().timeout(Duration::from_secs(10)).await });
    tokio::time::sleep(Duration::from_millis(1200)).await;
    run.send("go", 7).await.unwrap();
    assert_eq!(waiting.await.unwrap().unwrap(), 7);
    let got = Tally::of(&client.since(mark)).get;
    let head: Vec<Listed> = h3
        .listed()
        .into_iter()
        .filter(|l| l.prefix.ends_with(&format!("runs/{}", run.chain())))
        .collect();
    let changed = head
        .iter()
        .filter(|l| header(&l.headers, "x-herald-wait-etag") != Some(l.etag.as_str()))
        .count();
    assert!(
        head.len() - changed >= 2,
        "listings that ended unchanged: {head:?}"
    );
    // § y025f8qen.g@9c7rp
    assert_eq!(got, 1 + changed, "a read after each change alone");
    tokio::time::timeout(Duration::from_secs(30), worker.shutdown())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_get_is_not_queued_behind_waiting_listings() {
    let h3 = FakeH3::start().await;
    let s = open(&h3).await;
    let first = s.list("p0/", None, 1, wait(None, 0)).await.unwrap();
    let etag = first.etag.expect("an etag");
    // As 16 workers serving 4 workflows each hold 64.
    let held: Vec<_> = (0..64)
        .map(|i| {
            let (s, etag) = (s.clone(), etag.clone());
            tokio::spawn(async move {
                s.list(&format!("p{i}/"), None, 1, wait(Some(&etag), 2))
                    .await
            })
        })
        .collect();
    eventually("64 held listings", async || h3.holds() >= 64).await;
    let started = Instant::now();
    assert_eq!(s.get("k").await.unwrap(), None);
    let took = started.elapsed();
    for h in held {
        h.await.unwrap().unwrap();
    }
    assert!(
        took < Duration::from_millis(500),
        "a get took {took:?} behind 64 held listings"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_ends_promptly_with_4_workflows_waiting() {
    let h3 = FakeH3::start().await;
    let flows: Vec<Workflow<u32>> = ["a", "b", "c", "d"]
        .into_iter()
        .map(|n| Workflow::without_input(&format!("pool-{n}"), |_c| async { Ok(1) }))
        .collect();
    let sub = Substantial::create(h3.url("pool").as_str())
        .credentials(FakeH3::credentials())
        .await
        .unwrap();
    let worker = sub
        .worker(flows.iter().collect::<Vec<_>>())
        .preset(Preset::Script)
        .start()
        .unwrap();
    eventually("a held listing per workflow", async || h3.holds() >= 4).await;
    let started = Instant::now();
    let run = sub.start(&flows[0], ()).await.unwrap();
    let value = run.result().timeout(Duration::from_secs(10)).await;
    assert_eq!(value.unwrap(), 1);
    let took = started.elapsed();
    assert!(took < Duration::from_secs(2), "a run took {took:?}");
    tokio::time::timeout(Duration::from_secs(30), worker.shutdown())
        .await
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn a_bucket_is_used_whatever_its_versioning() {
    // The fake answers no versioning request: an adapter reading it would fail to open.
    let h3 = FakeH3::start().await;
    let url = h3.url("unversioned");
    // § x79k6r9e5@90zxj
    Substantial::create(url.as_str())
        .credentials(FakeH3::credentials())
        .await
        .unwrap();
    Substantial::open(url.as_str())
        .credentials(FakeH3::credentials())
        .await
        .unwrap();
}
