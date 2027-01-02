//! Name-based routing, explicit handoff and patch decisions.

mod common;

use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use common::{Hidden, LONG, namespaces, script};
use serde::{Deserialize, Serialize};
use serde_json::json;
use substantial::__internal as internal;
use substantial::testing::Env;
use substantial::{Context, Error, Preset, RunStatus, Workflow};

fn named(name: &'static str) -> Workflow<String> {
    Workflow::without_input(name, move |_c| async move { Ok(name.to_owned()) })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runs_are_replayed_by_the_code_of_their_name() {
    for ns in namespaces() {
        let sub = internal::create(ns.store).await.unwrap();
        let old = script(&sub, vec![named("shipments"), named("orders")])
            .start()
            .unwrap();
        let none = sub.start(&named("shipments"), ()).await.unwrap();
        let one = sub.start(&named("orders"), ()).await.unwrap();
        let two = sub.start(&named("returns"), ()).await.unwrap();
        assert_eq!(none.result().timeout(LONG).await.unwrap(), "shipments");
        assert_eq!(one.result().timeout(LONG).await.unwrap(), "orders");
        // § d9vmk6y6y.c@bt836
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            two.status().await.unwrap(),
            RunStatus::Pending,
            "{}",
            ns.name
        );
        // § end d9vmk6y6y.c
        let all = vec![named("shipments"), named("orders"), named("returns")];
        let both = script(&sub, all).start().unwrap();
        assert_eq!(two.result().timeout(LONG).await.unwrap(), "returns");
        let twice = vec![named("shipments"), named("returns"), named("returns")];
        let twice = script(&sub, twice).start();
        assert!(matches!(twice.map(drop), Err(Error::ConfigError(_))));
        old.shutdown().await.unwrap();
        both.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_worker_leaves_other_names_alone() {
    for ns in namespaces() {
        let sub = internal::create(ns.store).await.unwrap();
        let only_one = script(&sub, named("orders")).start().unwrap();
        let none = sub.start(&named("shipments"), ()).await.unwrap();
        let one = sub.start(&named("orders"), ()).await.unwrap();
        assert_eq!(one.result().timeout(LONG).await.unwrap(), "orders");
        // § d9vmk6y6y.g@qpz0a
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            none.status().await.unwrap(),
            RunStatus::Pending,
            "{}",
            ns.name
        );
        let other_code = script(&sub, named("shipments")).start().unwrap();
        assert_eq!(none.result().timeout(LONG).await.unwrap(), "shipments");
        // § end d9vmk6y6y.g
        only_one.shutdown().await.unwrap();
        other_code.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runs_a_worker_cannot_take_do_not_hide_the_runs_behind_them() {
    for ns in namespaces() {
        let sub = internal::create(ns.store).await.unwrap();
        // A full page of due runs of a workflow no worker serves, sorted first.
        let skipped = [
            sub.start(&named("orders"), ()).await.unwrap(),
            sub.start(&named("orders"), ()).await.unwrap(),
        ];
        let two = sub.start(&named("returns"), ()).await.unwrap();
        let worker = script(&sub, named("returns"))
            .hidden("due_page", "2")
            .start()
            .unwrap();
        // § d9vmk6y6y.f@5bng9
        assert_eq!(
            two.result().timeout(LONG).await.unwrap(),
            "returns",
            "{}",
            ns.name
        );
        for run in &skipped {
            assert_eq!(run.status().await.unwrap(), RunStatus::Pending);
        }
        worker.shutdown().await.unwrap();
    }
}

#[derive(Serialize, Deserialize)]
struct N {
    n: u32,
}

fn hop() -> Workflow<String> {
    Workflow::without_input("hop", |c| async move {
        Err(c.continue_as_new_to(&target(), N { n: 2 }).await)
    })
}

/// Counts down by continuing as itself.
fn target() -> Workflow<String> {
    Workflow::new("target", |c: Context, input: N| async move {
        if input.n > 0 {
            return Err(c.continue_as_new(N { n: input.n - 1 }).await);
        }
        Ok("done".to_owned())
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_continuation_names_its_next_workflow() {
    for ns in namespaces() {
        let sub = internal::create(ns.store).await.unwrap();
        let all = vec![hop(), target()];
        let worker = script(&sub, all).start().unwrap();
        let handoff = sub.start(&hop(), ()).await.unwrap();
        // § er426j04s.c@vmp3p
        assert_eq!(handoff.result().timeout(LONG).await.unwrap(), "done");
        // § end er426j04s.c
        worker.shutdown().await.unwrap();
    }
}

/// Swap the step and the wait under the same name to force a replay mismatch.
fn changed(first: bool) -> Workflow<i64> {
    Workflow::without_input("changed", move |c| async move {
        let one = || c.step("one", || async { Ok::<_, Error>(1) });
        if first {
            one().await?;
            let _: String = c.receive("go").await?;
        } else {
            let _: String = c.receive("go").await?;
            one().await?;
        }
        Ok(1)
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_incompatible_change_blocks_the_run_until_the_code_is_rolled_back() {
    for ns in namespaces() {
        let sub = internal::create(ns.store).await.unwrap();
        let old = script(&sub, changed(true)).start().unwrap();
        let run = sub.start(&changed(true), ()).await.unwrap();
        common::eventually("the wait", async || {
            run.status().await.unwrap() == RunStatus::Suspended
        })
        .await;
        old.shutdown().await.unwrap();
        let new = script(&sub, changed(false))
            .hidden("blocked_initial", "50ms")
            .start()
            .unwrap();
        run.send("go", "now").await.unwrap();
        // § rbwstdetg@w93wj
        let error = common::blocked(&sub, changed(false), run.chain()).await;
        assert_eq!(error.kind, "NonDeterminism", "{}: {error}", ns.name);
        assert!(
            error
                .message
                .ends_with("; restore replay-compatible code, then hand off to a named workflow"),
            "{error}"
        );
        new.shutdown().await.unwrap();
        let old = script(&sub, changed(true))
            .hidden("blocked_initial", "50ms")
            .start()
            .unwrap();
        assert_eq!(run.result().timeout(LONG).await.unwrap(), 1, "{}", ns.name);
        // § end rbwstdetg
        old.shutdown().await.unwrap();
    }
}

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap()
}

/// Ask again after the wait, alongside an ID the run has never seen.
fn patching(patched: bool) -> Workflow<Vec<bool>> {
    Workflow::without_input("patching", move |c| async move {
        let mut seen = Vec::new();
        c.receive::<()>("a").await?;
        if patched {
            seen.push(c.patched("fix-1")?);
        }
        c.step("x", || async { Ok::<_, Error>(1) }).await?;
        c.receive::<()>("b").await?;
        if patched {
            seen.push(c.patched("fix-1")?);
            seen.push(c.patched("fix-2")?);
        }
        Ok(seen)
    })
}

#[tokio::test]
async fn a_patch_is_true_live_and_on_replay_and_false_in_an_older_history() {
    let env = Env::open(t0()).await.unwrap();
    let worker = env
        .worker(patching(false))
        .preset(Preset::Script)
        .start()
        .unwrap();
    let older = env.start(patching(false), ()).id("older").await.unwrap();
    older.send("a", ()).await.unwrap();
    env.settle().await.unwrap();
    worker.shutdown().await.unwrap();
    let worker = env
        .worker(patching(true))
        .preset(Preset::Script)
        .start()
        .unwrap();
    let newer = env.start(patching(true), ()).id("newer").await.unwrap();
    newer.send("a", ()).await.unwrap();
    env.settle().await.unwrap();
    for run in [&older, &newer] {
        run.send("b", ()).await.unwrap();
    }
    // § hbsrjm0w2@4xwfn
    assert_eq!(
        older.result().await.unwrap(),
        [false, false, true],
        "old branch twice, then a fresh ID"
    );
    assert_eq!(
        newer.result().await.unwrap(),
        [true, true, true],
        "recorded branch twice, then a fresh ID"
    );
    let patches: Vec<serde_json::Value> = (newer.history().await.unwrap().into_iter())
        .filter(|e| e.kind == "patched")
        .map(|e| e.data)
        .collect();
    assert_eq!(patches, [json!({"id": "fix-1"}), json!({"id": "fix-2"})]);
    // § end hbsrjm0w2
    worker.shutdown().await.unwrap();
    env.close().await;
}

#[tokio::test]
async fn a_patch_id_outside_the_rules_is_refused() {
    let env = Env::open(t0()).await.unwrap();
    let misnamed = Workflow::without_input("misnamed", |c| async move {
        // § hbsrjm0w2.a@bwnrs
        assert!(c.patched("charge.undo")? && c.patched("schedule.next")?);
        assert!(matches!(
            c.patched("substantial.fix"),
            Err(Error::InvalidArgument(_))
        ));
        Ok(match c.patched("Not a label") {
            Err(Error::InvalidArgument(m)) => m,
            other => format!("{other:?}"),
        })
    });
    let worker = env
        .worker(&misnamed)
        .preset(Preset::Script)
        .start()
        .unwrap();
    let run = env.start(&misnamed, ()).await.unwrap();
    let refused = run.result().await.unwrap();
    // § hbsrjm0w2.a@rae1d
    assert!(
        refused.contains(r#"patch id "Not a label" is invalid"#),
        "{refused}"
    );
    // § end hbsrjm0w2.a
    worker.shutdown().await.unwrap();
    env.close().await;
}
