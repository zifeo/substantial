//! `run.changes`, `run.snapshot`, `sub.import` and `worker.settle`: a chain followed from outside,
//! copied to another namespace in the middle of its work, and advanced in one call. The ports of
//! `python/tests/test_copies.py`, under the same names.

use std::ops::ControlFlow;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use futures::future::BoxFuture;
use futures::{FutureExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use substantial::testing::Env;
use substantial::{
    Change, Context, Error, Imported, Preset, RunStatus, Settled, WaitingOn, Worker, Workflow,
    days, minutes,
};

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap()
}

#[derive(Serialize, Deserialize)]
struct Ask {
    ask: String,
}

fn scout() -> Workflow<String> {
    Workflow::new("scout", |c: Context, _: Ask| async move {
        c.receive("answer").await
    })
}

#[derive(Serialize, Deserialize)]
struct Turns {
    turns: u32,
}

#[derive(Serialize, Deserialize)]
struct State {
    turn: u32,
    notes: Vec<String>,
}

fn search() -> Workflow<Vec<String>> {
    Workflow::new("search", |c: Context, input: Turns| async move {
        let first = State {
            turn: 0,
            notes: Vec::new(),
        };
        let turn = move |c: Context, mut state: State| async move {
            state.turn += 1;
            let turn = state.turn;
            let look = move || async move { Ok::<_, Error>(format!("seen {turn}")) };
            let seen = c.step("look", look).await?;
            let ask = Ask { ask: seen.clone() };
            let child = c.start(&scout(), ask);
            let child = child.id(&format!("{}.{turn}", c.chain())).await?;
            c.sleep(minutes(5)).await?;
            let found = child.result().await?;
            let word: String = c.receive("word").await?;
            state.notes.push(format!("{seen}, {found}, {word}"));
            c.publish("notes", &state.notes)?;
            Ok(match turn == input.turns {
                true => ControlFlow::Break(state),
                false => ControlFlow::Continue(state),
            })
        };
        Ok(c.iterate(first, turn).await?.notes)
    })
}

const EXPECTED: [&str; 2] = ["seen 1, found 1, word 1", "seen 2, found 2, word 2"];

/// An environment at `now` serving both workflows, the loop compressed at each of its turns.
async fn served(now: DateTime<Utc>) -> (Env, Worker) {
    let env = Env::open(now).await.unwrap();
    let worker = (env.worker((search(), scout())))
        .preset(Preset::Script)
        .set("continue_as_new_after", "0")
        .start()
        .unwrap();
    (env, worker)
}

async fn started(env: &Env, turns: u32) -> substantial::Run<Vec<String>> {
    let run = env.start(search(), Turns { turns }).id("r").await.unwrap();
    env.settle().await.unwrap();
    run
}

async fn turn(env: &Env, n: u32) {
    let scouted = env.run(scout(), &format!("r.{n}"));
    scouted.send("answer", format!("found {n}")).await.unwrap();
    let run = env.run(search(), "r");
    run.send("word", format!("word {n}")).await.unwrap();
    env.advance(minutes(5)).await.unwrap();
}

#[tokio::test]
async fn changes_follow_a_chain_through_its_compressions() {
    let (env, _worker) = served(t0()).await;
    let run = started(&env, 2).await;
    let first = run.changes(None).await.unwrap();
    // § jgb487yzp@wj827
    assert_eq!(first.gap, None);
    let events = |items: &[Change]| -> Vec<substantial::HistoryEvent> {
        let events = items.iter().filter_map(|c| match c {
            Change::Event(e) => Some(e.clone()),
            Change::Rewound { .. } => None,
        });
        events.collect()
    };
    let kinds: Vec<String> = events(&first.items).into_iter().map(|e| e.kind).collect();
    assert_eq!(kinds, ["step", "child", "timer"]);
    let none = run.changes(Some(&first.cursor)).await.unwrap();
    assert_eq!((none.items, &none.cursor), (vec![], &first.cursor));
    turn(&env, 1).await;
    turn(&env, 2).await;
    assert_eq!(run.result().await.unwrap(), EXPECTED);
    let rest = run.changes(Some(&first.cursor)).await.unwrap();
    let whole = run.changes(None).await.unwrap();
    assert_eq!([first.items, rest.items].concat(), whole.items);
    let mut last = events(&whole.items);
    last.retain(|e| e.run != "r");
    assert_eq!(last, run.history().await.unwrap());
    // § end jgb487yzp
    // A reset gives the history it replays in place of the run's before.
    run.retry().keep(2).await.unwrap();
    let changes = run.changes(Some(&rest.cursor)).await.unwrap();
    // § jgb487yzp.b@8qa33
    let Some(Change::Rewound { history, .. }) = changes.items.first() else {
        panic!("{changes:?}")
    };
    assert_eq!(history[..], run.history().await.unwrap()[..2]);
    // § end jgb487yzp.b
    for cursor in ["other:1", "nothing"] {
        let refused = run.changes(Some(cursor)).await;
        // § one jgb487yzp.a@5xtsr
        assert!(
            matches!(refused, Err(Error::InvalidArgument(_))),
            "{cursor}"
        );
    }
    let nobody = env.run(search(), "nobody").changes(None).await;
    assert!(matches!(nobody, Err(Error::RunNotFound { .. })));
}

#[tokio::test]
async fn a_run_copied_in_the_middle_of_its_work_goes_on_in_another_namespace() {
    let (there, _there) = served(t0()).await;
    let run = started(&there, 2).await;
    turn(&there, 1).await;
    run.send("word", "word 2").await.unwrap();
    there.settle().await.unwrap();
    let snapshot = run.snapshot().await.unwrap();
    let (here, _here) = served(there.now()).await;
    // § r65wf3qc1@3vyre
    assert_eq!(here.import(&snapshot).await.unwrap(), Imported::Created);
    turn(&here, 2).await;
    let copy = here.run(search(), "r");
    assert_eq!(copy.result().await.unwrap(), EXPECTED);
    // § end r65wf3qc1
    let end = copy.snapshot().await.unwrap();
    // Where it came from has not gone on by itself: it takes the copy that has.
    assert_eq!(there.import(&end).await.unwrap(), Imported::Continued);
    assert_eq!(there.import(&end).await.unwrap(), Imported::Unchanged);
    assert_eq!(run.result().await.unwrap(), EXPECTED);
}

#[tokio::test]
async fn a_snapshot_is_refused_where_another_history_is() {
    let (there, _there) = served(t0()).await;
    let run = started(&there, 1).await;
    let snapshot = run.snapshot().await.unwrap();
    let (here, _here) = served(t0()).await;
    here.import(&snapshot).await.unwrap();
    for (env, answer) in [(&here, "here"), (&there, "there")] {
        let scouted = env.run(scout(), "r.1");
        scouted.send("answer", answer).await.unwrap();
        env.settle().await.unwrap();
    }
    let theirs = run.snapshot().await.unwrap();
    // § j7fdqke17@q5sfq
    let Err(Error::ImportRefused(apart)) = here.import(&theirs).await else {
        panic!("another history was imported");
    };
    assert_eq!((apart.chain.as_str(), apart.run.as_str()), ("r", "r"));
    let history = here.run(search(), "r").history().await.unwrap();
    let event = &history[apart.event.unwrap() as usize];
    let (held, given) = (apart.held.as_ref().unwrap(), apart.given.as_ref().unwrap());
    assert_eq!((&held.kind, &held.data), (&event.kind, &event.data));
    assert_eq!(held.data["ended"]["value"], "here");
    assert_eq!(given.data["ended"]["value"], "there");
    let after = here.run(search(), "r").history().await.unwrap();
    assert_eq!(after, history, "the copy held changed");
    // § end j7fdqke17
    let edited = theirs.replace("\"there\"", "\"where\"");
    let refused = here.import(&edited).await.unwrap_err().to_string();
    // § one j7fdqke17.a@7wd4t
    assert!(refused.contains("not as it was taken"), "{refused}");
}

#[tokio::test]
async fn an_import_keeps_the_messages_the_copy_it_replaces_has_not_read() {
    let (there, _there) = served(t0()).await;
    let run = started(&there, 1).await;
    let here = Env::open(t0()).await.unwrap();
    here.import(&run.snapshot().await.unwrap()).await.unwrap();
    let copy = here.run(search(), "r");
    copy.send("word", "word 1").await.unwrap();
    let scouted = there.run(scout(), "r.1");
    scouted.send("answer", "found 1").await.unwrap();
    there.settle().await.unwrap();
    let later = run.snapshot().await.unwrap();
    assert_eq!(here.import(&later).await.unwrap(), Imported::Continued);
    // § j7fdqke17.b@3ebkw
    let worker = here.worker((search(), scout())).preset(Preset::Script);
    worker.start().unwrap();
    here.advance(minutes(5)).await.unwrap();
    assert_eq!(copy.result().await.unwrap(), EXPECTED[..1]);
    // § end j7fdqke17.b
    // § one j7fdqke17.f@pe4et
    assert_eq!(
        here.run(scout(), "r.1").status().await.unwrap(),
        RunStatus::Cancelled
    );
}

fn counter() -> Workflow<u32> {
    Workflow::new("counter", |c: Context, input: Depth| async move {
        c.sleep(days(1)).await?;
        match input.depth {
            0 => Ok(0),
            depth => Err(c.continue_as_new(Depth { depth: depth - 1 }).await),
        }
    })
}

#[tokio::test]
async fn changes_say_which_runs_are_past_their_retention() {
    let env = Env::open(t0()).await.unwrap();
    let worker = env.worker(counter()).preset(Preset::Script);
    worker.set("retention", "1d").start().unwrap();
    let run = env
        .start(counter(), Depth { depth: 6 })
        .id("n")
        .await
        .unwrap();
    env.settle().await.unwrap();
    let first = run.changes(None).await.unwrap();
    env.advance(days(5)).await.unwrap();
    let rest = run.changes(Some(&first.cursor)).await.unwrap();
    // § jgb487yzp.c@4z6p0
    let gap = rest.gap.unwrap();
    assert_eq!(gap.after.as_deref(), Some("n"));
    let Change::Event(oldest) = &rest.items[0] else {
        panic!("{:?}", rest.items)
    };
    assert_eq!((&oldest.run, oldest.kind.as_str()), (&gap.before, "timer"));
    let whole = run.changes(None).await.unwrap();
    assert_eq!((whole.items, whole.gap.unwrap().after), (rest.items, None));
    // § end jgb487yzp.c
    run.cancel("done").await.unwrap();
    env.settle().await.unwrap();
}

#[derive(Serialize, Deserialize)]
struct Depth {
    depth: u32,
}

fn tree() -> Workflow<u32> {
    fn grow(c: Context, input: Depth) -> BoxFuture<'static, substantial::Result<u32>> {
        async move {
            if input.depth == 0 {
                return c.receive("go").await;
            }
            let mut children = Vec::new();
            for _ in 0..2 {
                let depth = input.depth - 1;
                children.push(c.start(&tree(), Depth { depth }).await?);
            }
            let mut sum = 0;
            for child in children {
                sum += child.result().await?;
            }
            Ok(sum)
        }
        .boxed()
    }
    Workflow::new("tree", grow)
}

#[tokio::test]
async fn a_worker_settles_every_run_its_work_starts() {
    let env = Env::open(t0()).await.unwrap();
    let run = env.start(tree(), Depth { depth: 3 }).await.unwrap();
    // One run at a time, so that each child is served after its parent let its place go.
    let worker = env.worker(tree()).preset(Preset::Script);
    let settled = worker.set("concurrency", "1").settle().await.unwrap();
    // § m2284agp0.a@r22t0
    assert_eq!(settled, Settled::default());
    let waiting: Vec<_> = env.runs(tree()).try_collect().await.unwrap();
    let waiting: Vec<WaitingOn> = waiting.into_iter().map(|i| i.waiting_on).collect();
    assert_eq!(waiting, vec![WaitingOn::Message; 15]);
    // § end m2284agp0.a
    run.cancel("done").await.unwrap();
    let worker = env.worker(tree()).preset(Preset::Script);
    worker.settle().await.unwrap();
    env.check().await.unwrap();
}

#[tokio::test]
async fn a_worker_that_settles_says_what_another_one_holds() {
    let env = Env::open(t0()).await.unwrap();
    let held = env.hold("look");
    let worker = || env.worker((search(), scout())).preset(Preset::Script);
    let crashed = worker().start().unwrap();
    let run = started(&env, 1).await;
    assert_eq!(held.held(), 1);
    let holder = run.holder().await.unwrap().unwrap();
    crashed.crash();
    held.release();
    let settled = worker().settle().await.unwrap();
    let [left] = &settled.held[..] else {
        panic!("{settled:?}")
    };
    assert_eq!((left.chain.as_str(), &left.worker), ("r", &holder));
    let unrest = run.snapshot().await;
    // § one r65wf3qc1.a@zam86
    assert!(matches!(&unrest, Err(Error::NotAtRest { chain, .. }) if chain == "r"));
    let wait = (left.until - env.now()).to_std().unwrap();
    env.advance(wait + Duration::from_millis(1)).await.unwrap();
    assert_eq!(worker().settle().await.unwrap(), Settled::default());
    assert_eq!(run.holder().await.unwrap(), None);
    run.cancel("done").await.unwrap();
    worker().settle().await.unwrap();
}

#[tokio::test]
async fn a_worker_that_settles_names_the_runs_held_now() {
    let env = Env::open(t0()).await.unwrap();
    let held = env.hold("look");
    let worker = || env.worker((search(), scout())).preset(Preset::Script);
    let _holder = worker().start().unwrap();
    let run = started(&env, 1).await;
    let other = worker().start().unwrap();
    env.settle().await.unwrap();
    // It saw the run held, and has let it go since.
    held.release();
    env.settle().await.unwrap();
    assert_eq!(other.settle().await.unwrap(), Settled::default());
    run.cancel("done").await.unwrap();
    env.settle().await.unwrap();
}

#[tokio::test]
async fn an_end_brought_back_is_told_where_it_is_imported() {
    let (here, _here) = served(t0()).await;
    let run = started(&here, 1).await;
    let lent = here.run(scout(), "r.1").snapshot().await.unwrap();
    let (there, _there) = served(t0()).await;
    assert_eq!(there.import(&lent).await.unwrap(), Imported::Created);
    let scouted = there.run(scout(), "r.1");
    scouted.send("answer", "found 1").await.unwrap();
    there.settle().await.unwrap();
    let back = scouted.snapshot().await.unwrap();
    assert_eq!(here.import(&back).await.unwrap(), Imported::Continued);
    run.send("word", "word 1").await.unwrap();
    here.advance(minutes(5)).await.unwrap();
    // § one j7fdqke17.e@epkss
    assert_eq!(run.result().await.unwrap(), EXPECTED[..1]);
}

#[tokio::test]
async fn a_copy_that_a_worker_holds_is_not_replaced() {
    let (there, _there) = served(t0()).await;
    let text = started(&there, 1).await.snapshot().await.unwrap();
    let env = Env::open(t0()).await.unwrap();
    let held = env.hold("look");
    let worker = env.worker((search(), scout())).preset(Preset::Script);
    let _worker = worker.start().unwrap();
    let run = started(&env, 1).await;
    let refused = env.import(&text).await;
    // § one j7fdqke17.d@5yteq
    assert!(matches!(&refused, Err(Error::NotAtRest { chain, .. }) if chain == "r"));
    held.release();
    env.settle().await.unwrap();
    run.cancel("done").await.unwrap();
    env.settle().await.unwrap();
}

#[tokio::test]
async fn lifetime_caps_a_durable_receive_at_its_absolute_deadline() {
    type Stage = substantial::Projection<u32>;
    assert!(matches!(Stage::new("."), Err(Error::InvalidArgument(_))));
    let review = Workflow::new("review", |c: Context, _: Turns| async move {
        Stage::new("stage")?.publish(&c, &42)?;
        let end = t0() + chrono::Duration::minutes(1);
        match substantial::Lifetime::STANDARD
            .receive::<String>(&c, "answer", Some(end))
            .await
        {
            Err(Error::WaitTimeout { .. }) => Ok(String::from("expired")),
            other => other,
        }
    });
    let env = Env::open(t0()).await.unwrap();
    let _worker = env
        .worker(review.clone())
        .preset(Preset::Script)
        .start()
        .unwrap();
    let run = env.start(review, Turns { turns: 0 }).await.unwrap();
    env.settle().await.unwrap();
    let first = run.changes(None).await.unwrap();
    env.advance(minutes(1)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), "expired");
    assert_eq!(
        Stage::new("stage").unwrap().read(&run).await.unwrap(),
        Some(42)
    );
    let mut invalid = Box::pin(run.watch(None, Duration::from_micros(1)));
    assert!(matches!(
        invalid.try_next().await,
        Err(Error::InvalidArgument(_))
    ));
    let mut stream = Box::pin(run.watch(Some(&first.cursor), Duration::from_secs(1)));
    assert_eq!(
        stream.try_next().await.unwrap().unwrap(),
        run.changes(Some(&first.cursor)).await.unwrap()
    );
}
