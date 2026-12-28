//! One script taken through what a long run meets: compressed at every turn, killed at every store
//! operation, followed change by change, and copied from one namespace to another in the middle.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use chrono::{TimeZone, Utc};
use common::{LONG, script};
use serde_json::{Value, json};
use substantial as s;
use substantial::__internal::{
    self as internal, Capabilities, Cas, Create, ListWait, Listing, MemoryStore, Object, Store,
    StoreFuture,
};
use substantial::luau::{Kit, Limits};
use substantial::testing::Env;
use substantial::{Change, Error, HistoryEvent, Imported, RunStatus, Trial};

/// Each turn runs a command and starts two scouts at once; the first to answer has the other
/// cancelled. A third child, of the first turn, is awaited at the last.
const SEARCH: &str = r#"
    return function(c, input)
      for state in c:iterate({ turn = 0, notes = {}, long = "" }) do
        state.turn += 1
        local id = `{c:chain()}.{state.turn}`
        if state.turn == 1 then
          state.long = c:start("scout", { ask = "long" }, { id = `{c:chain()}.long` }):chain()
        end
        local head = c:sh(`head {state.turn}`)
        local fast = c:start("scout", { ask = "fast" }, { id = `{id}.fast` })
        local slow = c:start("scout", { ask = "slow" }, { id = `{id}.slow` })
        c:wait_until(function() return fast:done() or slow:done() end)
        slow:cancel("the other answered")
        local ok, e = pcall(function() return slow:result() end)
        c:sleep(minutes(5))
        local note = { head = head, fast = fast:result(), slow = e.status, word = c:receive("word") }
        table.insert(state.notes, note)
        c:publish("notes", state.notes)
        if state.turn == input.turns then
          return { notes = state.notes, long = c:child(state.long):result() }
        end
      end
    end
"#;

type Ran = Arc<Mutex<Vec<String>>>;

fn kit(ran: &Ran) -> Kit {
    let limits = Limits {
        memory: 32 << 20,
        code_time: Duration::from_secs(5),
    };
    let ran = ran.clone();
    Kit::new(limits).step("sh", move |command: String| {
        ran.lock().unwrap().push(command.clone());
        async move { Ok::<_, anyhow::Error>(format!("ran {command}")) }
    })
}

fn search(ran: &Ran) -> s::Workflow<Value> {
    let script = kit(ran).script("search.luau", SEARCH).unwrap();
    script.workflow("search")
}

fn scout() -> s::Workflow<Value> {
    s::Workflow::new("scout", |c: s::Context, _: Value| async move {
        c.receive::<Value>("answer").await
    })
}

fn expected(turns: u32) -> Value {
    let note = |turn: u32| {
        json!({
            "head": format!("ran head {turn}"), "fast": format!("fast {turn}"),
            "slow": "cancelled", "word": format!("word {turn}"),
        })
    };
    let notes: Vec<Value> = (1..=turns).map(note).collect();
    json!({ "notes": notes, "long": "at last" })
}

async fn opened() -> Env {
    let t0 = Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap();
    Env::open(t0).await.unwrap()
}

/// Serves both workflows, every loop compressed at each of its turns.
fn serve(env: &Env, ran: &Ran) {
    env.worker(vec![search(ran), scout()])
        .preset(s::Preset::Script)
        .set("continue_as_new_after", "0")
        .start()
        .unwrap();
}

/// What the world does in turn `turn`, in four moves, each followed by a settle.
async fn moves(env: &Env, turn: u32, step: u32) {
    let scouted = |id: &str| env.run(scout(), &format!("r.{turn}.{id}"));
    match step {
        0 => {
            let fast = scouted("fast");
            fast.send("answer", format!("fast {turn}")).await.unwrap();
        }
        1 => {
            let run = env.run(scout(), "r");
            run.send("word", format!("word {turn}")).await.unwrap();
        }
        2 if turn == 2 => {
            let long = env.run(scout(), "r.long");
            long.send("answer", "at last").await.unwrap();
        }
        2 => {}
        _ => env.advance(s::minutes(5)).await.unwrap(),
    }
    env.settle().await.unwrap();
}

#[tokio::test]
async fn a_loop_compressed_at_every_turn_starts_cancels_and_records() {
    let (env, ran) = (opened().await, Ran::default());
    serve(&env, &ran);
    let run = env.start(&search(&ran), json!({ "turns": 3 }));
    let run = run.id("r").await.unwrap();
    env.settle().await.unwrap();
    for turn in 1..=3 {
        for step in 0..4 {
            moves(&env, turn, step).await;
        }
    }
    assert_eq!(run.result().await.unwrap(), expected(3));
    assert_eq!(*ran.lock().unwrap(), ["head 1", "head 2", "head 3"]);
    env.check().await.unwrap();
}

/// A store that a process killed after `left` operations reaches no more: the last one is
/// performed or not, `lands`, and nobody reads its answer.
struct Dying {
    inner: Arc<dyn Store>,
    left: AtomicI64,
    lands: bool,
}

impl Dying {
    async fn alive<T>(&self, op: impl Future<Output = T>) -> T {
        match self.left.fetch_sub(1, Ordering::SeqCst) {
            2.. => op.await,
            left => {
                if left == 1 && self.lands {
                    op.await;
                }
                std::future::pending().await
            }
        }
    }
}

impl Store for Dying {
    fn capabilities(&self) -> Capabilities {
        self.inner.capabilities()
    }
    fn open(&self) -> futures::future::BoxFuture<'_, s::Result<()>> {
        self.inner.open()
    }
    fn create<'a>(&'a self, k: &'a str, b: Bytes, e: Option<u32>) -> StoreFuture<'a, Create> {
        Box::pin(self.alive(self.inner.create(k, b, e)))
    }
    fn cas<'a>(
        &'a self,
        k: &'a str,
        b: Bytes,
        etag: &'a str,
        e: Option<u32>,
    ) -> StoreFuture<'a, Cas> {
        Box::pin(self.alive(self.inner.cas(k, b, etag, e)))
    }
    fn check_expiry<'a>(
        &'a self,
        days: &'a [u32],
    ) -> futures::future::BoxFuture<'a, s::Result<()>> {
        self.inner.check_expiry(days)
    }
    fn get<'a>(&'a self, k: &'a str) -> StoreFuture<'a, Option<Object>> {
        Box::pin(self.alive(self.inner.get(k)))
    }
    fn list<'a>(
        &'a self,
        p: &'a str,
        after: Option<&'a str>,
        max: u32,
        wait: Option<ListWait>,
    ) -> StoreFuture<'a, Listing> {
        Box::pin(self.alive(self.inner.list(p, after, max, wait)))
    }
    fn delete<'a>(&'a self, k: &'a str) -> StoreFuture<'a, ()> {
        Box::pin(self.alive(self.inner.delete(k)))
    }
}

/// The commands whose outcome a history of `chain` holds.
async fn recorded(sub: &s::Substantial, chain: &str) -> BTreeSet<String> {
    let changes = sub.run(scout(), chain).changes(None).await.unwrap();
    let events = changes.items.into_iter().filter_map(|c| match c {
        Change::Event(e) if e.kind == "step" => e.data["args"][0].as_str().map(str::to_owned),
        _ => None,
    });
    events.collect()
}

/// The run goes on by messages sent beforehand, so that one worker takes it to its end, or as far
/// as it lives. True once a worker ended it before it was to die.
async fn killed(after: i64, lands: bool) -> bool {
    let store = Arc::new(MemoryStore::open(&format!("killed-{after}-{lands}")).unwrap());
    let sub = internal::create(store.clone()).await.unwrap();
    let ran = Ran::default();
    let source = SEARCH.replace("c:sleep(minutes(5))", "c:sleep(0.001)");
    let flow = |ran: &Ran| {
        kit(ran)
            .script("search.luau", &source)
            .unwrap()
            .workflow("search")
    };
    let quick = s::Workflow::new("scout", |c: s::Context, input: Value| async move {
        match input["ask"].as_str() {
            Some("slow") => c.receive::<Value>("answer").await,
            Some("long") => Ok(json!("at last")),
            _ => {
                let turn = c.chain().split('.').nth(1).unwrap_or_default().to_owned();
                Ok(json!(format!("fast {turn}")))
            }
        }
    });
    let run = sub.start(&flow(&ran), json!({ "turns": 2 }));
    let run = run.id("r").await.unwrap();
    for turn in 1..=2 {
        run.send("word", format!("word {turn}")).await.unwrap();
    }
    let served = |sub: &s::Substantial, ran: &Ran| {
        script(sub, vec![flow(ran), quick.clone()]).set("continue_as_new_after", "0")
    };
    let dying = Arc::new(Dying {
        inner: store.clone(),
        left: AtomicI64::new(after),
        lands,
    });
    let first = internal::open_store(dying.clone()).await;
    // Its opening is not what dies here.
    let doomed = match first {
        Ok(doomed) => doomed,
        Err(e) => panic!("{e}"),
    };
    let worker = served(&doomed, &ran).start().unwrap();
    let ended = tokio::select! {
        ended = run.result() => { assert_eq!(ended.unwrap(), expected(2)); true }
        () = async {
            while dying.left.load(Ordering::SeqCst) > 0 {
                tokio::time::sleep(Duration::from_micros(200)).await;
            }
            // What it did besides the store, a step in flight, goes no further either.
            tokio::time::sleep(Duration::from_millis(5)).await;
        } => false,
    };
    std::mem::forget(worker);
    let (before, again) = (recorded(&sub, "r").await, Ran::default());
    // Past the lease of the dead worker.
    let ahead = Arc::new(AtomicI64::new(120_000));
    let builder = served(&sub, &again);
    let second = internal::shifted(builder, ahead).start().unwrap();
    let result = run.result().timeout(LONG).await;
    assert_eq!(result.unwrap(), expected(2), "killed after {after}");
    let again: BTreeSet<String> = again.lock().unwrap().iter().cloned().collect();
    let twice: Vec<&String> = again.intersection(&before).collect();
    assert!(
        twice.is_empty(),
        "killed after {after}: {twice:?} ran again"
    );
    second.shutdown().await.unwrap();
    ended
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn killed_at_any_store_operation_it_ends_the_same_and_repeats_no_recorded_step() {
    // The opening takes a few operations, then the run some hundreds: every one in turn, by
    // batches, until a worker lives long enough to end it.
    for lands in [true, false] {
        let mut after = 30;
        loop {
            let batch = (after..after + 24).map(|n| tokio::spawn(killed(n, lands)));
            let ended = futures::future::try_join_all(batch).await.unwrap();
            if ended.iter().all(|ended| *ended) {
                break;
            }
            after += 24;
            assert!(after < 2_000, "no worker ends the run");
        }
        assert!(
            after > 100,
            "{after} operations are too few to be the run's"
        );
    }
}

/// The events of each run of a chain, as a viewer keeps them.
#[derive(Default, PartialEq, Debug)]
struct View(Vec<(String, Vec<HistoryEvent>)>);

impl View {
    fn apply(&mut self, change: Change, run_of: impl Fn(&HistoryEvent) -> String) {
        match change {
            Change::Event(e) => {
                let run = run_of(&e);
                match self.0.last_mut() {
                    Some((last, events)) if *last == run => events.push(e),
                    _ => self.0.push((run, vec![e])),
                }
            }
            Change::Rewound { run, history } => {
                self.0.pop();
                self.0.push((run, history));
            }
        }
    }
}

#[tokio::test]
async fn a_view_built_change_by_change_is_the_one_built_at_once() {
    let (env, ran) = (opened().await, Ran::default());
    serve(&env, &ran);
    let run = env.start(&search(&ran), json!({ "turns": 3 }));
    let run = run.id("r").await.unwrap();
    let (mut view, mut cursor) = (View::default(), None::<String>);
    let mut follow = async |view: &mut View| {
        let changes = run.changes(cursor.as_deref()).await.unwrap();
        assert_eq!(changes.gap, None);
        for change in changes.items {
            view.apply(change, |e| e.run.clone());
        }
        cursor = Some(changes.cursor);
    };
    env.settle().await.unwrap();
    for turn in 1..=3 {
        for step in 0..4 {
            follow(&mut view).await;
            moves(&env, turn, step).await;
        }
    }
    follow(&mut view).await;
    assert_eq!(run.status().await.unwrap(), RunStatus::Completed);
    // Reset to its tenth event, the last run plays its end again.
    let kept = 10;
    run.retry().keep(kept).await.unwrap();
    env.settle().await.unwrap();
    follow(&mut view).await;
    let mut whole = View::default();
    for change in run.changes(None).await.unwrap().items {
        whole.apply(change, |e| e.run.clone());
    }
    assert_eq!(view, whole);
    let (_, last) = view.0.last().unwrap();
    let history = run.history().await.unwrap();
    assert_eq!(last[..kept as usize], history[..kept as usize]);
    let own: Vec<_> = view.0.iter().flat_map(|(_, e)| e.clone()).collect();
    assert!(own.ends_with(&history[kept as usize..]));
    assert_eq!(
        view.0
            .iter()
            .filter(|(_, e)| e.iter().any(|e| e.kind == "continued"))
            .count(),
        2
    );
}

/// Every store's keys and what they hold that is no lease, queue or etag: the history of each run.
async fn told(env: &Env, chains: &[&str]) -> BTreeMap<String, Vec<(String, Value)>> {
    let mut told = BTreeMap::new();
    for chain in chains {
        let run = env.run(scout(), chain);
        let Ok(history) = run.history().await else {
            continue;
        };
        // The id of a message sent here or there is its sender's.
        let event = |mut e: HistoryEvent| {
            if e.kind == "message" {
                e.data["id"] = Value::Null;
            }
            (e.kind, e.data)
        };
        let events = history.into_iter().map(event).collect();
        told.insert((*chain).to_owned(), events);
    }
    told
}

/// Stopped in the second turn: `r.2.fast` ended, `r.2.slow` was cancelled, `r.long` is awaited, a
/// timer runs, and `word` is not read.
async fn stopped() -> (Env, Ran, String) {
    let (env, ran) = (opened().await, Ran::default());
    serve(&env, &ran);
    let start = env.start(&search(&ran), json!({ "turns": 2 }));
    start.id("r").await.unwrap();
    env.settle().await.unwrap();
    for step in 0..4 {
        moves(&env, 1, step).await;
    }
    moves(&env, 2, 0).await;
    let run = env.run(scout(), "r");
    run.send("word", "word 2").await.unwrap();
    let snapshot = run.snapshot().await.unwrap();
    (env, ran, snapshot)
}

/// Another namespace, at the time of `there`, served by a worker of its own.
async fn elsewhere(there: &Env) -> (Env, Ran) {
    let (env, ran) = (Env::open(there.now()).await.unwrap(), Ran::default());
    serve(&env, &ran);
    (env, ran)
}

#[tokio::test]
async fn a_run_copied_in_the_middle_of_a_turn_goes_on_the_same() {
    let (there, _, snapshot) = stopped().await;
    let (here, ran) = elsewhere(&there).await;
    assert_eq!(here.import(&snapshot).await.unwrap(), Imported::Created);
    for env in [&there, &here] {
        env.settle().await.unwrap();
    }
    let chains = [
        "r", "r.long", "r.1.fast", "r.1.slow", "r.2.fast", "r.2.slow",
    ];
    for env in [&there, &here] {
        for step in 2..4 {
            moves(env, 2, step).await;
        }
        let run = env.run(search(&ran), "r");
        assert_eq!(run.result().await.unwrap(), expected(2));
    }
    // The children of the first turn, whose end is consumed, stay behind.
    let (mut theirs, ours) = (told(&there, &chains).await, told(&here, &chains).await);
    theirs.retain(|chain, _| !chain.starts_with("r.1.") && !chain.starts_with("r.2."));
    assert_eq!(ours, theirs);
    assert!(ran.lock().unwrap().is_empty(), "a step ran again");
    // Back where it came from: the copy that went on replaces nothing it does not go on from.
    let end = here.run(scout(), "r").snapshot().await.unwrap();
    let late = opened().await;
    assert_eq!(late.import(&snapshot).await.unwrap(), Imported::Created);
    assert_eq!(late.import(&end).await.unwrap(), Imported::Continued);
    assert_eq!(late.import(&end).await.unwrap(), Imported::Unchanged);
    let run = late.run(search(&ran), "r");
    assert_eq!(run.result().await.unwrap(), expected(2));
}

#[tokio::test]
async fn an_import_stopped_halfway_is_finished_by_another() {
    let (there, _, snapshot) = stopped().await;
    let sub = internal::create(Arc::new(MemoryStore::open("whole").unwrap()));
    let sub = sub.await.unwrap();
    sub.import(&snapshot).await.unwrap();
    let whole = sub.run(scout(), "r").snapshot().await.unwrap();
    let mut stopped = 0;
    for after in 1..100 {
        for lands in [false, true] {
            let name = format!("half-{after}-{lands}");
            let store = Arc::new(MemoryStore::open(&name).unwrap());
            let sub = internal::create(store.clone()).await.unwrap();
            let left = AtomicI64::new(i64::MAX);
            let dying = Arc::new(Dying {
                inner: store,
                left,
                lands,
            });
            let doomed = internal::open_store(dying.clone()).await.unwrap();
            dying.left.store(after, Ordering::SeqCst);
            tokio::select! {
                biased;
                done = doomed.import(&snapshot) => {
                    assert_eq!(done.unwrap(), Imported::Created);
                    assert!(stopped > 10, "{stopped}");
                    return there.close().await;
                }
                () = tokio::time::sleep(Duration::from_millis(5)) => stopped += 1,
            }
            // § j7fdqke17.c@3b1rg
            sub.import(&snapshot).await.unwrap();
            let copy = sub.run(scout(), "r").snapshot().await.unwrap();
            assert_eq!(copy, whole, "stopped after {after}");
            // § end j7fdqke17.c
        }
    }
    panic!("the import never ends");
}

#[tokio::test]
async fn copies_that_went_separate_ways_are_refused_where_they_part() {
    let (there, _, snapshot) = stopped().await;
    let (here, _) = elsewhere(&there).await;
    here.import(&snapshot).await.unwrap();
    // Each goes on with another answer.
    let at = there.run(scout(), "r.long");
    at.send("answer", "there").await.unwrap();
    there.settle().await.unwrap();
    let at = here.run(scout(), "r.long");
    at.send("answer", "here").await.unwrap();
    here.settle().await.unwrap();
    let theirs = there.run(scout(), "r").snapshot().await.unwrap();
    let before = here.run(scout(), "r").snapshot().await.unwrap();
    let Err(Error::ImportRefused(apart)) = here.import(&theirs).await else {
        panic!("another history was imported");
    };
    let held = here.run(scout(), &apart.chain).history().await.unwrap();
    let event = apart.event.unwrap() as usize;
    assert_eq!(apart.held.as_ref().unwrap().data, held[event].data);
    assert_ne!(apart.held, apart.given);
    let shown = apart.to_string();
    assert!(shown.contains("here") && shown.contains("there"), "{shown}");
    assert_eq!(here.run(scout(), "r").snapshot().await.unwrap(), before);
    // An older one, too: what the copy here did since would be lost.
    let refused = here.import(&snapshot).await;
    assert!(
        matches!(refused, Err(Error::ImportRefused(_))),
        "{refused:?}"
    );
}

#[tokio::test]
async fn new_code_is_tried_on_a_run_without_running_anything() {
    let (env, ran, _) = stopped().await;
    let before = env.run(scout(), "r").snapshot().await.unwrap();
    let commands = ran.lock().unwrap().len();
    let run = env.run(scout(), "r");
    let tried = async |source: String| {
        let script = kit(&ran).script("search.luau", &source).unwrap();
        run.try_with(script.workflow("search")).await.unwrap()
    };
    // § ct30ppb06@zkn27
    assert_eq!(tried(SEARCH.to_owned()).await, Trial::Same);
    // What comes after the history is new code's own.
    let after = SEARCH.replace(
        "c:publish(\"notes\", state.notes)",
        "c:publish(\"all\", state)",
    );
    assert_eq!(tried(after).await, Trial::Same);
    // § ct30ppb06.a@n7g8e
    for (old, new, told) in [
        (
            "`head {state.turn}`",
            "`tail {state.turn}`",
            ["tail 2", "head 2"],
        ),
        ("ask = \"fast\"", "ask = \"quick\"", ["quick", "fast"]),
        (
            "slow:cancel(\"the other answered\")",
            "slow:cancel(\"late\")",
            ["late", "the other answered"],
        ),
        ("c:sleep(minutes(5))", "c:uuid()", ["Timer", "did not make"]),
    ] {
        let Trial::Differs(f) = tried(SEARCH.replace(old, new)).await else {
            panic!("{new} is not told");
        };
        for text in told {
            assert!(f.message.contains(text), "{new}: {}", f.message);
        }
        let line = SEARCH.lines().position(|l| l.contains(old)).unwrap() + 1;
        let place = format!("search.luau:{line}: ");
        assert!(f.message.starts_with(&place), "{new}: {}", f.message);
    }
    // § end ct30ppb06.a
    let other = kit(&ran).script("search.luau", SEARCH).unwrap();
    let other = run.try_with(other.workflow("other")).await;
    assert!(matches!(other, Err(Error::InvalidArgument(_))), "{other:?}");
    let broken = SEARCH.replace("local fast = c:start", "local fast = c:begin");
    let Trial::Fails(f) = tried(broken).await else {
        panic!("a script that fails is not told");
    };
    assert_eq!(
        f.message,
        "search.luau:10: attempt to call missing method 'begin' of table"
    );
    assert_eq!(ran.lock().unwrap().len(), commands, "a step ran");
    assert_eq!(env.run(scout(), "r").snapshot().await.unwrap(), before);
    // § end ct30ppb06
}
