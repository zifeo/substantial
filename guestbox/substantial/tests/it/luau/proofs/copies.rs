//! Copied to another namespace in the middle of a turn, and tried with new code there.

use super::killed::Dying;
use super::*;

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
            sub.import(&snapshot).await.unwrap();
            let copy = sub.run(scout(), "r").snapshot().await.unwrap();
            assert_eq!(copy, whole, "stopped after {after}");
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
        let script = kit(&ran).workflow("search", "search.luau", &source);
        run.try_with(script).await.unwrap()
    };
    assert_eq!(tried(SEARCH.to_owned()).await, Trial::Same);
    // What comes after the history is new code's own.
    let after = SEARCH.replace(
        "c:publish(\"notes\", state.notes)",
        "c:publish(\"all\", state)",
    );
    assert_eq!(tried(after).await, Trial::Same);
    // The arguments of a step are not compared and no line is told: Substantial takes both from its
    // own runners alone.
    for (old, new, told) in [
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
    }
    let other = kit(&ran).workflow("other", "search.luau", SEARCH);
    let other = run.try_with(other).await;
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
}
