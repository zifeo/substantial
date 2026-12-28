//! Substantial's verbs in a script of Luau: each script runs in its native Luau runner and in the
//! sandbox, which end alike and record the same history.

mod memory;
mod proofs;
mod runners;
mod scripts;

use std::time::Duration;

use chrono::{TimeZone, Utc};
use runners::{Undone, both, events, native, sandboxed, told, whole};
use scripts::{ALIKE, APART, Case, ENDLESS, HISTORIES, Move};
use serde_json::json;
use substantial::testing::Env;
use substantial::{Error, Preset, Trial};

#[tokio::test]
async fn a_script_records_what_it_records_in_the_native_runner() {
    let mut apart = Vec::new();
    for Case { verb, body, moves } in HISTORIES {
        for compress in ["0", "1000,1MiB"] {
            let ran = both(body, moves, compress, true);
            let Ok((theirs, ours)) = tokio::time::timeout(Duration::from_secs(120), ran).await
            else {
                apart.push(format!("{verb}\n  never settles"));
                continue;
            };
            assert!(!theirs.ended.contains("blocked"), "{verb}: {theirs:?}");
            if ours != theirs {
                apart.push(format!("{verb}\n  native  {theirs:?}\n  sandbox {ours:?}"));
            }
        }
    }
    assert!(apart.is_empty(), "{}", apart.join("\n"));
}

#[tokio::test]
async fn a_script_ends_as_it_does_in_the_native_runner() {
    let mut apart = Vec::new();
    for body in ALIKE {
        let ran = both(body, &[], "1000,1MiB", false);
        let Ok((theirs, ours)) = tokio::time::timeout(Duration::from_secs(120), ran).await else {
            apart.push(format!("{body}\n  never settles"));
            continue;
        };
        if ours != theirs {
            apart.push(format!("{body}\n  native  {theirs:?}\n  sandbox {ours:?}"));
        }
    }
    assert!(apart.is_empty(), "{}", apart.join("\n"));
}

#[tokio::test]
async fn a_script_is_blocked_with_the_words_of_its_runner() {
    for (body, native, sandbox) in APART {
        let (theirs, ours) = both(body, &[], "1000,1MiB", false).await;
        for (told, words) in [(theirs, native), (ours, sandbox)] {
            assert!(told.ended.starts_with("blocked by "), "{body}: {told:?}");
            assert!(told.ended.ends_with(words), "{body}: {told:?}");
        }
    }
}

#[tokio::test]
async fn what_has_no_end_is_stopped_by_a_bound() {
    for body in ENDLESS {
        let undone = Undone::default();
        let flow = sandboxed(&whole(body), &undone);
        let told = told(&flow, None, &undone, &[], "1000,1MiB").await;
        assert!(
            told.ended
                .starts_with("blocked by ScriptBound: flow.luau: "),
            "{body}: {told:?}"
        );
    }
}

/// A branch that lost, or that another's failure stopped, waits for nothing anymore: its receive would
/// refuse the next one, as two that wait at once for one name.
#[tokio::test]
async fn a_branch_that_stopped_waits_for_nothing() {
    let forever = "function() return c:receive('x') end";
    let nested = format!("function() return c:all({{ {forever}, function() c:sleep(9) end }}) end");
    let saga = format!("function() return c:saga({forever}) end");
    let raced = format!("function() return c:race({{ {saga}, {nested} }}) end");
    for branch in [forever, &*nested, &*saga, &*raced] {
        for beside in [
            format!("c:race({{ {branch}, function() return 1 end }})"),
            format!("pcall(c.all, c, {{ {branch}, function() fail('No', '') end }})"),
        ] {
            let body = format!(
                "{beside}
                local ok, e = pcall(function() c:receive('x', {{ timeout = 5 }}) end)
                return e.kind"
            );
            let (theirs, ours) = both(&body, &[Move::Advance(5)], "1000,1MiB", true).await;
            assert_eq!(ours.ended, "\"WaitTimeout\"", "{body}");
            assert_eq!(ours, theirs, "{body}");
        }
    }
}

/// A handler fails on a message that came before it was bound, whatever the script makes of the error.
#[tokio::test]
async fn a_handler_that_fails_as_it_is_bound_blocks_its_run() {
    let moves = [Move::Send("r", "n", "1"), Move::Send("r", "go", "1")];
    for body in [
        "c:receive('go') c:handle('n', function(v) local x = v.y.z end) c:sleep(1)",
        "c:receive('go') pcall(function() c:handle('n', function(v) local x = v.y.z end) end)",
    ] {
        let (theirs, ours) = both(body, &moves, "1000,1MiB", false).await;
        let said = "blocked by LuauError: flow.luau:2: attempt to index";
        assert!(ours.ended.starts_with(said), "{ours:?}");
        assert_eq!(ours, theirs, "{body}");
    }
}

/// A script that does not load blocks its run with what the native runner refuses it for before any.
#[tokio::test]
async fn a_source_that_does_not_load_blocks_its_run() {
    for (source, said) in [
        (
            "\nlocal x = = 1",
            "SyntaxError: flow.luau:2: Expected identifier when parsing expression, got '='",
        ),
        ("\nerror('early')", "LuauError: flow.luau:2: early"),
        (
            "\nlocal meta = {} meta.__mode = 'v'",
            "SyntaxError: flow.luau:2: a table with weak references",
        ),
        (
            "return 1",
            "LuauError: flow.luau: the script returns a number, not its entry",
        ),
    ] {
        let undone = Undone::default();
        assert!(
            matches!(native(source, &undone), Err(Error::ConfigError(_))),
            "{source}"
        );
        let ours = told(&sandboxed(source, &undone), None, &undone, &[], "0").await;
        assert!(
            ours.ended.starts_with(&format!("blocked by {said}")),
            "{source}: {ours:?}"
        );
    }
}

/// A run stopped by a bug inside a saga goes on there once its script is corrected.
#[tokio::test]
async fn a_run_blocked_in_a_saga_goes_on_once_its_script_is_corrected() {
    let undone = Undone::default();
    let flow = |last: &str| {
        let source = format!("return c:saga(function() c:book('inn', 2) {last} end)");
        sandboxed(&whole(&source), &undone)
    };
    let env = Env::open(Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap());
    let env = env.await.unwrap();
    let wrong = flow("c:sleep(-1)");
    env.worker(&wrong).preset(Preset::Script).start().unwrap();
    let run = env.start(&wrong, json!({})).id("r").await.unwrap();
    env.settle().await.unwrap();
    env.advance(Duration::from_secs(120)).await.unwrap();
    let tried = run.try_with(flow("return 'booked'")).await.unwrap();
    assert_eq!(tried, Trial::Same);
    assert!(undone.lock().unwrap().is_empty());
    env.close().await;
}

/// The fires of a schedule, the workflow's one loop.
#[tokio::test]
async fn a_schedule_runs_alike() {
    let body = "c:schedule(function(at)
        at = c:echo(math.floor(at * 1000 + 0.5))
        c:publish('last', at)
        return at % 86400000 < 43200000
      end)
      return 'noon'";
    let undone = Undone::default();
    let flows = [
        native(&whole(body), &undone).unwrap(),
        sandboxed(&whole(body), &undone),
    ];
    let mut histories = Vec::new();
    for (flow, other) in [(&flows[0], &flows[1]), (&flows[1], &flows[0])] {
        let env = Env::open(Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap());
        let env = env.await.unwrap();
        env.worker(flow).preset(Preset::Script).start().unwrap();
        let hourly = substantial::Cron::new("0 * * * *", "UTC").unwrap();
        let run = env.schedule(flow, "tick", Some(hourly), 1).await.unwrap();
        for _ in 0..3 {
            env.settle().await.unwrap();
            let tried = run.try_with(other.clone()).await.unwrap();
            assert_eq!(tried, Trial::Same);
            env.advance(Duration::from_secs(3600)).await.unwrap();
        }
        assert_eq!(run.result().await.unwrap(), json!("noon"));
        histories.push(events(run.history().await.unwrap()));
        env.close().await;
    }
    assert_eq!(histories[0], histories[1]);
}
