//! A script called again: what it finds of the calls before, and what it does not.

use crate::common::{LIMITS, guest, script};
use crate::guests::{LANGUAGES, Language};
use guestbox::{Bound, End, World};
use serde_json::json;

/// Starts a script of `head`, its lines before the function, and of `body`.
fn start(language: &Language, head: &str, body: &str) -> (guestbox::Running, guestbox::Turn) {
    let source = format!("{head}\n{}{body}{}", language.head, language.foot);
    let input = json!({ "n": 1 });
    let script = script(language.file, &source, &input);
    let guest = guest(language.name);
    guest.start(&script, LIMITS, World::default()).unwrap()
}

#[test]
fn a_kept_script_finds_its_globals_at_the_next_call() {
    let scripts = [
        (
            "let total = 0;",
            "total += await host.echo(input.n); return total",
        ),
        (
            "local total = 0",
            "total += host:echo(input.n) return total",
        ),
        (
            "total = 0",
            " global total\n total += await host.echo(input['n'])\n return total",
        ),
    ];
    for (language, (head, body)) in LANGUAGES.iter().zip(scripts) {
        let (mut running, mut turn) = start(language, head, body);
        for (n, total) in [(1, 1), (10, 11), (100, 111)] {
            assert!(running.again(&json!({})).is_none(), "it waits");
            let id = turn.calls[0].id;
            let end = running.answer(id, Ok(n.into())).end;
            match end {
                Some(End::Done(value)) => assert_eq!(value.as_f64(), Some(f64::from(total))),
                other => panic!("{}: {other:?}", language.name),
            }
            turn = running.again(&json!({ "n": n * 10 })).unwrap();
            assert_eq!(turn.calls[0].args, [json!(n * 10)], "{}", language.name);
        }
    }
}

#[test]
fn a_kept_script_gives_up_what_its_last_call_waited_for() {
    // The second call awaits what the first one left, which nobody answers any more.
    let scripts = [
        (
            "let left;",
            "if (left) { await left; return 'answered' } left = host.never(); console.log('first')",
        ),
        // Luau has no call that its function does not wait for.
        (
            "",
            "host:race({ function() return host:never() end, function() return host:echo(1) end }) print('first') if input.again then host:never() end",
        ),
        (
            "left = None",
            " global left\n async def aside():\n  try: await host.never()\n  finally: print('freed')\n if left: await left\n left = asyncio.create_task(aside())\n await asyncio.sleep(0)\n print('first')",
        ),
    ];
    for (language, (head, body)) in LANGUAGES.iter().zip(scripts) {
        let (mut running, first) = start(language, head, body);
        let old = first.calls.iter().find(|call| call.name == "never");
        let old = old.expect("it leaves one").id;
        let mut turn = first;
        if let Some(call) = turn.calls.iter().find(|call| call.name == "echo") {
            turn = running.answer(call.id, Ok(json!(1)));
        }
        assert_eq!(turn.printed, ["first"], "{}", language.name);
        assert!(matches!(turn.end, Some(End::Done(_))), "{turn:?}");
        let turn = running.again(&json!({ "again": true })).unwrap();
        let late = running.answer(old, Ok(json!(1)));
        assert!(late.calls.is_empty() && late.end == turn.end, "{late:?}");
        if language.name != "luau" {
            match turn.end {
                Some(End::Failed { error, .. }) => assert_eq!(error.kind, "Stuck"),
                other => panic!("{}: {other:?}", language.name),
            }
        }
    }
}

#[test]
fn a_kept_script_that_breaks_its_library_never_gives_an_old_value() {
    let scripts = [
        (
            "Promise.prototype.then = Promise.resolve = JSON.parse = () => { throw new Error('broken') };",
            "return input.n",
        ),
        ("pcall = nil", "return input.n"),
        (
            "import asyncio\nasyncio.all_tasks = json = None",
            " return input['n']",
        ),
    ];
    for (language, (head, body)) in LANGUAGES.iter().zip(scripts) {
        let (mut running, first) = start(language, head, body);
        assert!(matches!(first.end, Some(End::Done(_))), "{first:?}");
        match running.again(&json!({ "n": 2 })).unwrap().end {
            Some(End::Done(value)) => assert_eq!(value.as_f64(), Some(2.0)),
            Some(End::Failed { .. }) => {}
            other => panic!("{}: {other:?}", language.name),
        }
    }
}

#[test]
fn a_kept_script_is_within_its_bounds_at_each_call() {
    let scripts = [
        (
            "const kept = [];",
            "kept.push(new Array(1e5).fill(1.5)); return 0",
        ),
        (
            "local kept = {}",
            "kept[#kept + 1] = table.create(100000, 1) return 0",
        ),
        ("kept = []", " kept.append([1.5] * 1000000)\n return 0"),
    ];
    for (language, (head, body)) in LANGUAGES.iter().zip(scripts) {
        let (mut running, _) = start(language, head, body);
        let mut last = None;
        while let Some(turn) = running.again(&json!({})) {
            last = turn.end;
        }
        let bound = Bound::Memory;
        assert!(
            matches!(last, Some(End::Stopped { bound: b, .. }) if b == bound),
            "{}",
            language.name
        );
    }
}

#[test]
fn a_script_that_failed_or_passed_a_bound_is_not_called_again() {
    let scripts = [
        ["throw new Error('no')", "for (;;);"],
        ["error('no')", "while true do end"],
        [" raise ValueError('no')", " while True: pass"],
    ];
    for (language, bodies) in LANGUAGES.iter().zip(scripts) {
        for body in bodies {
            let (mut running, turn) = start(language, "", body);
            assert!(turn.end.is_some(), "{}", language.name);
            assert!(running.again(&json!({})).is_none(), "{}", language.name);
        }
    }
}
