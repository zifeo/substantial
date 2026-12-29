//! The contract, the same for every language: each script is written once in each.

use std::time::{Duration, UNIX_EPOCH};

use crate::common::{LIMITS, Ran, guest, run_in, script};
use guestbox::{Bound, End, Failure, Limits, World};
use serde_json::json;

pub struct Language {
    pub name: &'static str,
    pub file: &'static str,
    pub head: &'static str,
    pub foot: &'static str,
}

pub const LANGUAGES: [Language; 3] = [
    Language {
        name: "javascript",
        file: "flow.js",
        head: "export default async (host, input) => {\n",
        foot: "\n}",
    },
    Language {
        name: "luau",
        file: "flow.luau",
        head: "return function(host, input)\n",
        foot: "\nend",
    },
    Language {
        name: "python",
        file: "flow.py",
        head: "import asyncio, random, time\nasync def main(host, input):\n",
        foot: "",
    },
];

/// Runs `bodies`, one for each of `LANGUAGES`, and gives each to `check` with its language's name.
fn each(bodies: [&str; 3], limits: Limits, world: impl Fn() -> World, check: impl Fn(&str, Ran)) {
    for (language, body) in LANGUAGES.iter().zip(bodies) {
        let source = format!("{}{body}{}", language.head, language.foot);
        let input = json!({ "n": 3 });
        let script = script(language.file, &source, &input);
        check(
            language.name,
            run_in(guest(language.name), &script, limits, world()),
        );
    }
}

fn given() -> World {
    World::default()
        .time(UNIX_EPOCH + Duration::from_secs(1_700_000_000))
        .seed([7; 32])
}

#[test]
fn a_script_makes_its_calls_in_a_row() {
    let bodies = [
        "let n = input.n; for (let i = 0; i < 3; i++) n = await host.double(n); return n",
        "local n = input.n for i = 1, 3 do n = host:double(n) end return n",
        " n = input['n']\n for i in range(3): n = await host.double(n)\n return n",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        assert_eq!(ran.value().as_f64(), Some(24.0), "{language}");
        assert_eq!(ran.turns.len(), 4, "{language}");
        let ids = ran.calls().iter().map(|c| c.id).collect::<Vec<_>>();
        assert_eq!(ids, [0, 1, 2], "{language}");
    });
}

#[test]
fn a_script_waits_for_all_or_for_the_first() {
    let bodies = [
        "return await Promise.all([host.double(1), host.echo('x')])",
        "return host:all({ function() return host:double(1) end, function() return host:echo('x') end })",
        " return await asyncio.gather(host.double(1), host.echo('x'))",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        assert_eq!(ran.turns[0].calls.len(), 2, "{language}");
        assert_eq!(ran.value()[1], json!("x"), "{language}");
    });
    let bodies = [
        "return await Promise.race([host.never(), host.echo('first')])",
        "return host:race({ function() return host:never() end, function() return host:echo('first') end })",
        " done, _ = await asyncio.wait([host.never(), host.echo('first')], return_when='FIRST_COMPLETED')\n return done.pop().result()",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        assert_eq!(*ran.value(), json!("first"), "{language}");
    });
}

#[test]
fn a_failure_is_caught_or_ends_the_script_with_its_call() {
    let bodies = [
        "try { await host.fail('no') } catch (e) { return [e.kind, e.message] }",
        "local ok, e = pcall(host.fail, host, 'no') return { e.kind, e.message }",
        " from guestbox import Failure\n try: await host.fail('no')\n except Failure as e: return [e.kind, e.message]",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        assert_eq!(*ran.value(), json!(["Refused", "no"]), "{language}");
    });
    let bodies = [
        "await host.echo(1); await host.fail('no')",
        "host:echo(1) host:fail('no')",
        " await host.echo(1); await host.fail('no')",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        match ran.end() {
            End::Failed { call, error } => {
                assert_eq!(
                    (*call, error.kind.as_str(), error.message.as_str()),
                    (Some(1), "Refused", "no"),
                    "{language}"
                );
            }
            other => panic!("{language}: {other:?}"),
        }
    });
}

#[test]
fn an_error_names_its_line() {
    let bodies = [
        "const a = {};\nawait host.echo(1);\nreturn a.b.c",
        "local a = {}\nhost:echo(1)\nreturn a.b.c",
        " a = None; await host.echo(1)\n return a.b",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        assert_eq!(ran.error().line, Some(4), "{language}: {:?}", ran.error());
    });
    let bodies = [
        "const a = 1;\nconst = 2",
        "local a = 1\nlocal = 2",
        " x = = 2",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        let error = ran.error();
        assert_eq!(
            (error.kind.as_str(), error.line),
            ("SyntaxError", Some(3)),
            "{language}: {error:?}"
        );
    });
}

#[test]
fn the_lines_come_with_their_turn() {
    let bodies = [
        "console.log('a'); await host.echo(1); console.log('b')",
        "print('a') host:echo(1) print('b')",
        " print('a'); await host.echo(1); print('b')",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        assert_eq!(ran.turns[0].printed, ["a"], "{language}");
        assert_eq!(ran.turns[1].printed, ["b"], "{language}");
    });
}

#[test]
fn the_time_and_the_chance_are_the_embedders() {
    let bodies = [
        "return [Math.floor(Date.now() / 1000), Math.random(), Math.random()]",
        "return { os.time(), math.random(), math.random() }",
        " return [int(time.time()), random.random(), random.random()]",
    ];
    for _ in 0..3 {
        each(bodies, LIMITS, given, |language, ran| {
            let end = ran.value();
            assert_eq!(end[0].as_f64(), Some(1_700_000_000.0), "{language}");
            assert_ne!(end[1], end[2], "{language}");
            each(bodies, LIMITS, given, |other, again| {
                assert!(other != language || again.turns == ran.turns, "{language}");
            });
        });
    }
    let bodies = [
        "return Date.now()",
        "return os.time()",
        " return time.time()",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        assert!(
            ran.error().message.contains("gives no time"),
            "{language}: {:?}",
            ran.error()
        );
    });
    let bodies = [
        "return Math.random()",
        "return math.random()",
        " return random.random()",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        assert!(
            ran.error().message.contains("gives no chance"),
            "{language}: {:?}",
            ran.error()
        );
    });
}

#[test]
fn a_function_answers_at_once() {
    let world = || {
        World::default().function("upper", |args| match args[0].as_str() {
            Some(text) => Ok(text.to_uppercase().into()),
            None => Err(Failure::new("NoText", "upper takes a text")),
        })
    };
    let bodies = [
        "try { host.upper(1) } catch (e) { return [e.kind, host.upper('a')] }",
        "local ok, e = pcall(host.upper, host, 1) return { e.kind, host:upper('a') }",
        " try: host.upper(1)\n except Exception as e: return [e.kind, host.upper('a')]",
    ];
    each(bodies, LIMITS, world, |language, ran| {
        assert_eq!(*ran.value(), json!(["NoText", "A"]), "{language}");
        assert_eq!(ran.turns.len(), 1, "{language}");
    });
}

#[test]
fn a_bound_ends_a_script_that_catches_everything() {
    let ended = |bodies, bound: Bound| {
        let limits = Limits {
            memory: 48 << 20,
            // Filling the memory takes some 100 ms.
            compute: Duration::from_millis(if bound == Bound::Compute { 100 } else { 5000 }),
            text: 1 << 20,
        };
        each(bodies, limits, World::default, |language, ran| {
            assert_eq!(*ran.bound(), bound, "{language}");
        });
    };
    ended(
        [
            "for (;;) { try { for (;;); } catch {} }",
            "while true do pcall(function() while true do end end) end",
            " while True:\n  try:\n   while True: pass\n  except BaseException: pass",
        ],
        Bound::Compute,
    );
    ended(
        [
            "const a = []; for (;;) { try { a.push(new Array(1000).fill(1)) } catch {} }",
            "local a = {} while true do pcall(function() a[#a + 1] = table.create(1000, 1) end) end",
            " a = []\n while True:\n  try: a.append([1.5] * 1000)\n  except BaseException: pass",
        ],
        Bound::Memory,
    );
    ended(
        [
            "return 'x'.repeat(2 << 20)",
            "return string.rep('x', 2 * 1024 * 1024)",
            " return 'x' * (2 << 20)",
        ],
        Bound::Text,
    );
}

#[test]
fn a_recursion_without_end_never_reaches_the_program() {
    let bodies = [
        "const f = (n) => f(n + 1) + 1; return f(0)",
        "local function f(n) return f(n + 1) + 1 end return f(0)",
        " def f(n): return f(n + 1) + 1\n return f(0)",
    ];
    each(bodies, LIMITS, World::default, |language, ran| {
        match ran.end() {
            End::Failed { .. }
            | End::Stopped {
                bound: Bound::Stack,
                ..
            } => {}
            other => panic!("{language}: {other:?}"),
        }
    });
}

#[test]
fn scripts_run_side_by_side_on_many_threads() {
    let script_of = |i: u64| (format!("{i}"), json!({ "n": i }));
    std::thread::scope(|scope| {
        for i in 0..16u64 {
            scope.spawn(move || {
                let (_, input) = script_of(i);
                for language in &LANGUAGES {
                    let body = match language.name {
                        "javascript" => "return await host.double(input.n)",
                        "python" => " return await host.double(input['n'])",
                        _ => "return host:double(input.n)",
                    };
                    let source = format!("{}{body}{}", language.head, language.foot);
                    let given = script(language.file, &source, &input);
                    let ran = run_in(guest(language.name), &given, LIMITS, World::default());
                    assert_eq!(ran.value().as_f64(), Some(i as f64 * 2.0));
                }
            });
        }
    });
}

#[test]
fn errors_without_end_stay_in_the_script() {
    let bodies = [
        "for (let i = 0; i < 1e5; i++) { try { throw new Error(i) } catch {} } return 'done'",
        "for i = 1, 100000 do pcall(error, i) end return 'done'",
        " for i in range(100000):\n  try: raise ValueError(i)\n  except ValueError: pass\n return 'done'",
    ];
    // They end, however slow the machine.
    let patient = Limits {
        compute: Duration::from_secs(20),
        ..LIMITS
    };
    each(bodies, patient, World::default, |language, ran| {
        assert_eq!(*ran.value(), json!("done"), "{language}");
    });
}

#[test]
fn a_function_is_within_the_bounds_of_the_script() {
    let limits = Limits {
        memory: 48 << 20,
        compute: Duration::from_millis(200),
        text: 1 << 20,
    };
    let busy = || {
        World::default().function("busy", |_| {
            let began = std::time::Instant::now();
            while began.elapsed() < Duration::from_millis(1) {}
            Ok(json!(null))
        })
    };
    let bodies = [
        "for (;;) host.busy()",
        "while true do host:busy() end",
        " while True: host.busy()",
    ];
    each(bodies, limits, busy, |language, ran| {
        assert_eq!(*ran.bound(), Bound::Compute, "{language}");
    });
    let bodies = [
        "host.busy('x'.repeat(2 << 20))",
        "host:busy(string.rep('x', 2 * 1024 * 1024))",
        " host.busy('x' * (2 << 20))",
    ];
    each(bodies, limits, busy, |language, ran| {
        assert_eq!(*ran.bound(), Bound::Text, "{language}");
    });
}

#[test]
fn a_bound_tells_the_line_of_a_script_of_luau() {
    let slow = Limits {
        compute: Duration::from_millis(100),
        ..LIMITS
    };
    for (body, bound, line) in [
        ("local n = 0\nwhile true do n += 1 end", Bound::Compute, 2),
        (
            "local go = coroutine.wrap(function()\n\nwhile true do end end)\ngo()",
            Bound::Compute,
            3,
        ),
        (
            "\npcall(function() while true do pcall(function() end) end end)",
            Bound::Compute,
            2,
        ),
        (
            "\nlocal s = string.rep('a', 4e6)\nstring.find(s, string.rep('a', 2e6) .. 'b', 1, true)",
            Bound::Compute,
            3,
        ),
        (
            "local t = {}\nwhile true do\ntable.insert(t, string.rep('x', 1e6) .. #t) end",
            Bound::Memory,
            3,
        ),
    ] {
        let source = format!("return function(host, input) {body}\nend");
        let input = json!(null);
        let script = script("flow.luau", &source, &input);
        let ran = run_in(guest("luau"), &script, slow, World::default());
        let end = End::Stopped {
            bound,
            line: Some(line),
        };
        assert_eq!(*ran.end(), end, "{body}");
    }
}
