//! What crosses between a script and its embedder beside its calls: what it prints, bytes, its
//! environment, and its waits.

use std::collections::BTreeMap;
use std::time::Duration;

use crate::common::{LIMITS, guest, run_in, script};
use crate::guests::LANGUAGES;
use guestbox::{Bound, End, Limits, Script, Turn, World};
use serde_json::{Value, json};

/// The first turn of `body` in each language of `LANGUAGES`, then of `shell` in a shell.
fn first(bodies: [&str; 3], shell: &str, calls: &[&str], limits: Limits) -> Vec<(String, Turn)> {
    let world = || World::default().variable("REGION", "eu").variable("n", "é");
    let start = |name: &str, file: &str, source: &str| {
        let script = Script {
            name: file,
            source,
            input: &Value::Null,
            calls,
            modules: BTreeMap::new(),
        };
        let (_, turn) = guest(name).start(&script, limits, world()).unwrap();
        (name.to_owned(), turn)
    };
    let scripts = LANGUAGES.iter().zip(bodies).map(|(language, body)| {
        let source = format!("{}{body}{}", language.head, language.foot);
        start(language.name, language.file, &source)
    });
    let mut turns: Vec<_> = scripts.collect();
    turns.push(start("shell", "flow.sh", shell));
    turns
}

fn bound(turn: &Turn) -> &Bound {
    match &turn.end {
        Some(End::Stopped { bound, .. }) => bound,
        other => panic!("{other:?}"),
    }
}

fn done(turn: &Turn) -> &Value {
    match &turn.end {
        Some(End::Done(value)) => value,
        other => panic!("{other:?}"),
    }
}

#[test]
fn what_a_script_printed_before_a_bound_comes_with_it() {
    let limits = Limits {
        compute: Duration::from_millis(200),
        ..LIMITS
    };
    let bodies = [
        "console.log('one'); console.log('two\\nthree'); for (;;);",
        "print('one') print('two\\nthree') while true do end",
        " print('one'); print('two\\nthree', end='')\n while True: pass",
    ];
    let shell = "echo one; echo two; echo three >&2; while true; do :; done";
    for (language, turn) in first(bodies, shell, &[], limits) {
        assert_eq!(*bound(&turn), Bound::Compute, "{language}");
        assert_eq!(turn.printed, ["one", "two", "three"], "{language}");
    }
}

#[test]
fn a_script_that_prints_past_its_bound_ends_with_what_fits() {
    let limits = Limits {
        text: 1000,
        ..LIMITS
    };
    let bodies = [
        "for (;;) console.log('0123456')",
        "while true do print('0123456') end",
        " while True: print('0123456')",
    ];
    let shell = "while true; do echo 0123456; done";
    for (language, turn) in first(bodies, shell, &[], limits) {
        assert_eq!(*bound(&turn), Bound::Text, "{language}");
        assert_eq!(turn.printed, ["0123456"; 125], "{language}");
    }
}

#[test]
fn bytes_cross_as_base64() {
    let bodies = [
        "return [new Uint8Array([0, 255, 1]), { at: new Uint8Array([0, 0, 255]).buffer.slice(1) }, new Uint8Array()]",
        "local a, b = buffer.fromstring('\\0\\255\\1'), buffer.fromstring('\\0\\255') return { a, { at = b }, buffer.create(0) }",
        " return [b'\\0\\xff\\1', {'at': bytearray(b'\\0\\xff')}, b'']",
    ];
    let shell = r"printf '\0\377\1'; printf '\377' >&2";
    for (language, turn) in first(bodies, shell, &[], LIMITS) {
        let expected = match language.as_str() {
            "shell" => {
                json!({ "stdout": { "base64": "AP8B" }, "stderr": { "base64": "/w==" }, "status": 0 })
            }
            _ => json!([{ "base64": "AP8B" }, { "at": { "base64": "AP8=" } }, { "base64": "" }]),
        };
        assert_eq!(*done(&turn), expected, "{language}");
    }
}

#[test]
fn a_shell_takes_bytes_as_its_input_and_as_an_answer() {
    let script = Script {
        name: "flow.sh",
        source: "od -An -tx1; printf '\\377' | page | od -An -tx1",
        input: &json!({ "base64": "AP8B" }),
        calls: &["page"],
        modules: BTreeMap::new(),
    };
    let shell = guest("shell");
    let (mut running, turn) = shell.start(&script, LIMITS, World::default()).unwrap();
    assert_eq!(turn.calls[0].args, [json!([]), json!({ "base64": "/w==" })]);
    let turn = running.answer(turn.calls[0].id, Ok(json!({ "base64": "/gA=" })));
    assert_eq!(done(&turn)["stdout"], " 00 ff 01\n fe 00\n");
}

#[test]
fn a_script_reads_the_environment_it_is_given_alone() {
    let bodies = [
        "return [process.env.REGION, process.env.n, process.env.HOME ?? null]",
        "return { os.getenv('REGION'), os.getenv('n'), os.getenv('HOME') or null }",
        " import os\n return [os.environ['REGION'], os.getenv('n'), os.environ.get('HOME')]",
    ];
    let shell = "bash -c 'printf \"%s %s\" \"$REGION\" \"$n\"'";
    for (language, turn) in first(bodies, shell, &[], LIMITS) {
        match language.as_str() {
            "shell" => assert_eq!(done(&turn)["stdout"], "eu é"),
            _ => assert_eq!(*done(&turn), json!(["eu", "é", null]), "{language}"),
        }
    }
}

#[test]
fn a_wait_needs_the_call_sleep() {
    // Luau has no wait of its own.
    let bodies = [
        "await new Promise((go) => setTimeout(go, 10))",
        "host:sleep(0.01)",
        " await asyncio.sleep(0.01)",
    ];
    let shell = "sleep 0.01 || echo \"left $?\"; sleep 0.0s && echo on";
    for (language, turn) in first(bodies, shell, &[], LIMITS) {
        match &turn.end {
            Some(End::Failed { error, .. }) => {
                assert!(error.message.contains("sleep"), "{language}: {error:?}");
            }
            Some(End::Done(end)) if language == "shell" => {
                assert_eq!(end["stdout"], "left 1\non\n");
                let said = end["stderr"].as_str().unwrap();
                assert!(said.contains("needs the call `sleep`"), "{said}");
            }
            other => panic!("{language}: {other:?}"),
        }
    }
    let shell = "sleep 0.01; echo on";
    for (language, turn) in first(bodies, shell, &["sleep"], LIMITS) {
        assert_eq!(turn.calls[0].name, "sleep", "{language}");
    }
}

#[test]
fn a_kept_script_keeps_its_environment() {
    let source = "export default () => { return (process.env.n = `${process.env.n}1`) }";
    let script = script("flow.js", source, &Value::Null);
    let world = World::default().variable("n", "0");
    let (mut running, _) = guest("javascript").start(&script, LIMITS, world).unwrap();
    let turn = running.again(&Value::Null).unwrap();
    assert_eq!(*done(&turn), json!("011"));
    let anew = run_in(guest("javascript"), &script, LIMITS, World::default());
    assert_eq!(*anew.value(), json!("undefined1"));
}

#[test]
fn a_script_is_checked_and_not_called() {
    let script = |file: &'static str, source: &'static str, module: &'static str| Script {
        name: file,
        source,
        input: &Value::Null,
        calls: &["echo"],
        modules: BTreeMap::from([("own", module)]),
    };
    let check = |language: &str, script: &Script<'_>| {
        guest(language)
            .check(script, LIMITS, World::default())
            .unwrap()
    };
    let right = [
        (
            "javascript",
            script(
                "f.js",
                "import x from 'own'; export default (host) => host.echo(x)",
                "export default 1",
            ),
        ),
        (
            "luau",
            script(
                "f.luau",
                "local x = require('own') return function(host) host:echo(x) end",
                "return 1",
            ),
        ),
        (
            "python",
            script(
                "f.py",
                "import own\nasync def main(host, input): await host.echo(own.x)",
                "x = 1",
            ),
        ),
        ("shell", script("f.sh", "echo | nothing", "")),
    ];
    for (language, script) in &right {
        assert_eq!(
            check(language, script),
            End::Done(Value::Null),
            "{language}"
        );
    }
    let wrong = [
        (
            "javascript",
            "f.js",
            "\nexport default (",
            "export default 1",
            Some(2),
            "",
        ),
        (
            "javascript",
            "f.js",
            "\nnothing()",
            "export default 1",
            Some(2),
            "nothing",
        ),
        (
            "javascript",
            "f.js",
            "\nexport const a = 1",
            "export default 1",
            Some(2),
            "no default function",
        ),
        (
            "javascript",
            "f.js",
            "export default 1;\n// not a function\n",
            "export default 1",
            Some(1),
            "no default function",
        ),
        (
            "javascript",
            "f.js",
            "const x = 'export default';\nexport { x as default };\n// export default",
            "export default 1",
            Some(2),
            "no default function",
        ),
        (
            "javascript",
            "f.js",
            "// 🐈\u{2028}/*\r*/export { default } from 'own';\r\n",
            "export default 1",
            Some(3),
            "no default function",
        ),
        (
            "javascript",
            "f.js",
            "export default () => 1",
            "\n)",
            None,
            "own:2: ",
        ),
        ("luau", "f.luau", "\nlocal = 1", "return 1", Some(2), ""),
        ("luau", "f.luau", "\nnothing()", "return 1", Some(2), "nil"),
        (
            "luau",
            "f.luau",
            "\nreturn 1",
            "return 1",
            Some(2),
            "not its entry",
        ),
        (
            "luau",
            "f.luau",
            "return function() end",
            "\n)",
            None,
            "own:2: ",
        ),
        ("python", "f.py", "\nx = = 1", "x = 1", Some(2), ""),
        ("python", "f.py", "\nnothing()", "x = 1", Some(2), "nothing"),
        (
            "python",
            "f.py",
            "\nx = 1",
            "x = 1",
            Some(2),
            "async def main",
        ),
        (
            "python",
            "f.py",
            "main = 1\n# main = 2\n",
            "x = 1",
            Some(1),
            "async def main",
        ),
        (
            "python",
            "f.py",
            "import own",
            "import script\nscript.main = 1",
            Some(1),
            "async def main",
        ),
        (
            "python",
            "f.py",
            "async def main(host, input): pass\nglobals().clear()",
            "x = 1",
            Some(2),
            "async def main",
        ),
        (
            "python",
            "f.py",
            "async def main(host, input): pass\nmain = 1\nif False:\n    main = 2",
            "x = 1",
            Some(2),
            "async def main",
        ),
        (
            "python",
            "f.py",
            "async def main(host, input): pass",
            "\n)",
            None,
            "(own, line 2)",
        ),
        ("shell", "f.sh", "if true; then", "", None, ""),
    ];
    for (language, file, source, module, line, said) in wrong {
        match check(language, &script(file, source, module)) {
            End::Failed { error, .. } => {
                assert!(error.message.contains(said), "{source}: {error:?}");
                assert!(line.is_none() || error.line == line, "{source}: {error:?}");
            }
            other => panic!("{source}: {other:?}"),
        }
    }
}

#[test]
fn a_call_tells_its_line() {
    let bodies = [
        "const f = () => host.echo(1);\nawait Promise.resolve();\nawait f()",
        "local f = function() return host:echo(1) end\nlocal go = coroutine.wrap(f)\ngo()",
        " f = lambda: host.echo(1)\n await asyncio.sleep(0)\n await f()",
    ];
    let lines = first(bodies, "echo", &["echo", "sleep"], LIMITS);
    for ((language, turn), line) in lines.iter().zip([Some(2), Some(2), Some(3), None]) {
        let told = turn.calls.first().map(|call| call.line);
        assert_eq!(told.unwrap_or_default(), line, "{language}");
    }
}
