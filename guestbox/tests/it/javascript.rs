//! The JavaScript guest: its language, its calls, its errors and what it reads of the world.

use std::time::{Duration, UNIX_EPOCH};

use crate::common::{LIMITS, Ran, javascript, run_in, script};
use guestbox::{End, Failure, Limits, World};
use serde_json::{Value, json};

fn run_with(source: &str, input: Value, limits: Limits, world: World) -> Ran {
    run_in(
        javascript(),
        &script("flow.js", source, &input),
        limits,
        world,
    )
}

fn run(body: &str) -> Ran {
    run_with(
        &format!("export default async (host, input) => {{\n{body}\n}}"),
        Value::Null,
        LIMITS,
        World::default(),
    )
}

#[test]
fn a_script_calls_waits_and_ends() {
    let ran = run("let n = 1; for (let i = 0; i < 5; i++) n = await host.double(n); return { n }");
    assert_eq!(*ran.value(), json!({ "n": 32 }));
    assert_eq!(ran.turns.len(), 6);
    assert_eq!(
        ran.calls().iter().map(|c| c.id).collect::<Vec<_>>(),
        [0, 1, 2, 3, 4]
    );
}

#[test]
fn all_and_race_are_both_said() {
    let ran = run("return Promise.all([host.double(1), host.double(2), host.echo('x')])");
    assert_eq!(*ran.value(), json!([2, 4, "x"]));
    assert_eq!(ran.turns[0].calls.len(), 3);
    let ran = run("return Promise.race([host.never(), host.echo('first')])");
    assert_eq!(*ran.value(), json!("first"));
    let ran = run(
        "const slept = host.sleep(1).then(() => 'slept'), lost = host.echo('kept');
         const won = await Promise.race([slept, lost]);
         return [won, await lost]",
    );
    assert_eq!(*ran.value(), json!(["slept", "kept"]));
}

#[test]
fn the_answers_come_in_the_order_the_embedder_chooses() {
    let source = "export default async (host) => { const order = []; \
        await Promise.all(['a', 'b'].map((x) => host.echo(x).then((v) => order.push(v)))); return order }";
    let input = Value::Null;
    let (mut running, _) =
        (javascript().start(&script("flow.js", source, &input), LIMITS, World::default())).unwrap();
    assert_eq!(running.answer(1, Ok("b".into())).end, None);
    let turn = running.answer(0, Ok("a".into()));
    assert_eq!(turn.end, Some(End::Done(json!(["b", "a"]))));
    assert_eq!(running.answer(0, Ok("again".into())).end, turn.end);
}

#[test]
fn a_replay_with_the_same_answers_makes_the_same_calls() {
    let source = "export default async (host, input) => {
        const seen = new Set([{ a: 1 }, () => 1, Symbol('x')]);
        const at = [Date.now(), Math.random(), new Date().toISOString(), seen.size];
        for (let i = 0; i < 20; i++) at.push(await host.double(Math.random()));
        return at;
    }";
    let at = UNIX_EPOCH + Duration::from_millis(1_700_000_000_123);
    let world = |seed| World::default().time(at).seed([seed; 32]);
    let first = run_with(source, Value::Null, LIMITS, world(3));
    assert_eq!(first.value()[0], json!(1_700_000_000_123u64));
    assert_eq!(first.value()[2], json!("2023-11-14T22:13:20.123Z"));
    for _ in 0..20 {
        assert_eq!(
            run_with(source, Value::Null, LIMITS, world(3)).turns,
            first.turns
        );
    }
    let other = run_with(source, Value::Null, LIMITS, world(4));
    assert_ne!(other.value()[1], first.value()[1]);
}

#[test]
fn a_time_or_a_chance_not_given_is_an_error_that_says_so() {
    for (read, what) in [
        ("Date.now()", "time"),
        ("new Date()", "time"),
        ("Date()", "time"),
        ("Math.random()", "chance"),
    ] {
        let ran = run(&format!("return String({read})"));
        assert_eq!(
            ran.error().message,
            format!("the embedder gives no {what}"),
            "{read}"
        );
    }
    let ran = run(
        "return [new Date(0).toISOString(), Date.UTC(2020, 1), Date.name, new Date(5) instanceof Date]",
    );
    assert_eq!(
        *ran.value(),
        json!([
            "1970-01-01T00:00:00.000Z",
            1_580_515_200_000u64,
            "Date",
            true
        ])
    );
}

#[test]
fn a_failure_is_caught_or_names_its_call() {
    let ran = run(
        "try { await host.fail('no') } catch (e) { return [e.kind, e.message, e instanceof Failure, e instanceof Error] }",
    );
    assert_eq!(*ran.value(), json!(["Refused", "no", true, true]));
    let ran = run("await host.echo(1);\nawait host.fail('no')");
    match ran.end() {
        End::Failed {
            call: Some(1),
            error,
        } => assert_eq!(error.kind, "Refused"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn an_error_of_the_script_says_its_class_and_its_line() {
    let ran = run("const a = 1;\nawait host.echo(1);\nreturn a.b.c");
    let error = ran.error();
    assert_eq!(
        (error.kind.as_str(), error.line),
        ("TypeError", Some(4)),
        "{error:?}"
    );
    let ran = run_with(
        "export default async () => {\n  let = ;\n}",
        Value::Null,
        LIMITS,
        World::default(),
    );
    let error = ran.error();
    assert_eq!(
        (error.kind.as_str(), error.line),
        ("SyntaxError", Some(2)),
        "{error:?}"
    );
    let ran = run("throw 'a text'");
    assert_eq!(ran.error().message, "a text");
    let ran = run_with("export const a = 1", Value::Null, LIMITS, World::default());
    assert_eq!(
        ran.error().message,
        "the script exports no default function"
    );
    let ran = run("class Mine extends Error { name = 'Mine' }\nthrow new Mine('own')");
    assert_eq!(ran.error().kind, "Mine");
}

#[test]
fn a_value_json_cannot_write_is_named() {
    for (value, what) in [
        (
            "{ a: NaN }",
            "argument 1 of echo holds NaN at \"a\", which JSON cannot write",
        ),
        (
            "[1, Infinity]",
            "argument 1 of echo holds Infinity at \"1\", which JSON cannot write",
        ),
        (
            "new Map()",
            "argument 1 of echo holds a Map, which JSON cannot write",
        ),
        (
            "10n",
            "argument 1 of echo holds a bigint, which JSON cannot write",
        ),
        (
            "{ f() {} }",
            "argument 1 of echo holds a function at \"f\", which JSON cannot write",
        ),
        (
            "[new Error('x')]",
            "argument 1 of echo holds a Error at \"0\", which JSON cannot write",
        ),
        (
            "new TextDecoder()",
            "argument 1 of echo holds a TextDecoder, which JSON cannot write",
        ),
        (
            "new Float64Array(2)",
            "argument 1 of echo holds a Float64Array, which JSON cannot write",
        ),
    ] {
        let ran = run(&format!("return host.echo({value})"));
        assert_eq!(
            (ran.error().kind.as_str(), ran.error().message.as_str()),
            ("TypeError", what)
        );
    }
    let ran = run("return { at: new Set() }");
    assert_eq!(
        ran.error().message,
        "the script's value holds a Set at \"at\", which JSON cannot write"
    );
    let ran = run("return host.echo({ d: new Date(0), u: undefined, t: 'é\\u2028' })");
    assert_eq!(
        *ran.value(),
        json!({ "d": "1970-01-01T00:00:00.000Z", "t": "é\u{2028}" })
    );
    let deep = "let v = 0; for (let i = 0; i < 5000; i++) v = [v];";
    assert_eq!(run(&format!("{deep} return v")).error().kind, "TooDeep");
}

#[test]
fn a_script_prints_lines() {
    let ran = run(
        "console.log('a', 1, { b: [2] }, undefined); await host.echo(1); console.error('late')",
    );
    assert_eq!(ran.turns[0].printed, ["a 1 {\"b\":[2]} undefined"]);
    assert_eq!(ran.printed()[1], "late");
}

#[test]
fn a_script_that_waits_for_nothing_ends() {
    let ran = run("await new Promise(() => {})");
    assert_eq!(ran.error().kind, "Stuck");
}

#[test]
fn a_timer_is_a_call_and_one_cleared_is_dropped() {
    let ran = run("await new Promise((go) => setTimeout(go, 1500)); return 'woke'");
    assert_eq!(ran.calls()[0].args, [json!(1.5)]);
    assert_eq!(*ran.value(), json!("woke"));
    let ran = run("const t = setTimeout(() => {}, 9); clearTimeout(t); return host.echo('on')");
    assert_eq!(
        (ran.turns[0].dropped.as_slice(), ran.value()),
        ([0].as_slice(), &json!("on"))
    );
}

#[test]
fn a_function_of_the_embedder_answers_at_once() {
    let world = World::default().function("add", |args| {
        let sum = args.iter().map(|a| a.as_i64()).sum::<Option<i64>>();
        sum.map(Value::from)
            .ok_or_else(|| Failure::new("NotNumbers", "add takes numbers"))
    });
    let source = "export default (host) => { try { host.add('x') } catch (e) { return [e.kind, host.add(1, 2, 3)] } }";
    let ran = run_with(source, Value::Null, LIMITS, world);
    assert_eq!(*ran.value(), json!(["NotNumbers", 6]));
    assert_eq!(ran.turns.len(), 1);
}

#[test]
fn a_script_imports_the_modules_it_came_with() {
    let input = Value::Null;
    let mut given = script(
        "flow.js",
        "import { two } from 'numbers'; export default () => two",
        &input,
    );
    given.modules.insert(
        "numbers",
        "import one from 'one'; export const two = one + one",
    );
    given.modules.insert("one", "export default 1");
    assert_eq!(
        *run_in(javascript(), &given, LIMITS, World::default()).value(),
        json!(2)
    );
    given.modules.remove("one");
    let ran = run_in(javascript(), &given, LIMITS, World::default());
    assert_eq!(ran.error().message, "no module 'one'");
}
