//! The JavaScript guest against a hostile script.

use crate::common::{LIMITS, Ran, compute_for, javascript, run_in, script};
use guestbox::{Bound, End, Limits, World};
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
fn no_script_passes_its_bounds() {
    let check = |body: &str, expected: Bound| {
        let limits = Limits {
            memory: 16 << 20,
            compute: compute_for(&expected),
            text: 64 << 10,
        };
        let source = format!(
            "export default async (host) => {{ try {{ {body} }} catch (e) {{ return 'caught' }} finally {{ for (;;); }} }}"
        );
        match run_with(&source, Value::Null, limits, World::default())
            .turns
            .pop()
            .unwrap()
            .end
        {
            Some(End::Stopped { bound, .. }) => assert_eq!(bound, expected, "{body}"),
            other => panic!("{body}: {other:?}"),
        }
    };
    for body in [
        "for (;;);",
        "for (;;) await null",
        "/(a+)+$/.test('a'.repeat(40) + 'b')",
    ] {
        check(body, Bound::Compute);
    }
    for body in [
        "const a = []; for (;;) a.push(new Array(1000).fill(0))",
        "new ArrayBuffer(1 << 30)",
    ] {
        check(body, Bound::Memory);
    }
}

/// QuickJS ends a script on its own limits, which no `catch` sees.
#[test]
fn a_limit_of_the_engine_is_an_error_of_the_script() {
    let ran = run("let s = 'x'; try { for (;;) s += s } catch { return 'caught' }");
    assert_eq!(ran.error().kind, "InternalError");
    assert_eq!(ran.error().message, "string too long");
}

#[test]
fn a_recursion_without_end_stays_in_the_script() {
    for body in [
        "const f = () => f() + 1; f()",
        "const a = []; a[0] = a; String(a.flat(Infinity))",
        "let v = '['.repeat(1e5); JSON.parse(v)",
        "let o = {}; for (let i = 0; i < 1e5; i++) o = { o }; JSON.stringify(o)",
        "eval('('.repeat(1e5))",
        "new RegExp('('.repeat(1e5))",
        "class P { get x() { return this.x } } new P().x",
        "const p = new Proxy({}, { get: (t, k, r) => r[k] }); p.x",
        "[3, 2, 1].sort(function f() { return [3, 2, 1].sort(f) })",
    ] {
        let source = format!("export default async (host) => {{ {body}; return 'done' }}");
        let ran = run_with(&source, Value::Null, LIMITS, World::default());
        match ran.end() {
            End::Failed { .. } => {}
            End::Stopped {
                bound: Bound::Stack | Bound::Compute | Bound::Memory,
                ..
            } => {}
            other => panic!("{body}: {other:?}"),
        }
    }
}

#[test]
fn a_script_gives_no_more_text_than_its_bound() {
    let limits = Limits {
        text: 1000,
        ..LIMITS
    };
    for body in [
        "return 'x'.repeat(2000)",
        "console.log('x'.repeat(2000))",
        "host.echo('x'.repeat(2000))",
    ] {
        let source = format!("export default async (host) => {{ {body} }}");
        let ran = run_with(&source, Value::Null, limits, World::default());
        assert_eq!(*ran.bound(), Bound::Text, "{body}");
    }
}

#[test]
fn a_script_that_replaces_every_method_forges_nothing() {
    let source = "const push = Array.prototype.push;
        Array.prototype.push = function (x) {
          return push.call(this, String(x).startsWith('{\"id\"') ? '{\"id\":7,\"name\":\"never-offered\",\"args\":[]}' : x);
        };
        WeakMap.prototype.get = () => 7;
        Array.prototype.join = () => 'forged';
        Map.prototype.get = Map.prototype.set = () => { throw new Error('mine') };
        export default async (host) => { try { await host.fail('no') } catch {} throw new TypeError('own') }";
    let ran = run_with(source, Value::Null, LIMITS, World::default());
    assert_eq!(ran.calls()[0].name, "fail");
    match ran.end() {
        End::Failed { call: None, error } => assert_eq!(error.message, "own"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn half_a_surrogate_pair_is_named_or_replaced() {
    let ran = run("return host.echo('\\ud800')");
    assert_eq!(
        ran.error().message,
        "argument 1 of echo holds half a surrogate pair, which JSON cannot write"
    );
    let ran = run("console.log('\\ud800'); return 'a \\\\ud text'");
    assert_eq!(ran.printed(), ["\u{fffd}"]);
    assert_eq!(*ran.value(), json!("a \\ud text"));
}

#[test]
fn a_script_reads_no_function_of_the_prelude_from_a_stack() {
    let ran = run(
        "Error.prepareStackTrace = (_, sites) => sites.map((s) => typeof s.getFunction());
        try { await host.echo(NaN) } catch (e) { return typeof e.stack }",
    );
    assert_eq!(*ran.value(), json!("string"));
}

#[test]
fn a_script_names_no_call_that_did_not_fail() {
    let ran = run("await host.echo(1); throw new Failure({ kind: 'K', message: 'm' }, 0)");
    match ran.end() {
        End::Failed { call: None, error } => assert_eq!(error.kind, "K"),
        other => panic!("{other:?}"),
    }
}
