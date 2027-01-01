//! A business operation supplied by the worker, with the same contract in every guest.

use serde_json::{Value, json};
use substantial::javascript::JavaScript;
#[cfg(feature = "luau-runner")]
use substantial::luau::Luau;
use substantial::python::Python;
use substantial::script::{Kit, Language, StepOptions};
use substantial::{Error, Trial, seconds};

use crate::common::{Did, Flow, kit};

const JS: &str =
    "/** @param {Context} c @param {{ ref: string }} input @returns {Promise<number>} */
export default async (c, input) => {
    const p = await c.fraud_v1(input.ref);
    await c.sleep(1);
    return p;
};";
const PY: &str = "async def main(c: Context, input: dict[str, str]) -> float:
    p = await c.fraud_v1(input[\"ref\"])
    await c.sleep(1)
    return p";
#[cfg(feature = "luau-runner")]
const LUAU: &str = "return function(c: Context, input: { ref: string }): number
    local p: number = c:fraud_v1(input.ref)
    c:sleep(1)
    return p
end";

fn scores<L: Language>(did: &Did) -> Kit<L> {
    let calls = did.clone();
    kit(did).step("fraud_v1", move |reference: String| {
        calls.lock().unwrap().push(reference);
        async { Ok::<_, Error>(0.25_f64) }
    })
}

async fn exercise<L: Language>(file: &str, source: &str, expected: &str, signature: &str) {
    let calls = Did::default();
    let scores = scores::<L>(&calls);
    let folder = tempfile::tempdir().unwrap();
    let path = scores.write_types(&folder).unwrap();
    let definitions = std::fs::read_to_string(path).unwrap();
    assert!(definitions.contains(expected), "{definitions}");

    let workflow = |k: &Kit<L>| k.script(file, source).unwrap().workflow("triage");
    let flow = Flow::start(&workflow(&scores), json!({"ref":"ticket:v1"})).await;
    flow.env.advance(seconds(1)).await.unwrap();
    assert_eq!(
        flow.run.result().raise_on_block().await.unwrap(),
        json!(0.25)
    );
    assert_eq!(
        flow.run.try_with(workflow(&scores)).await.unwrap(),
        Trial::Same
    );
    assert_eq!(*calls.lock().unwrap(), ["ticket:v1"]);
    flow.env.check().await.unwrap();
    flow.env.close().await;

    let invalid = Flow::start(&workflow(&scores), json!({"ref":true})).await;
    let result = invalid.run.result().raise_on_block().await;
    assert!(
        matches!(&result, Err(Error::RunBlocked { error, .. }) if error.kind == "InvalidArgument"),
        "{result:?}"
    );
    assert_eq!(calls.lock().unwrap().len(), 1);
    invalid.env.close().await;

    let lies = |_: String| async { Ok::<_, Error>("0.25") };
    for wrong in [
        kit::<L>(&calls)
            .step("fraud_v1", lies)
            .signature("fraud_v1", signature),
        kit::<L>(&calls)
            .signature("fraud_v1", signature)
            .step("fraud_v1", lies),
    ] {
        assert!(!wrong.definitions().contains(expected));
        assert!(
            matches!(wrong.script(file, source), Err(Error::ConfigError(e)) if e.contains("fraud_v1"))
        );
        assert!(matches!(
            wrong.write_types(&folder),
            Err(Error::ConfigError(_))
        ));
    }

    // The Rust return type alone cannot guarantee the shape of dynamically serialized data.
    let dynamic =
        kit::<L>(&calls).step_with("fraud_v1", StepOptions::default(), |_: Value| async {
            Ok::<_, Error>(json!("0.25"))
        });
    let checked = dynamic.clone().signature("fraud_v1", signature);
    let wrong = Flow::start(&workflow(&checked), json!({"ref":true})).await;
    let result = wrong.run.result().raise_on_block().await;
    assert!(
        matches!(&result, Err(Error::RunBlocked { error, .. }) if error.kind == "InvalidArgument"),
        "{result:?}"
    );
    assert!(
        wrong
            .run
            .history()
            .await
            .unwrap()
            .iter()
            .all(|e| !e.kind.starts_with("step"))
    );
    wrong.env.close().await;
    let bad = Flow::start(&workflow(&checked), json!({"ref":"ticket:v1"})).await;
    let result = bad.run.result().raise_on_block().await;
    assert!(
        matches!(&result, Err(Error::RunFailed { cause: Some(cause), .. })
        if cause.kind == "Json" && !cause.retryable),
        "{result:?}"
    );
    let events = bad.run.history().await.unwrap();
    assert!(events.iter().any(|e| e.kind == "step_failed"));
    assert!(
        events
            .iter()
            .all(|e| e.kind != "step" && !e.data.to_string().contains("0.25"))
    );
    bad.env.check().await.unwrap();
    bad.env.close().await;

    // A worker with an older, dynamic contract wrote a string. A new worker must
    // catch it on replay even though it never executes the step.
    let old = Flow::start(&workflow(&dynamic), json!({"ref":"ticket:v1"})).await;
    old.env.advance(seconds(1)).await.unwrap();
    assert_eq!(
        old.run.result().raise_on_block().await.unwrap(),
        json!("0.25")
    );
    let trial = old.run.try_with(workflow(&scores)).await.unwrap();
    assert!(
        matches!(&trial, Trial::Fails(e) if e.message.contains("recorded result")),
        "{trial:?}"
    );
    assert_eq!(calls.lock().unwrap().len(), 1);
    old.env.close().await;
}

#[tokio::test]
async fn javascript() {
    exercise::<JavaScript>(
        "flow.js",
        JS,
        "fraud_v1(arg1: string): Promise<number>",
        "(ref: string) => number",
    )
    .await;
}

#[tokio::test]
async fn python() {
    exercise::<Python>(
        "flow.py",
        PY,
        "def fraud_v1(self, arg1: str, /) -> Future[float]",
        "(ref: str) -> float",
    )
    .await;
}

#[cfg(feature = "luau-runner")]
#[tokio::test]
async fn luau() {
    #[cfg(feature = "luau-types")]
    {
        let kit = scores::<Luau>(&Did::default());
        let mistakes = kit.check_types("flow.luau", LUAU).unwrap();
        assert!(mistakes.is_empty(), "{mistakes:?}");
        assert!(
            !kit.check_types("flow.luau", &LUAU.replace("input.ref", "true"))
                .unwrap()
                .is_empty()
        );
    }
    exercise::<Luau>(
        "flow.luau",
        LUAU,
        "fraud_v1: (self: Context, arg1: string) -> number",
        "(ref: string) -> number",
    )
    .await;
}

#[test]
fn bad_parameter_declarations_do_not_override_rust() {
    let kit = scores::<JavaScript>(&Did::default());
    for signature in [
        "() => number",
        "(ref: number) => number",
        "(ref?: string) => number",
        "(ref: string) => ((string))",
        "(ref: string) => string|null",
        "(ref: string) => string | (null)",
        "(ref: string) => ((null) | (number))",
    ] {
        let wrong = kit.clone().signature("fraud_v1", signature);
        assert!(matches!(
            wrong.script("flow.js", JS),
            Err(Error::ConfigError(_))
        ));
        assert!(
            wrong
                .definitions()
                .contains("fraud_v1(arg1: string): Promise<number>")
        );
    }
    let named = kit.signature("fraud_v1", "(ref: string) => number");
    assert!(
        named
            .definitions()
            .contains("fraud_v1(ref: string): Promise<number>")
    );
    named.script("flow.js", JS).unwrap();
    let py = scores::<Python>(&Did::default()).signature("fraud_v1", "(ref: str = ...) -> float");
    assert!(matches!(
        py.script("flow.py", PY),
        Err(Error::ConfigError(_))
    ));
    let py = scores::<Python>(&Did::default()).signature("fraud_v1", "(ref: str) -> (None) | str");
    assert!(matches!(
        py.script("flow.py", PY),
        Err(Error::ConfigError(_))
    ));
}

#[tokio::test]
async fn scalar_checks_survive_grouping_and_custom_neighbors() {
    let k = kit::<JavaScript>(&Did::default())
        .step("read", |_: Value, _: Value| async {
            Ok::<_, Error>(json!("0.25"))
        })
        .signature(
            "read",
            "(x: string, y: { items: number[], tag: 'a,b' }) => (number)",
        );
    let source = "export default async (c, input) => {
        try { return await c.read(input.x, { items: [], tag: 'a,b' }); }
        catch (e) { return e.kind; }
    }";
    let flow = k.script("flow.js", source).unwrap().workflow("flow");
    for (x, kind) in [
        (json!(true), "InvalidArgument"),
        (json!("ok"), "StepFailed"),
    ] {
        let run = Flow::start(&flow, json!({"x": x})).await;
        assert_eq!(run.result().await.unwrap(), json!(kind));
    }
}

#[test]
fn optional_arguments_and_results() {
    fn optional<L: Language>() -> Kit<L> {
        kit(&Did::default()).step_with(
            "lookup",
            StepOptions::default(),
            |_: bool, n: Option<u32>| async move { Ok::<_, Error>(n.map(|v| v.to_string())) },
        )
    }
    assert!(
        optional::<JavaScript>()
            .definitions()
            .contains("lookup(arg1: boolean, arg2?: number | null): Promise<string | null>")
    );
    assert!(
        optional::<Python>()
            .definitions()
            .contains("lookup(self, arg1: bool, arg2: int | None = ..., /) -> Future[str | None]")
    );
    #[cfg(feature = "luau-runner")]
    assert!(
        optional::<Luau>()
            .definitions()
            .contains("lookup: (self: Context, arg1: boolean, arg2: number?) -> string?")
    );
}

#[test]
#[ignore = "requires tsc and ty in PATH"]
fn external_type_checkers() {
    for (file, source, good, bad, command) in [
        (
            "flow.js",
            JS,
            "input.ref",
            "true",
            &["tsc", "-p", "jsconfig.json"][..],
        ),
        (
            "flow.py",
            PY,
            "input[\"ref\"]",
            "True",
            &["ty", "check", "flow.py"][..],
        ),
    ] {
        let folder = tempfile::tempdir().unwrap();
        scores::<JavaScript>(&Did::default())
            .write_types(&folder)
            .unwrap();
        scores::<Python>(&Did::default())
            .write_types(&folder)
            .unwrap();
        for (text, valid) in [
            (source.to_owned(), true),
            (source.replace(good, bad), false),
        ] {
            std::fs::write(folder.path().join(file), text).unwrap();
            let output = std::process::Command::new(command[0])
                .args(&command[1..])
                .current_dir(folder.path())
                .output()
                .unwrap();
            let report = format!(
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert_eq!(output.status.success(), valid, "{report}");
            assert!(
                valid || report.contains(file) && report.contains("str"),
                "{report}"
            );
        }
    }
}
