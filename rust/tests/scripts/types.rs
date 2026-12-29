//! The definitions of what a script finds, beside what it finds.

use serde_json::{Value, json};
use substantial::javascript::JavaScript;
use substantial::python::Python;
use substantial::script::{Kit, Language};

use crate::common::{Did, Flow, javascript, kit};

fn typed<L: Language>(step: &str, function: &str) -> Kit<L> {
    kit(&Did::default())
        .signature("double", step)
        .signature("upper", function)
        .types("-- own")
}

/// The names that a script lists of its context, each of which `definitions` holds as a member.
async fn found(definitions: &str, script: substantial::Workflow<Value>) {
    let found = Flow::start(&script, json!({ "n": 1 })).await;
    let names = found.result().await.unwrap();
    let names: Vec<_> = (names.as_array().unwrap().iter())
        .map(|n| n.as_str().unwrap())
        .collect();
    assert!(
        names.contains(&"double") && names.contains(&"sleep"),
        "{names:?}"
    );
    for name in names {
        let member = |line: &str| {
            let line = line.trim_start();
            let line = ["readonly ", "async def ", "def "]
                .iter()
                .find_map(|word| line.strip_prefix(word))
                .unwrap_or(line);
            line.strip_prefix(name)
                .is_some_and(|rest| rest.starts_with(['(', '<', '[', ':']))
        };
        assert!(
            definitions.lines().any(member),
            "{name} has no type:\n{definitions}"
        );
    }
}

#[tokio::test]
async fn every_member_of_the_context_has_its_type() {
    let kit = typed::<JavaScript>("(n: number) => number", "(text: string) => string");
    let script = javascript(&kit, "return Object.keys(c)");
    found(&kit.definitions(), script).await;
    let kit = typed::<Python>("(n: int) -> int", "(text: str) -> str");
    let source = "async def main(c: Context, input: dict[str, int]) -> list[str]:\n    return [name for name in dir(c) if name[0] != '_']";
    let script = kit.script("flow.py", source).unwrap().workflow("flow");
    found(&kit.definitions(), script).await;
}

/// Whether each verb is typed as one to wait for, beside whether what it gives is one.
async fn waits(definitions: &str, waited: &[&str], script: substantial::Workflow<Value>) {
    let found = Flow::start(&script, json!({}))
        .await
        .result()
        .await
        .unwrap();
    let mut seen = 0;
    for (name, waits) in found.as_object().unwrap() {
        let member = |line: &&str| line.contains(&format!(" {name}("));
        let typed = definitions.lines().find(member).expect("it has a type");
        let as_waited = waited.iter().any(|word| typed.contains(word));
        assert_eq!(as_waited, waits.as_bool().unwrap(), "{typed}");
        seen += 1;
    }
    assert_eq!(seen, 5);
}

#[tokio::test]
async fn a_verb_is_typed_as_one_to_wait_for_where_it_is_one() {
    let kit = typed::<JavaScript>("(n: number) => number", "(text: string) => string");
    let body = "const made = { patched: c.patched('a'), cost: c.cost(), now: c.now(), random: c.random(), publish: c.publish('k', 1) };
        await Promise.all(Object.values(made));
        return Object.fromEntries(Object.entries(made).map(([name, gave]) => [name, typeof gave?.then === 'function']))";
    let script = javascript(&kit, body);
    waits(&kit.definitions(), &["Promise<"], script).await;
    let kit = typed::<Python>("(n: int) -> int", "(text: str) -> str");
    let source = "import asyncio, inspect
async def main(c, input):
    made = {'patched': c.patched('a'), 'cost': c.cost(), 'now': c.now(), 'random': c.random(), 'publish': c.publish('k', 1)}
    found = {name: inspect.isawaitable(gave) for name, gave in made.items()}
    await asyncio.gather(*[made[name] for name in found if found[name]])
    return found";
    let script = kit.script("flow.py", source).unwrap().workflow("flow");
    waits(&kit.definitions(), &["Future[", "async def"], script).await;
}

#[test]
fn a_kit_gives_the_types_of_its_steps_and_functions() {
    let javascript = typed::<JavaScript>("(n: number) => number", "(text: string) => string");
    let python = typed::<Python>("(n: int) -> int", "(text: str) -> str");
    for (definitions, lines) in [
        (
            javascript.definitions(),
            [
                "  double(n: number): Promise<number>;",
                "  refuse(...args: any[]): Promise<any>;",
                "declare function upper(text: string): string;",
                "-- own",
            ],
        ),
        (
            python.definitions(),
            [
                "    def double(self, n: int) -> Future[int]: ...",
                "    def refuse(self, *args: Any) -> Future[Any]: ...",
                "def upper(text: str) -> str: ...",
                "-- own",
            ],
        ),
    ] {
        for line in lines {
            assert!(
                definitions.lines().any(|l| l == line),
                "{line}\n{definitions}"
            );
        }
    }
}
