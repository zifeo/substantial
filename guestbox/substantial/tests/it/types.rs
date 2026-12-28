//! The definitions of what a script finds, beside what it finds.

use guestbox_substantial::{Kit, Language};
use serde_json::{Value, json};

use crate::common::{Did, Flow, javascript, kit, named};

fn typed(language: &str, step: &str, function: &str) -> Kit {
    kit(&named(language), &Did::default())
        .signature("double", step)
        .signature("upper", function)
}

/// The names that `listing`, a script, gives, each of which `definitions` holds as a member.
async fn found(kit: &Kit, script: substantial::Workflow<Value>, language: Language) {
    let definitions = kit.definitions(language);
    let found = Flow::start(&script, json!({ "n": 1 })).await;
    let names = found.result().await.unwrap();
    let names: Vec<_> = names
        .as_array()
        .unwrap()
        .iter()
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
    let kit = typed(
        "javascript",
        "(n: number) => number",
        "(text: string) => string",
    );
    let script = javascript(&kit, "return Object.keys(c)");
    found(&kit, script, Language::JavaScript).await;
    let kit = typed("python", "(n: int) -> int", "(text: str) -> str");
    let source = "async def main(c: Context, input: dict[str, int]) -> list[str]:\n    return [name for name in dir(c) if name[0] != '_']";
    let script = kit.workflow("flow", "flow.py", source);
    found(&kit, script, Language::Python).await;
}

#[test]
fn a_kit_gives_the_types_of_its_steps_and_functions() {
    for (name, language, step, function, lines) in [
        (
            "javascript",
            Language::JavaScript,
            "(n: number) => number",
            "(text: string) => string",
            [
                "  double(n: number): Promise<number>;",
                "  refuse(...args: any[]): Promise<any>;",
                "declare function upper(text: string): string;",
            ],
        ),
        (
            "python",
            Language::Python,
            "(n: int) -> int",
            "(text: str) -> str",
            [
                "    def double(self, n: int) -> Future[int]: ...",
                "    def refuse(self, *args: Any) -> Future[Any]: ...",
                "def upper(text: str) -> str: ...",
            ],
        ),
        (
            "luau",
            Language::Luau,
            "(n: number) -> number",
            "(text: string) -> string",
            [
                "  double: (self: Context, n: number) -> number,",
                "  refuse: (self: Context, ...any) -> any,",
                "declare upper: (text: string) -> string",
            ],
        ),
    ] {
        let definitions = typed(name, step, function)
            .types("-- own")
            .definitions(language);
        for line in lines.into_iter().chain(["-- own"]) {
            assert!(
                definitions.lines().any(|l| l == line),
                "{line}\n{definitions}"
            );
        }
    }
}
