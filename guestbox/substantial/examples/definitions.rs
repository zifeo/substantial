//! Writes the types of a kit's scripts into the folder given, one file per language.

use std::path::PathBuf;
use std::time::Duration;

use guestbox::{Guest, Limits};
use guestbox_substantial::{Kit, Language, StepOptions};
use serde_json::Value;

fn main() {
    let folder = PathBuf::from(std::env::args().nth(1).expect("a folder"));
    let limits = Limits {
        memory: 32 << 20,
        compute: Duration::from_millis(200),
        text: 1 << 20,
    };
    for (language, file, step, function) in [
        (
            Language::JavaScript,
            "javascript.d.ts",
            "(n: number) => number",
            "(text: string) => string",
        ),
        (
            Language::Python,
            "__builtins__.pyi",
            "(n: int) -> int",
            "(text: str) -> str",
        ),
        (
            Language::Luau,
            "luau.d.luau",
            "(n: number) -> number",
            "(text: string) -> string",
        ),
    ] {
        let wasm = concat!(env!("CARGO_MANIFEST_DIR"), "/dist/luau.wasm");
        let guest = Guest::compile(&std::fs::read(wasm).expect("run prepare.sh")).unwrap();
        let kit = Kit::new(guest, limits)
            .step("double", StepOptions::default(), |args| async move {
                Ok::<_, anyhow::Error>(args[0].clone())
            })
            .function("upper", |_| Ok(Value::Null))
            .signature("double", step)
            .signature("upper", function);
        std::fs::write(folder.join(file), kit.definitions(language)).unwrap();
    }
}
