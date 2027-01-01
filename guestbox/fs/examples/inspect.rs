//! Expose a single Rust source file to a read-only shell.
use guestbox::{End, Guest, Limits, Script, World, engines};
use guestbox_fs::{Files, FsLimits};
use serde_json::Value;
use std::time::Duration;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let source = std::env::args_os()
        .nth(1)
        .ok_or("expected the fixture source")?;
    let length = std::fs::metadata(&source)?.len();
    let files = Files::new(
        [("src/lib.rs", length)],
        move |_| std::fs::read(&source),
        FsLimits::new().max_file_size(1 << 20),
    )?;
    let shell = Guest::compile(engines::SHELL)?;
    let limits = Limits {
        memory: 32 << 20,
        compute: Duration::from_secs(1),
        text: 1 << 20,
    };
    let script = Script {
        name: "read.sh",
        source: "cat /workspace/src/lib.rs",
        input: &Value::Null,
        calls: &[],
        modules: Default::default(),
    };
    let (_, turn) = shell.start(&script, limits, files.read_only().shell(World::default()))?;
    match turn.end {
        Some(End::Done(result)) if result["status"] == 0 => {
            print!(
                "{}",
                result["stdout"].as_str().ok_or("expected Rust source")?
            );
            Ok(())
        }
        other => Err(format!("read failed: {other:?}").into()),
    }
}
