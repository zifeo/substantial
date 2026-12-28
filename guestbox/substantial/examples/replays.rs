//! What a replay costs in each runner: one history of steps, replayed with the same workflow written
//! in Rust, in Luau run natively, and in each language of the sandbox.

use std::time::Duration;

use chrono::DateTime;
use guestbox::{Guest, Limits};
use guestbox_substantial::{Kit, StepOptions};
use serde_json::{Value, json};
use substantial::testing::Env;
use substantial::{Context, Preset, Trial, Workflow, luau};

const LUAU: &str = "return function(c, input) local n = 1 for i = 1, input.steps do n = c:next(n) end return n end";
const PYTHON: &str = "async def main(c, input):\n    n = 1\n    for _ in range(input['steps']):\n        n = await c.next(n)\n    return n\n";
const JAVASCRIPT: &str = "export default async (c, input) => { let n = 1; for (let i = 0; i < input.steps; i++) n = await c.next(n); return n }";

fn next(n: u64) -> u64 {
    n * 7 % 1_000_003
}

fn native() -> Workflow<Value> {
    Workflow::new("flow", |c: Context, input: Value| async move {
        let mut n = 1;
        for _ in 0..input["steps"].as_u64().unwrap() {
            n = c
                .step(
                    "next",
                    move || async move { Ok::<_, anyhow::Error>(next(n)) },
                )
                .await?;
        }
        Ok(json!(n))
    })
}

fn sandboxed(language: &str, file: &str, source: &str) -> Workflow<Value> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("dist");
    let wasm = std::fs::read(path.join(format!("{language}.wasm"))).expect("run prepare.sh");
    let compiled = path.join(format!("{language}.cwasm"));
    std::fs::write(&compiled, Guest::precompile(&wasm).unwrap()).unwrap();
    // SAFETY: written just above.
    let guest = unsafe { Guest::open(&compiled) }.unwrap();
    let limits = Limits {
        memory: 32 << 20,
        compute: Duration::from_secs(1),
        text: 1 << 20,
    };
    Kit::new(guest, limits)
        .step("next", StepOptions::default(), |args| async move {
            Ok::<_, anyhow::Error>(json!(next(args[0].as_u64().unwrap())))
        })
        .workflow("flow", file, source)
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let limits = luau::Limits {
        memory: 32 << 20,
        code_time: Duration::from_secs(1),
    };
    let kit =
        luau::Kit::new(limits).step(
            "next",
            |n: u64| async move { Ok::<_, anyhow::Error>(next(n)) },
        );
    let luau = kit.script("flow.luau", LUAU).unwrap().workflow("flow");
    let flows = [
        ("Rust", native()),
        ("Luau, native", luau),
        ("Luau", sandboxed("luau", "flow.luau", LUAU)),
        ("JavaScript", sandboxed("javascript", "flow.js", JAVASCRIPT)),
        ("Python", sandboxed("python", "flow.py", PYTHON)),
    ];
    println!(
        "steps  {}",
        flows
            .iter()
            .map(|(name, _)| format!("{name:>14}"))
            .collect::<String>()
    );
    for steps in [0u64, 10, 100, 1000] {
        let env = Env::open(DateTime::from_timestamp(1_800_000_000, 0).unwrap())
            .await
            .unwrap();
        env.worker(vec![flows[0].1.clone()])
            .preset(Preset::Script)
            .start()
            .unwrap();
        let run = env
            .start(&flows[0].1, json!({ "steps": steps }))
            .id("r")
            .await
            .unwrap();
        env.settle().await.unwrap();
        let mut spent = vec![Vec::new(); flows.len()];
        for _ in 0..40 {
            for (i, (name, flow)) in flows.iter().enumerate() {
                let began = cpu_time::ThreadTime::now();
                let trial = run.try_with(flow.clone()).await.unwrap();
                spent[i].push(began.elapsed());
                assert!(matches!(trial, Trial::Same), "{name}: {trial:?}");
            }
        }
        let medians = spent.iter_mut().map(|times| {
            times.sort();
            format!("{:>11.2} ms", times[times.len() / 2].as_secs_f64() * 1e3)
        });
        println!("{steps:>5}  {}", medians.collect::<String>());
        env.close().await;
    }
}
