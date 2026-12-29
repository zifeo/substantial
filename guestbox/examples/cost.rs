//! What a guest costs: to start a script, and for each call it makes.

use std::path::Path;
use std::time::Duration;

use guestbox::{Guest, Limits, Script, World};
use serde_json::json;

const CALLS: u32 = 1000;

fn main() {
    let scripts = [
        (
            "javascript",
            "export default async (host, input) => { let n = 1; for (;;) n = await host.next(n) }",
        ),
        (
            "luau",
            "return function(host, input) local n = 1 while true do n = host:next(n) end end",
        ),
        (
            "python",
            "async def main(host, input):\n    n = 1\n    while True:\n        n = await host.next(n)\n",
        ),
    ];
    let engines = Path::new(env!("CARGO_MANIFEST_DIR")).join("engines");
    let limits = Limits {
        memory: 64 << 20,
        compute: Duration::from_secs(1),
        text: 1 << 20,
    };
    let us = |mut times: Vec<Duration>| {
        times.sort();
        times[times.len() / 2].as_secs_f64() * 1e6
    };
    println!("            to the first call   a call    memory");
    for (language, source) in scripts {
        let Ok(wasm) = std::fs::read(engines.join(language).join("engine.wasm")) else {
            continue;
        };
        let compiled = std::env::temp_dir().join(format!("guestbox-{language}.cwasm"));
        std::fs::write(&compiled, Guest::precompile(&wasm).unwrap()).unwrap();
        // SAFETY: written just above.
        let guest = unsafe { Guest::open(&compiled) }.unwrap();
        let input = json!(null);
        let script = Script {
            name: "cost",
            source,
            input: &input,
            calls: &["next"],
            modules: Default::default(),
        };
        let (mut first, mut calls, mut memory) = (Vec::new(), Vec::new(), 0);
        for _ in 0..60 {
            let began = cpu_time::ThreadTime::now();
            let (mut running, mut turn) = guest.start(&script, limits, World::default()).unwrap();
            first.push(began.elapsed());
            let began = cpu_time::ThreadTime::now();
            for _ in 0..CALLS {
                let call = &turn.calls[0];
                let n = call.args[0].as_u64().unwrap();
                turn = running.answer(call.id, Ok(json!(n * 7 % 1_000_003)));
            }
            calls.push(began.elapsed() / CALLS);
            memory = running.memory();
        }
        println!(
            "{language:<12}{:>14.0} us {:>8.1} us {:>6.1} MB",
            us(first),
            us(calls),
            memory as f64 / 1e6
        );
    }
}
