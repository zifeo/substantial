//! What it costs to keep scripts at rest in memory, and what it saves: a function called again and
//! again, started anew each time or kept between two calls.

use std::path::Path;
use std::time::Duration;

use guestbox::{End, Guest, Limits, Script, World};
use serde_json::{Value, json};

const HELD: usize = 200;

const LANGUAGES: [(&str, &str); 3] = [
    (
        "javascript",
        "export default async (host, r) => ({ total: r.items.reduce((n, i) => n + i.price, 0) })",
    ),
    (
        "luau",
        "return function(host, r) local n = 0 for _, i in r.items do n += i.price end return { total = n } end",
    ),
    (
        "python",
        "async def main(host, r):\n    return {'total': sum(i['price'] for i in r['items'])}\n",
    ),
];

/// The memory this process has in use, in bytes.
fn resident() -> f64 {
    #[cfg(target_os = "linux")]
    let told = {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find_map(|line| line.strip_prefix("VmRSS:"));
        line.unwrap().trim_end_matches("kB").to_owned()
    };
    #[cfg(not(target_os = "linux"))]
    let told = {
        let pid = std::process::id().to_string();
        let mut ps = std::process::Command::new("ps");
        let told = ps.args(["-o", "rss=", "-p", &pid]).output();
        String::from_utf8(told.unwrap().stdout).unwrap()
    };
    told.trim().parse::<f64>().unwrap() * 1024.0
}

fn median(mut times: Vec<Duration>) -> f64 {
    times.sort();
    times[times.len() / 2].as_secs_f64() * 1e6
}

fn main() {
    let engines = Path::new(env!("CARGO_MANIFEST_DIR")).join("engines");
    let limits = Limits {
        memory: 64 << 20,
        compute: Duration::from_secs(1),
        text: 1 << 20,
    };
    let request: Value = json!({ "items": [{ "price": 4 }, { "price": 7 }, { "price": 9 }] });
    println!("              started anew    kept    memory of one kept");
    for (language, source) in LANGUAGES {
        let wasm = std::fs::read(engines.join(language).join("engine.wasm")).unwrap();
        let compiled = std::env::temp_dir().join(format!("guestbox-{language}.cwasm"));
        std::fs::write(&compiled, Guest::precompile(&wasm).unwrap()).unwrap();
        // SAFETY: written just above.
        let guest = unsafe { Guest::open(&compiled) }.unwrap();
        let start = || {
            let script = Script {
                name: "function",
                source,
                input: &request,
                calls: &[],
                modules: Default::default(),
            };
            guest.start(&script, limits, World::default()).unwrap()
        };
        let anew = (0..HELD).map(|_| {
            let began = cpu_time::ThreadTime::now();
            assert!(start().1.end.is_some());
            began.elapsed()
        });
        let anew = median(anew.collect());

        let before = resident();
        let mut held: Vec<_> = (0..HELD).map(|_| start().0).collect();
        let each = (resident() - before) / HELD as f64;
        let again = held.iter_mut().map(|running| {
            let began = cpu_time::ThreadTime::now();
            let turn = running.again(&request).unwrap();
            assert!(matches!(turn.end, Some(End::Done(end)) if end["total"] == 20));
            began.elapsed()
        });
        let again = median(again.collect());
        println!(
            "{language:<12}{anew:>10.0} us {again:>7.0} us {:>10.2} MB",
            each / 1e6
        );
    }
}
