//! The memory of suspended scripts, counted for a whole process: the test runs itself again, alone.

use std::time::Duration;

use chrono::{TimeZone, Utc};
use guestbox::Limits;
use guestbox_substantial::Kit;
use serde_json::{Value, json};
use substantial::testing::Env;
use substantial::{Context, Preset, Workflow};

use super::runners::guest;

const ALONE: &str = "GUESTBOX_ALONE";
const RUNS: usize = 20;

/// What a script holds as it waits, each of which leads back to its instance.
const WAITS: [&str; 7] = [
    "c:receive('go')",
    "c:receive('go', { timeout = days(1) })",
    "c:sleep(days(1))",
    "c:handle('go', function() held = '' end) c:sleep(days(1))",
    "c:saga(function() c:all({ function() c:sleep(days(1)) end }) end)",
    "c:schedule(function() held = '' end)",
    "local child = c:start('waits', {}) c:wait_until(function() return child:done() end)",
];

/// The memory this process has in use, in bytes.
fn resident() -> usize {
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
    told.trim().parse::<usize>().unwrap() * 1024
}

async fn each_run_leaves_the_memory() {
    let limits = Limits {
        memory: 16 << 20,
        compute: Duration::from_secs(5),
        text: 1 << 20,
    };
    let waits = Workflow::new("waits", |c: Context, _: Value| async move {
        c.receive::<Value>("go").await
    });
    for wait in WAITS {
        // Each instance holds four megabytes.
        let source =
            format!("return function(c) local held = string.rep('x', 4e6) {wait} return #held end");
        let flow = Kit::new(guest(), limits).workflow("flow", "flow.luau", &source);
        let t0 = Utc.with_ymd_and_hms(2030, 1, 7, 9, 0, 0).unwrap();
        let env = Env::open(t0).await.unwrap();
        let worker = env.worker(vec![flow.clone(), waits.clone()]);
        worker.preset(Preset::Script).start().unwrap();
        let start = async || {
            env.start(&flow, json!({})).await.unwrap();
            env.settle().await.unwrap();
        };
        for _ in 0..3 {
            start().await;
        }
        let before = resident();
        for _ in 0..RUNS {
            start().await;
        }
        let each = resident().saturating_sub(before) / RUNS;
        assert!(each < 1_000_000, "{wait}: {each} bytes held by each run");
        env.close().await;
    }
}

#[tokio::test]
async fn a_suspended_script_is_out_of_memory() {
    if std::env::var_os(ALONE).is_some() {
        return each_run_leaves_the_memory().await;
    }
    let ran = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "luau::memory::a_suspended_script_is_out_of_memory",
        ])
        .args(["--test-threads", "1"])
        .env(ALONE, "1")
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&ran.stdout);
    assert!(ran.status.success() && said.contains("1 passed"), "{said}");
}
