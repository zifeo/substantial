//! The memory of suspended scripts, counted for the whole process: apart from the other tests.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::Duration;

use serde_json::json;
use substantial as s;
use substantial::luau::{Kit, Limits};
use substantial::testing::Env;

struct Counting;

static HELD: AtomicIsize = AtomicIsize::new(0);

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        HELD.fetch_add(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size() as isize, Ordering::Relaxed);
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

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

#[tokio::test]
async fn a_suspended_script_is_out_of_memory() {
    let limits = Limits {
        memory: 16 << 20,
        code_time: Duration::from_secs(1),
    };
    let waits = s::Workflow::without_input("waits", |c: s::Context| async move {
        c.receive::<u32>("go").await
    });
    for wait in WAITS {
        // Each instance holds half a megabyte.
        let source =
            format!("return function(c) local held = string.rep('x', 5e5) {wait} return #held end");
        let flow = Kit::new(limits).script("flow.luau", &source).unwrap();
        let flow = flow.workflow("flow");
        let t0 = chrono::DateTime::parse_from_rfc3339("2026-11-06T09:00:00Z").unwrap();
        let env = Env::open(t0.into()).await.unwrap();
        let worker = env.worker(vec![flow.clone(), waits.untyped()]);
        worker.preset(s::Preset::Script).start().unwrap();
        let start = async || {
            env.start(&flow, json!({})).await.unwrap();
            env.settle().await.unwrap();
        };
        start().await;
        let before = HELD.load(Ordering::Relaxed);
        for _ in 0..20 {
            start().await;
        }
        let each = (HELD.load(Ordering::Relaxed) - before) / 20;
        assert!(each < 100_000, "{wait}: {each} bytes held by each run");
        env.close().await;
    }
}
