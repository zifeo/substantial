//! Wasm workflows: workflows compiled to WebAssembly components, served by a worker of this host
//! through the Wasm runner. They are the examples of `substantial` built for wasm32-unknown-unknown
//! here.

mod common;
#[path = "../examples/same_loop.rs"]
mod same_loop;
#[path = "../examples/same_saga.rs"]
mod same_saga;
#[path = "../examples/same_schedule.rs"]
mod same_schedule;
#[path = "../examples/same_source.rs"]
mod same_source;

use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use common::{LONG, blocked, eventually, namespaces, on_memory, script};
use substantial::__internal as internal;
use substantial::wasm::wasmtime;
use substantial::wasm::wasmtime::Store;
use substantial::wasm::wasmtime::component::Linker;
use substantial::wasm::{Limits, Module, StepState, TICK};
use substantial::{Error, Observed, RunStatus};

/// The Wasm workflows of `substantial`'s examples: the others are native programs.
const EXAMPLES: [&str; 10] = [
    "bounds",
    "edges",
    "failures",
    "receive_with_timeout",
    "same_loop",
    "same_saga",
    "same_schedule",
    "same_source",
    "shared_verbs",
    "sleep_then_step",
];

/// The component of the example `example`, the examples built once per test process.
fn component(example: &str) -> Vec<u8> {
    static BUILT: OnceLock<()> = OnceLock::new();
    let target = Path::new(env!("CARGO_TARGET_TMPDIR")).join("wasm");
    // On macOS, a build removes each module and copies it again, even one that is up to date, while
    // the test of another process may read it.
    let lock = std::fs::File::create(target.with_extension("lock")).expect("a lock");
    BUILT.get_or_init(|| {
        lock.lock().expect("locked");
        let mut build = Command::new(env!("CARGO"));
        build.args(["build", "--locked", "-p", "substantial"]);
        for example in EXAMPLES {
            build.args(["--example", example]);
        }
        build
            .args(["--target", "wasm32-unknown-unknown", "--target-dir"])
            .arg(&target)
            .env("CARGO_INCREMENTAL", "0");
        let status = build
            .status()
            .expect("cargo builds the example Wasm workflows");
        assert!(status.success(), "the example Wasm workflows do not build");
        lock.unlock().expect("unlocked");
    });
    lock.lock_shared().expect("locked");
    let module = target.join(format!(
        "wasm32-unknown-unknown/debug/examples/{example}.wasm"
    ));
    let module = std::fs::read(&module).expect("the example is built");
    wit_component::ComponentEncoder::default()
        .module(&module)
        .expect("the example carries its world")
        .validate(true)
        .encode()
        .expect("the example is made a component")
}

/// Bounds well above what the examples need within them.
const BOUNDS: Limits = Limits {
    memory: 16 << 20,
    code_time: Duration::from_secs(1),
};

/// The Wasm workflow `sleep_then_step`, its embedder's counter linked to `bumps`.
fn sleep_then_step(bumps: Arc<AtomicU32>) -> Module {
    Module::new(
        &component("sleep_then_step"),
        BOUNDS,
        |linker: &mut Linker<StepState>| {
            linker
                .instance("example:embedder/counter")?
                .func_wrap("bump", move |_, (): ()| {
                    Ok((bumps.fetch_add(1, Ordering::SeqCst) + 1,))
                })
        },
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wasm_workflow_sleeps_then_steps_replayed_from_its_history() {
    for ns in namespaces() {
        let replays = Arc::new(Mutex::new(Vec::new()));
        let seen = replays.clone();
        let sub = internal::create(ns.store)
            .observe(move |e| {
                if let Observed::Replay(r) = e {
                    seen.lock().unwrap().push(r.end);
                }
            })
            .await
            .unwrap();
        let bumps = Arc::new(AtomicU32::new(0));
        let workflow = sleep_then_step(bumps.clone()).workflow("sleep_then_step");
        let worker = script(&sub, workflow.clone()).start().unwrap();
        let input = serde_json::json!({"name": "wasm"});
        let run = sub.start(&workflow, input).await.unwrap();
        let result = run.result().timeout(LONG).await.unwrap();
        assert_eq!(result, "hello wasm, greeting 1", "{}", ns.name);
        // § s3vk5gvsj@a3ncz
        // One replay suspended on the sleep, and the one after it ran the step once.
        let replays = replays.lock().unwrap().clone();
        assert!(replays.contains(&"suspended"), "{}: {replays:?}", ns.name);
        assert_eq!(bumps.load(Ordering::SeqCst), 1, "{}", ns.name);
        // § end s3vk5gvsj
        let kinds: Vec<String> = (run.history().await.unwrap().into_iter())
            .map(|e| e.kind)
            .collect();
        assert_eq!(
            kinds,
            ["timer", "fired", "step", "completed"],
            "{}",
            ns.name
        );
        worker.shutdown().await.unwrap();
    }
}

/// The events of `run`'s history, each its kind and its fields but for the times it holds, and for
/// the arguments of a step, which only a Wasm workflow gives the host.
async fn events<O>(run: &substantial::Run<O>) -> Vec<(String, serde_json::Value)> {
    (run.history().await.unwrap().into_iter())
        .map(|mut e| match e.kind.as_str() {
            "timer" | "fired" => (e.kind, serde_json::Value::Null),
            _ => {
                e.data.as_object_mut().unwrap().remove("args");
                (e.kind, e.data)
            }
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_source_runs_natively_and_as_a_wasm_workflow_alike() {
    let module = Module::new(&component("same_source"), BOUNDS, |_| Ok(())).unwrap();
    for ns in namespaces() {
        let sub = internal::create(ns.store).await.unwrap();
        // § c7aw13gws@6f3s2
        let wasm = module.workflow("greeting-wasm");
        let worker = script(&sub, (same_source::greeting, wasm.clone()))
            .start()
            .unwrap();
        let input = serde_json::json!({"name": "both"});
        let native = sub
            .start(same_source::greeting, input.clone())
            .await
            .unwrap();
        let wasm = sub.start(&wasm, input).await.unwrap();
        let from_native = native.result().timeout(LONG).await.unwrap();
        let from_wasm = wasm.result().timeout(LONG).await.unwrap();
        let greeted = |run: &str| format!("hello both, step {run}/greet/0");
        assert_eq!(from_native, greeted(native.chain()), "{}", ns.name);
        assert_eq!(from_wasm, greeted(wasm.chain()), "{}", ns.name);
        // The values hold each run's own chain.
        let from_wasm = format!("{:?}", events(&wasm).await).replace(wasm.chain(), "<run>");
        let from_native = format!("{:?}", events(&native).await).replace(native.chain(), "<run>");
        assert_eq!(from_wasm, from_native, "{}", ns.name);
        // § end c7aw13gws
        worker.shutdown().await.unwrap();
    }
}

/// The calls of `same_loop`, in Luau.
#[cfg(feature = "luau-runner")]
const SAME_LOOP: &str = r#"
    return function(c, input)
      local last
      for state in c:iterate({ turn = 0, long = "", notes = {} }) do
        state.turn += 1
        local function ask(what)
          return c:start("scout", { ask = what }, { id = `{c:chain()}.{input.again}.{state.turn}.{what}` })
        end
        if state.turn == 1 then state.long = ask("long"):chain() end
        local seen = c:look(state.turn)
        local fast, slow = ask("fast"), ask("slow")
        c:wait_until(function() return fast:done() or slow:done() end)
        slow:cancel("the other answered")
        local ok, lost = pcall(function() return slow:result() end)
        local late = c:wait_until(function() return false end, { timeout = 1 })
        local found = c:result(fast:chain())
        local none = select(2, pcall(function() return c:child("nobody") end)).kind == "RunNotFound"
        table.insert(state.notes, `{seen}, {found}, {if ok then "true" else lost.status}, {late}, {none}`)
        c:publish("notes", state.notes)
        last = state
        if state.turn == input.turns then break end
      end
      if input.again then c:continue_as_new({ turns = 1, again = false }) end
      local long = c:child(last.long):result()
      return { notes = last.notes, long = long, paid = c:cost().requests > 0 }
    end
"#;

/// One workflow, written for the host, compiled to Wasm from the same source, and as a script.
#[cfg(all(feature = "luau-runner", feature = "testing"))]
struct Alike {
    flows: Vec<substantial::Workflow<serde_json::Value>>,
    /// What each recorded.
    told: Vec<Vec<(String, String, serde_json::Value)>>,
}

#[cfg(all(feature = "luau-runner", feature = "testing"))]
impl Alike {
    fn new(
        native: substantial::Workflow<serde_json::Value>,
        example: &str,
        kit: impl FnOnce(substantial::luau::Kit) -> substantial::luau::Kit,
        source: &str,
    ) -> Self {
        let module = Module::new(&component(example), BOUNDS, |_| Ok(())).unwrap();
        let limits = BOUNDS;
        let kit = kit(substantial::luau::Kit::new(limits));
        let name = native.name().to_owned();
        let script = kit.script("same.luau", source).unwrap();
        let flows = vec![native, script.workflow(&name), module.workflow(&name)];
        Self {
            flows,
            told: Vec::new(),
        }
    }

    /// An environment with a worker of `flow`, which compresses its loop at each turn.
    async fn env(
        &self,
        flow: &substantial::Workflow<serde_json::Value>,
    ) -> substantial::testing::Env {
        let t0 = "2030-01-07T09:00:00Z".parse().unwrap();
        let env = substantial::testing::Env::open(t0).await.unwrap();
        env.worker(vec![flow.clone(), same_loop::scout().untyped()])
            .preset(substantial::Preset::Script)
            .set("continue_as_new_after", "0")
            .start()
            .unwrap();
        env
    }

    /// Lets the run rest, and has each of the three replay what it recorded so far.
    async fn rest<O>(&self, env: &substantial::testing::Env, run: &substantial::Run<O>) -> RunStatus
    where
        O: serde::de::DeserializeOwned + Send + std::fmt::Debug + 'static,
    {
        env.settle().await.unwrap();
        for other in &self.flows {
            let trial = run.try_with(other.clone()).await.unwrap();
            assert_eq!(trial, substantial::Trial::Same);
        }
        let status = run.status().await.unwrap();
        if status == RunStatus::Running {
            panic!("{:?}", run.result().raise_on_block().await);
        }
        status
    }

    /// Notes what the run recorded, but for the arguments of steps, which the host's own code does
    /// not give, and for where a script failed.
    async fn note<O>(&mut self, run: &substantial::Run<O>) {
        let events = run.changes(None).await.unwrap().items.into_iter();
        let shown = events.map(|c| match c {
            substantial::Change::Event(mut e) => {
                e.data.as_object_mut().unwrap().remove("args");
                if let Some(message) = e.data["error"]["message"].as_str() {
                    let text = message.trim_start_matches(|c: char| !c.is_whitespace());
                    let own = message.starts_with("same.luau:");
                    let text = if own { text.trim_start() } else { message };
                    e.data["error"]["message"] = text.into();
                }
                (e.run, e.kind, e.data)
            }
            other => panic!("{other:?}"),
        });
        self.told.push(shown.collect());
    }

    /// Runs one more, each stretch between two rests on a worker of another form, to its end.
    async fn relay(
        &self,
        input: serde_json::Value,
        messages: &[(&str, serde_json::Value)],
        wait: Duration,
    ) -> Result<serde_json::Value, Error> {
        let t0 = "2030-01-07T09:00:00Z".parse().unwrap();
        let env = substantial::testing::Env::open(t0).await.unwrap();
        let run = env.start(&self.flows[0], input).id("r").await.unwrap();
        for turn in 0.. {
            let flow = self.flows[turn % 3].clone();
            let worker = env
                .worker(vec![flow, same_loop::scout().untyped()])
                .preset(substantial::Preset::Script)
                .set("continue_as_new_after", "0")
                .start()
                .unwrap();
            let status = self.rest(&env, &run).await;
            worker.shutdown().await.unwrap();
            if status != RunStatus::Suspended {
                assert!(turn >= 3, "it ended before each form ran a part");
                break;
            }
            match messages.get(turn) {
                Some((name, value)) => run.send(name, value).await.unwrap(),
                None => env.advance(wait).await.unwrap(),
            }
        }
        let ended = run.result().await;
        env.close().await;
        ended
    }

    fn check(&self) {
        assert_eq!(self.told.len(), 3);
        for other in &self.told[1..] {
            for (event, native) in other.iter().zip(&self.told[0]) {
                assert_eq!(event, native);
            }
            assert_eq!(other.len(), self.told[0].len());
        }
    }
}

/// They record the same events, and each goes on from what the others recorded, its loop
/// compressed at each of its turns and its run continued as new.
#[cfg(all(feature = "luau-runner", feature = "testing"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_loop_runs_alike_in_the_host_in_wasm_and_in_a_script() {
    use substantial::AsWorkflow;
    let kit = |kit: substantial::luau::Kit| {
        kit.step("look", |turn: u32| async move {
            Ok::<_, std::io::Error>(format!("seen {turn}"))
        })
    };
    let native = same_loop::searching.workflow().untyped();
    let mut alike = Alike::new(native, "same_loop", kit, SAME_LOOP);
    let output = serde_json::json!({
        "notes": ["seen 1, fast found, cancelled, false, true"],
        "long": "long found", "paid": true,
    });
    for flow in alike.flows.clone() {
        let env = alike.env(&flow).await;
        let input = serde_json::json!({ "turns": 3, "again": true });
        let run = env.start(&flow, input).id("r").await.unwrap();
        let mut steps = 0;
        while alike.rest(&env, &run).await == RunStatus::Suspended {
            steps += 1;
            env.advance(Duration::from_secs(1)).await.unwrap();
        }
        assert_eq!(steps, 4, "one timeout a turn");
        assert_eq!(run.result().await.unwrap(), output);
        alike.note(&run).await;
        env.close().await;
    }
    alike.check();
    let input = serde_json::json!({ "turns": 3, "again": true });
    let relayed = alike.relay(input, &[], Duration::from_secs(1)).await;
    assert_eq!(relayed.unwrap(), output);
}

/// The calls of `same_saga`, in Luau.
#[cfg(feature = "luau-runner")]
const SAME_SAGA: &str = r#"
    return function(c, input)
      local items, closed = {}, false
      c:handle_all({
        add = function(item) table.insert(items, item) end,
        close = function(how) closed = how end,
      })
      c:wait_until(function() return closed end)
      c:log("info", "closed")

      local tries = -1
      local found = c:poll(function() tries += 1 return c:ready(tries) end, { every = 10, timeout = 60 })
      local never = c:poll(function() return c:ready(0) end, { every = 10, timeout = 15 })

      local ok, e = pcall(function()
        return c:saga(function()
          c:reserve("chairs", 4)
          c:saga(function() return c:reserve("tables", 1) end)
          c:all({
            function() c:reserve("lamps", 2) end,
            function() c:sleep(1) c:reserve("rugs", 1) end,
          })
          return c:pay(9)
        end)
      end)
      if input.last then
        c:reserve(input.last, 1)
        c:rollback("no room")
      end
      return { items = items, found = found, never = never or null, failed = e.cause.message, charged = c:cost().amounts.USD }
    end
"#;

/// Handlers, polls, sagas and a rollback: the same undos, in the same order.
#[cfg(all(feature = "luau-runner", feature = "testing"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_saga_runs_alike_in_the_host_in_wasm_and_in_a_script() {
    use substantial::AsWorkflow;
    type Done<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;
    let kit = |kit: substantial::luau::Kit| {
        let twice = substantial::luau::StepOptions {
            retry: Some(substantial::Retry {
                max_attempts: 2,
                initial: Duration::from_secs(1),
                max: Duration::from_secs(1),
                multiplier: 1.0,
                deadline: Some(Duration::from_secs(300)),
            }),
            timeout: Some(Duration::from_secs(60)),
            heartbeat_timeout: Some(Duration::from_secs(30)),
        };
        kit.step("reserve", |item: String, n: u32| async move {
            substantial::charge("USD", 5)?;
            Done::Ok(format!("{n} {item}"))
        })
        .undo("reserve", |kept: String, item: String, n: u32| async move {
            match item != "piano" && kept == format!("{n} {item}") {
                true => Done::Ok(()),
                false => Err(format!("{kept} stays").into()),
            }
        })
        .step_with("pay", twice, |amount: u32| async move {
            substantial::heartbeat()?;
            Done::<u32>::Err(format!("{amount} declined").into())
        })
        .step("ready", |tries: u32| async move {
            Done::Ok((tries == 2).then_some("ready"))
        })
    };
    // § one ctp0q370t@q18rm, a5c1mfs8d@nc5jn, zjw5cess8@hpyqd, c5kkpjdz5@xgbrv, aeby9bgqd@7y8dx, mnzvwcyf2@atq1s, ztt9a58wy.e@tmkhb
    for (last, end) in [
        (None, None),
        (Some("beds"), Some("RolledBack")),
        (Some("piano"), Some("UndoFailed")),
    ] {
        let native = same_saga::ordering.workflow().untyped();
        let mut alike = Alike::new(native, "same_saga", kit, SAME_SAGA);
        for flow in alike.flows.clone() {
            let env = alike.env(&flow).await;
            let input = serde_json::json!({ "last": last });
            let run = env.start(&flow, input).id("r").await.unwrap();
            for item in ["chair", "lamp"] {
                run.send("add", item).await.unwrap();
                assert_eq!(alike.rest(&env, &run).await, RunStatus::Suspended);
            }
            run.send("close", false).await.unwrap();
            run.send("close", true).await.unwrap();
            while alike.rest(&env, &run).await == RunStatus::Suspended {
                env.advance(Duration::from_secs(1)).await.unwrap();
            }
            let ended = run.result().await;
            match end {
                None => assert_eq!(
                    ended.unwrap(),
                    serde_json::json!({
                        "items": ["chair", "lamp"], "found": "ready", "never": null,
                        "failed": "9 declined", "charged": "20",
                    })
                ),
                Some(end) => match ended {
                    Err(Error::RunFailed { error, .. }) => assert_eq!(error.kind, end),
                    other => panic!("{other:?}"),
                },
            }
            let undone = |e: &(String, String, serde_json::Value)| {
                e.2["name"].as_str().is_some_and(|n| n == "reserve.undo")
            };
            alike.note(&run).await;
            let undos = alike.told.last().unwrap().iter().filter(|e| undone(e));
            assert_eq!(undos.count(), 4 + usize::from(last.is_some()));
            env.close().await;
        }
        alike.check();
        let messages = [
            ("add", "chair".into()),
            ("add", "lamp".into()),
            ("close", true.into()),
        ];
        let input = serde_json::json!({ "last": last });
        let relayed = alike.relay(input, &messages, Duration::from_secs(1)).await;
        match (end, relayed) {
            (None, relayed) => assert_eq!(relayed.unwrap()["charged"], "20"),
            (Some(end), Err(Error::RunFailed { error, .. })) => assert_eq!(error.kind, end),
            (_, other) => panic!("{other:?}"),
        }
    }
}

/// A message whose value a handler does not decode blocks the run at once, whatever its code waits
/// for.
#[cfg(feature = "testing")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_message_no_handler_takes_blocks_a_wasm_workflow_as_the_host_s() {
    use substantial::AsWorkflow;
    let module = Module::new(&component("same_saga"), BOUNDS, |_| Ok(())).unwrap();
    let mut told = Vec::new();
    let native = same_saga::ordering.workflow().untyped();
    let wasm = module.workflow("ordering");
    // The message comes before the code binds its handler, or after.
    for (flow, before) in [
        (&native, true),
        (&wasm, true),
        (&native, false),
        (&wasm, false),
    ] {
        let t0 = "2030-01-07T09:00:00Z".parse().unwrap();
        let env = substantial::testing::Env::open(t0).await.unwrap();
        let worker = env.worker(vec![flow.clone()]);
        worker.preset(substantial::Preset::Script).start().unwrap();
        let input = serde_json::json!({ "last": null });
        let run = env.start(flow, input).id("r").await.unwrap();
        if !before {
            env.settle().await.unwrap();
        }
        run.send("add", 7).id("seven").await.unwrap();
        env.settle().await.unwrap();
        // § one aeby9bgqd.d@hytq7
        match run.result().raise_on_block().await {
            Err(Error::RunBlocked { error, .. }) => told.push(*error),
            other => panic!("{other:?}"),
        }
        env.close().await;
    }
    for error in told {
        assert_eq!(error.kind, "MessageDecode");
        assert!(
            error.message.starts_with("message \"add\" seven: "),
            "{error}"
        );
    }
}

/// The calls of `same_schedule`, in Luau.
#[cfg(feature = "luau-runner")]
const SAME_SCHEDULE: &str = r#"
    return function(c)
      c:schedule(function(at)
        at = c:note(math.floor(at * 1000 + 0.5))
        c:publish("last", at)
        return at % 86400000 < 43200000
      end)
      return "noon"
    end
"#;

#[cfg(all(feature = "luau-runner", feature = "testing"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_schedule_runs_alike_in_the_host_in_wasm_and_in_a_script() {
    use substantial::{AsWorkflow, Cron};
    let kit = |kit: substantial::luau::Kit| {
        kit.step("note", |at: i64| async move { Ok::<_, std::io::Error>(at) })
    };
    let native = same_schedule::ticking.workflow().untyped();
    let mut alike = Alike::new(native, "same_schedule", kit, SAME_SCHEDULE);
    // § one vnykycs34@n0n9n
    for flow in alike.flows.clone() {
        let env = alike.env(&flow).await;
        let hourly = Cron::new("0 * * * *", "UTC").unwrap();
        let run = (env.schedule(&flow, "tick", Some(hourly), 1).await).unwrap();
        let mut hours = 0;
        while alike.rest(&env, &run).await == RunStatus::Suspended {
            hours += 1;
            env.advance(Duration::from_secs(3600)).await.unwrap();
        }
        assert_eq!(hours, 3);
        assert_eq!(run.result().await.unwrap(), "noon");
        alike.note(&run).await;
        env.close().await;
    }
    alike.check();
}

/// The calls of `shared_verbs`, in Luau.
#[cfg(feature = "luau-runner")]
const SHARED_VERBS: &str = r#"
    return function(c, input)
      local before = c:now()
      c:sleep(1)
      c:sleep_until(before + 2)
      c:publish("at", 1)
      local patched = c:patched("new")
      local ok, e = pcall(function() return c:receive("none", { timeout = 1 }) end)
      c:send(c:chain(), "word", "sent", { id = "w" })
      local drawn = c:random() < 1 and #c:uuid() == 36
      local greeting = c:greet(input.name)
      local word = c:receive("word")
      return {
        greeting = greeting, word = word, late = not ok and e.kind == "WaitTimeout",
        patched = patched, drawn = drawn,
      }
    end
"#;

/// One history serves both runners: each goes on from what the other recorded, call for call, with
/// the same values and the same arguments of steps.
#[cfg(feature = "luau-runner")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_script_and_a_wasm_workflow_replay_each_others_history() {
    use substantial::luau;
    let module = Module::new(&component("shared_verbs"), BOUNDS, |_| Ok(())).unwrap();
    let limits = BOUNDS;
    let kit = luau::Kit::new(limits).step("greet", |name: String| async move {
        Ok::<_, std::io::Error>(format!("hello {name}"))
    });
    let script_of = kit.script("shared.luau", SHARED_VERBS).unwrap();
    let store = Arc::new(internal::MemoryStore::open("shared-verbs").unwrap());
    let sub = internal::create(store).await.unwrap();
    let flows = [module.workflow("shared"), script_of.workflow("shared")];
    let mut told = Vec::new();
    for (i, flow) in flows.iter().enumerate() {
        let worker = script(&sub, flow.clone()).start().unwrap();
        let input = serde_json::json!({ "name": "ada" });
        let run = sub.start(flow, input).id(&format!("r{i}")).await.unwrap();
        let ended = run.result().raise_on_block().timeout(LONG).await.unwrap();
        worker.shutdown().await.unwrap();
        assert_eq!(
            ended,
            serde_json::json!({
                "greeting": "hello ada", "word": "sent", "late": true, "patched": true, "drawn": true,
            })
        );
        let other = flows[1 - i].clone();
        assert_eq!(run.try_with(other).await.unwrap(), substantial::Trial::Same);
        let kinds = run.history().await.unwrap().into_iter();
        told.push(
            kinds
                .map(|e| (e.kind, e.data["args"].clone()))
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(told[0], told[1]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wasm_workflow_receives_a_message_or_its_timeout_passes() {
    let module = Module::new(&component("receive_with_timeout"), BOUNDS, |_| Ok(())).unwrap();
    for ns in namespaces() {
        let sub = internal::create(ns.store).await.unwrap();
        let workflow = module.workflow("receive_with_timeout");
        let worker = script(&sub, workflow.clone()).start().unwrap();
        let waits = serde_json::json!({"timeout_ms": 60_000});
        let received = sub.start(&workflow, waits).id("received").await.unwrap();
        received.send("note", "hi").await.unwrap();
        let expires = serde_json::json!({"timeout_ms": 200});
        let timed_out = sub.start(&workflow, expires).id("timed-out").await.unwrap();
        let note = received.result().timeout(LONG).await.unwrap();
        assert_eq!(note, "received hi", "{}", ns.name);
        let none = timed_out.result().timeout(LONG).await.unwrap();
        assert_eq!(none, "timed out", "{}", ns.name);
        worker.shutdown().await.unwrap();
    }
}

#[test]
fn a_wasm_workflow_importing_what_no_one_gives_is_refused() {
    // § de970qkh4@sdrb1
    let refused = Module::new(&component("sleep_then_step"), BOUNDS, |_| Ok(()));
    let Err(Error::ConfigError(message)) = refused else {
        panic!("a module whose counter no one gives is loaded");
    };
    // § end de970qkh4
    assert!(message.contains("example:embedder/counter"), "{message}");
}

#[test]
fn an_embedder_calls_an_export_of_its_own() {
    let module = sleep_then_step(Arc::default());
    // § jf9zy7nf7@pyh1d
    let mut linker = Linker::new(module.engine());
    linker
        .define_unknown_imports_as_traps(module.component())
        .unwrap();
    let mut store = Store::new(module.engine(), ());
    store.set_epoch_deadline((LONG.as_millis() / TICK.as_millis()) as u64);
    let instance = linker.instantiate(&mut store, module.component()).unwrap();
    let describe = instance
        .get_export_index(&mut store, None, "example:embedder/describe")
        .and_then(|i| instance.get_export_index(&mut store, Some(&i), "describe"))
        .unwrap();
    let describe = instance
        .get_typed_func::<(), (String,)>(&mut store, &describe)
        .unwrap();
    let (description,) = describe.call(&mut store, ()).unwrap();
    // § end jf9zy7nf7
    assert_eq!(description, "sleeps, then greets");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wasm_workflow_past_its_bounds_traps_and_its_worker_goes_on() {
    let module = Module::new(&component("bounds"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("bounds");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let start = |past: &'static str| {
        let input = serde_json::json!({ "past": past });
        sub.start(&workflow, input).id(past)
    };
    let code_time = start("code-time").await.unwrap();
    let step_time = start("step-time").await.unwrap();
    let step_memory = start("step-memory").await.unwrap();
    let code_memory = start("code-memory").await.unwrap();
    let refused = start("refused").await.unwrap();
    let held = start("held").await.unwrap();
    let within = start("within").await.unwrap();
    // § bjjzh59f9.b@zceez
    for past in [&code_time, &refused, &held] {
        let error = blocked(&sub, &workflow, past.chain()).await;
        assert_eq!(error.kind, "WasmTrap", "{}: {error:?}", ns.name);
    }
    // § end bjjzh59f9.b
    // § bjjzh59f9.c@3cf4p
    let cause = step_time.result().timeout(LONG).await.unwrap();
    assert_eq!(cause, "StepTimeout", "{}", ns.name);
    // § end bjjzh59f9.c
    // § bjjzh59f9.a@psfzs
    let cause = step_memory.result().timeout(LONG).await.unwrap();
    assert_eq!(cause, "WasmTrap", "{}", ns.name);
    let error = blocked(&sub, &workflow, code_memory.chain()).await;
    assert_eq!(error.kind, "WasmTrap", "{}: {error:?}", ns.name);
    // § end bjjzh59f9.a
    // § jy9pjegjy.b@b48rn
    // A step tried thrice if it failed retryably.
    let kinds = kinds(&step_memory).await;
    assert!(
        !kinds.contains(&"step_retry".to_owned()),
        "{}: {kinds:?}",
        ns.name
    );
    // § end jy9pjegjy.b
    let grown = within.result().timeout(LONG).await.unwrap();
    assert_eq!(grown, (1 << 20).to_string(), "{}", ns.name);
    worker.shutdown().await.unwrap();
}

#[test]
fn bounds_with_no_memory_or_under_a_tick_are_refused() {
    let wasm = component("receive_with_timeout");
    // § bjjzh59f9.d@93tdh
    for limits in [
        Limits {
            memory: 0,
            ..BOUNDS
        },
        Limits {
            code_time: TICK / 2,
            ..BOUNDS
        },
    ] {
        let refused = Module::new(&wasm, limits, |_| Ok(()));
        assert!(matches!(refused, Err(Error::ConfigError(_))), "{limits:?}");
    }
    // § end bjjzh59f9.d
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wasm_workflow_awaits_its_calls_through_any_combinator() {
    let module = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("edges");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    // § gtezqzzdn@n3fvk
    for (edge, slept) in [("unordered", "2"), ("join-all", "40")] {
        let input = serde_json::json!({ "edge": edge });
        let run = sub.start(&workflow, input).id(edge).await.unwrap();
        let ended = run.result().timeout(LONG).await.unwrap();
        assert_eq!(ended, slept, "{}: {edge}", ns.name);
    }
    // § end gtezqzzdn
    worker.shutdown().await.unwrap();
}

/// The undos of a saga reach the steps of one still open inside it, as in the Rust host.
#[tokio::test]
async fn a_saga_of_a_wasm_workflow_undoes_the_steps_of_one_open_inside_it() {
    let module = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let sub = internal::create(on_memory().store).await.unwrap();
    let workflow = module.workflow("edges");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let input = serde_json::json!({ "edge": "nested-saga" });
    let run = sub.start(&workflow, input).await.unwrap();
    let marked = async || {
        let history = run.history().await.unwrap();
        history.iter().filter(|e| e.kind == "step").count() == 2
    };
    eventually("both steps ended", marked).await;
    run.send("fail", true).await.unwrap();
    assert_eq!(run.result().timeout(LONG).await.unwrap(), "true");
    let history = run.history().await.unwrap();
    let steps = history.iter().filter(|e| e.kind == "step");
    let steps: Vec<_> = steps.map(|e| e.data["name"].as_str().unwrap()).collect();
    assert_eq!(steps, ["mark", "mark", "mark.undo", "mark.undo"]);
    worker.shutdown().await.unwrap();
}

/// The SDK reads JSON in the module, with a parser of its own build.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wasm_workflow_reads_a_double_with_the_same_bits() {
    let module = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let mut given = vec![12.393315929284107, 5e-324, f64::MAX];
    given.extend((0..2_000).map(|_| rand::random::<f64>() * 100.0));
    given.extend(
        (0..2_000)
            .map(|_| f64::from_bits(rand::random()))
            .filter(|v| v.is_finite()),
    );
    let bits: Vec<String> = given.iter().map(|v| v.to_bits().to_string()).collect();
    let sub = substantial::Substantial::create("memory://wasm-doubles")
        .await
        .unwrap();
    let workflow = module.workflow("edges");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let input = serde_json::json!({ "edge": "doubles" });
    let run = sub.start(&workflow, input).await.unwrap();
    run.send("doubles", &given).await.unwrap();
    let read = run.result().timeout(LONG).await.unwrap();
    let read: Vec<&str> = read.as_str().unwrap().split(' ').collect();
    // § e1dc4dar4.b@2swnd
    let changed = (bits.iter().chain(&bits).zip(&read))
        .filter(|(a, b)| a != *b)
        .count();
    assert_eq!((read.len(), changed), (2 * bits.len(), 0));
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wasm_workflow_duration_past_the_longest_blocks_its_run_and_the_worker_goes_on() {
    let module = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("edges");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    // § b60bm4szk@r039r
    for edge in ["huge-sleep", "huge-receive", "max-sleep"] {
        let input = serde_json::json!({ "edge": edge });
        let run = sub.start(&workflow, input).id(edge).await.unwrap();
        let error = blocked(&sub, &workflow, run.chain()).await;
        assert_eq!(
            error.kind, "InvalidArgument",
            "{}: {edge} {error:?}",
            ns.name
        );
    }
    // § end b60bm4szk
    let input = serde_json::json!({ "edge": "unordered" });
    let after = sub.start(&workflow, input).id("after").await.unwrap();
    assert_eq!(
        after.result().timeout(LONG).await.unwrap(),
        "2",
        "{}",
        ns.name
    );
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wasm_workflow_returning_a_verb_error_ends_as_the_host_code_would() {
    let module = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("edges");
    let native = substantial::Workflow::without_input("native", |c| async move {
        c.receive::<String>("never")
            .timeout(Duration::from_millis(10))
            .await
    });
    let worker = script(&sub, (workflow.clone(), native.clone()))
        .start()
        .unwrap();
    let input = serde_json::json!({ "edge": "timeout-returned" });
    let wasm_run = sub.start(&workflow, input).id("wasm").await.unwrap();
    let native_run = sub.start(&native, ()).id("native").await.unwrap();
    // § q2x1ma914@kw9ja
    let ended = |r: substantial::Result<_>| match r {
        Err(Error::RunFailed { error, .. }) => *error,
        other => panic!("{}: ended {other:?}", ns.name),
    };
    let from_wasm = ended(wasm_run.result().timeout(LONG).await.map(|_| ()));
    let from_native = ended(native_run.result().timeout(LONG).await.map(|_| ()));
    assert_eq!(from_wasm, from_native, "{}", ns.name);
    assert_eq!(from_wasm.kind, "WaitTimeout", "{}", ns.name);
    // § end q2x1ma914
    worker.shutdown().await.unwrap();
}

/// The Wasm workflows an embedder loaded, by the name its runs give: a digest in production.
type Shelf = Arc<Mutex<std::collections::HashMap<String, Module>>>;

/// The embedder's one workflow, which runs the Wasm workflow its input names with the input it holds.
fn by_name(shelf: Shelf) -> substantial::Workflow<serde_json::Value> {
    substantial::Workflow::new(
        "by-name",
        move |c: substantial::Context, input: serde_json::Value| {
            let shelf = shelf.clone();
            async move {
                let name = input["module"].as_str().unwrap_or_default().to_owned();
                let module = shelf.lock().unwrap().get(&name).cloned();
                let module = module
                    .ok_or_else(|| Error::InvalidArgument(format!("no Wasm workflow {name}")))?;
                module.run(c, input["input"].clone()).await
            }
        },
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_workflow_of_the_embedder_runs_the_wasm_workflows_its_runs_name() {
    let edges = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let shelf = Shelf::default();
    let workflow = by_name(shelf.clone());
    let worker = script(&sub, workflow.clone()).start().unwrap();
    // § c53nbqaa7@e0fr1
    // Loaded once the worker serves: what a Wasm workflow published later is.
    let bumps = Arc::new(AtomicU32::new(0));
    let greeter = sleep_then_step(bumps.clone());
    (shelf.lock().unwrap()).insert("sleep_then_step".into(), greeter);
    (shelf.lock().unwrap()).insert("edges".into(), edges.clone());
    let input = serde_json::json!({"module": "sleep_then_step", "input": {"name": "wasm"}});
    let greeted = sub.start(&workflow, input).id("greeted").await.unwrap();
    let input = serde_json::json!({"module": "edges", "input": {"edge": "unordered"}});
    let edged = sub.start(&workflow, input).id("edged").await.unwrap();
    let greeting = greeted.result().timeout(LONG).await.unwrap();
    assert_eq!(greeting, "hello wasm, greeting 1", "{}", ns.name);
    assert_eq!(
        edged.result().timeout(LONG).await.unwrap(),
        "2",
        "{}",
        ns.name
    );
    assert_eq!(bumps.load(Ordering::SeqCst), 1, "{}", ns.name);
    // § end c53nbqaa7
    let input = serde_json::json!({"module": "none", "input": {}});
    let unknown = sub.start(&workflow, input).id("unknown").await.unwrap();
    let error = blocked(&sub, &workflow, unknown.chain()).await;
    assert_eq!(error.kind, "InvalidArgument", "{}: {error:?}", ns.name);
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wasm_run_ends_on_another_worker_that_loads_its_module_anew() {
    for ns in namespaces() {
        let suspended = Arc::new(AtomicU32::new(0));
        let seen = suspended.clone();
        let sub = internal::create(ns.store)
            .observe(move |e| {
                if matches!(e, Observed::Replay(r) if r.end == "suspended") {
                    seen.fetch_add(1, Ordering::SeqCst);
                }
            })
            .await
            .unwrap();
        let (first, second) = (Shelf::default(), Shelf::default());
        let bumps_first = Arc::new(AtomicU32::new(0));
        let bumps_second = Arc::new(AtomicU32::new(0));
        let greeter = sleep_then_step(bumps_first.clone());
        (first.lock().unwrap()).insert("sleep_then_step".into(), greeter);
        let worker = script(&sub, by_name(first.clone())).start().unwrap();
        let input = serde_json::json!({"module": "sleep_then_step", "input": {"name": "wasm"}});
        let run = sub
            .start(&by_name(first), input)
            .id("handed")
            .await
            .unwrap();
        eventually("the run suspended on its sleep", async || {
            suspended.load(Ordering::SeqCst) > 0
        })
        .await;
        worker.shutdown().await.unwrap();
        // § c53nbqaa7.a@mn5hs
        // Another process: its own module, loaded anew from the same bytes.
        let greeter = sleep_then_step(bumps_second.clone());
        (second.lock().unwrap()).insert("sleep_then_step".into(), greeter);
        let worker = script(&sub, by_name(second)).start().unwrap();
        let greeting = run.result().timeout(LONG).await.unwrap();
        assert_eq!(greeting, "hello wasm, greeting 1", "{}", ns.name);
        assert_eq!(bumps_first.load(Ordering::SeqCst), 0, "{}", ns.name);
        assert_eq!(bumps_second.load(Ordering::SeqCst), 1, "{}", ns.name);
        // § end c53nbqaa7.a
        worker.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_embedders_async_function_runs_in_a_step_that_knows_its_key() {
    let ns = on_memory();
    let keys: Arc<tokio::sync::Mutex<Vec<String>>> = Arc::default();
    let held = keys.clone();
    let imports = move |linker: &mut Linker<StepState>| {
        linker
            .instance("example:embedder/counter")?
            .func_wrap_async("bump", move |_, (): ()| {
                let held = held.clone();
                Box::new(async move {
                    let mut keys = held.lock().await;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    keys.push(substantial::step_key());
                    Ok((u32::try_from(keys.len()).unwrap(),))
                })
            })
    };
    let module = Module::new(&component("sleep_then_step"), BOUNDS, imports).unwrap();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("sleep_then_step");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let input = serde_json::json!({"name": "wasm"});
    let run = sub.start(&workflow, input).id("keyed").await.unwrap();
    let greeting = run.result().timeout(LONG).await.unwrap();
    assert_eq!(greeting, "hello wasm, greeting 1", "{}", ns.name);
    assert_eq!(*keys.lock().await, ["keyed/greet/0"], "{}", ns.name);
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_wasm_workflow_ends_cancelled_with_its_reason() {
    let module = Module::new(&component("receive_with_timeout"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("receive_with_timeout");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let input = serde_json::json!({"timeout_ms": 60_000});
    let run = sub.start(&workflow, input).id("cancelled").await.unwrap();
    run.cancel("stop").await.unwrap();
    match run.result().timeout(LONG).await {
        Err(Error::RunFailed {
            status: RunStatus::Cancelled,
            error,
            ..
        }) => assert_eq!(error.message, "stop", "{}", ns.name),
        other => panic!("{}: {other:?}", ns.name),
    }
    worker.shutdown().await.unwrap();
}

// What a verb costs through a Wasm workflow beside the host's own code is a measure, not a check:
// `cargo bench -p substantial --features wasm-runner --bench wasm_verb` (benches/wasm_verb.rs).

/// The kinds of `run`'s history, in order.
async fn kinds<O>(run: &substantial::Run<O>) -> Vec<String> {
    (run.history().await.unwrap().into_iter())
        .map(|e| e.kind)
        .collect()
}

/// A state between two turns crosses to the runner only when the run is compressed with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_loop_of_a_wasm_workflow_holds_any_state_until_a_compression() {
    let module = Module::new(&component("failures"), BOUNDS, |_| Ok(())).unwrap();
    let workflow = module.workflow("failures");
    let input = serde_json::json!({ "failure": "nan-state" });
    let store = Arc::new(internal::MemoryStore::open("nan-state").unwrap());
    let sub = internal::create(store).await.unwrap();
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let run = sub.start(&workflow, &input).id("whole").await.unwrap();
    assert_eq!(run.result().timeout(LONG).await.unwrap(), 1.0);
    worker.shutdown().await.unwrap();
    let compressing = script(&sub, workflow.clone()).set("continue_as_new_after", "0");
    let worker = compressing.start().unwrap();
    let run = sub.start(&workflow, &input).id("compressed").await.unwrap();
    let error = blocked(&sub, &workflow, run.chain()).await;
    assert_eq!(error.kind, "NotCompressible", "{error:?}");
    worker.shutdown().await.unwrap();
}

/// The failure `run` ended with, which fails the test unless it failed.
async fn failed<O: std::fmt::Debug + serde::de::DeserializeOwned + Send + 'static>(
    run: &substantial::Run<O>,
) -> (substantial::Failure, Option<substantial::Failure>) {
    match run.result().timeout(LONG).await {
        Err(Error::RunFailed { error, cause, .. }) => (*error, cause.map(|c| *c)),
        other => panic!("{}: ended {other:?}", run.chain()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_time_of_the_code_counts_anew_from_each_verb_it_calls() {
    // Each segment far within the code's time, the same work in one segment past it.
    let limits = Limits {
        code_time: Duration::from_millis(100),
        ..BOUNDS
    };
    let module = Module::new(&component("bounds"), limits, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("bounds");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    // § bjjzh59f9.b@nhcf7
    let segments = serde_json::json!({"past": "segments", "spins": 50_000, "segments": 600});
    let segments = sub.start(&workflow, segments).id("segments").await.unwrap();
    let whole = serde_json::json!({"past": "segments", "spins": 30_000_000, "segments": 1});
    let whole = sub.start(&workflow, whole).id("whole").await.unwrap();
    let timed_out = serde_json::json!({"past": "timed-out", "spins": 1_000_000, "segments": 40});
    let timed_out = sub
        .start(&workflow, timed_out)
        .id("timed-out")
        .await
        .unwrap();
    let ended = segments.result().timeout(LONG).await.unwrap();
    assert_eq!(ended, "600 segments");
    let ended = timed_out.result().timeout(LONG).await.unwrap();
    assert_eq!(ended, "40 segments");
    assert_eq!(
        blocked(&sub, &workflow, whole.chain()).await.kind,
        "WasmTrap"
    );
    // § end bjjzh59f9.b
    worker.shutdown().await.unwrap();
}

/// A `receive` that a branch of the module dropped takes no message.
#[tokio::test]
async fn a_receive_a_wasm_workflow_gave_up_takes_no_message() {
    let module = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let sub = internal::create(on_memory().store).await.unwrap();
    let workflow = module.workflow("edges");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    for edge in ["ticking", "ticking-timed"] {
        let input = serde_json::json!({ "edge": edge });
        let run = sub.start(&workflow, input).id(edge).await.unwrap();
        // The second is sent once a receive lost, whenever the ticks fall.
        for (job, timers) in [("first", 2), ("second", 4), ("third", 0)] {
            let ticks = async || {
                let history = run.history().await.unwrap();
                history.iter().filter(|e| e.kind == "fired").count() >= timers
            };
            eventually("a tick", ticks).await;
            run.send("job", job).await.unwrap();
        }
        // § one p6tzbmjaq.b@eaekr
        let jobs = run.result().timeout(LONG).await.unwrap();
        assert_eq!(jobs, "first second third", "{edge}");
    }
    worker.shutdown().await.unwrap();
}

/// Takes half a second of the clock for each line logged, and next to nothing of the processor.
struct SlowLog(Arc<AtomicU32>);

impl tracing::Subscriber for SlowLog {
    fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
        meta.is_event()
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {
        self.0.fetch_add(1, Ordering::Relaxed);
        std::thread::sleep(Duration::from_millis(500));
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

// One thread, so that the worker logs to the subscriber set here.
#[tokio::test]
async fn the_time_of_the_code_is_the_processors_and_not_the_clocks() {
    let limits = Limits {
        code_time: Duration::from_millis(100),
        ..BOUNDS
    };
    let module = Module::new(&component("bounds"), limits, |_| Ok(())).unwrap();
    let lines = Arc::new(AtomicU32::new(0));
    let _slow = tracing::subscriber::set_default(SlowLog(lines.clone()));
    let store = Arc::new(internal::MemoryStore::open("slow-log").unwrap());
    let sub = internal::create(store).await.unwrap();
    let workflow = module.workflow("bounds");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let input = serde_json::json!({"past": "logged", "spins": 100_000});
    let run = sub.start(&workflow, input).id("logged").await.unwrap();
    // § bjjzh59f9.b@n58na
    let ended = run.result().raise_on_block().timeout(LONG).await.unwrap();
    assert_eq!(ended, "logged");
    // § end bjjzh59f9.b
    assert!(lines.load(Ordering::Relaxed) > 0, "nothing was logged");
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wasm_workflow_runs_its_branches_at_once_in_the_order_it_calls() {
    let module = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("edges");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let input = serde_json::json!({ "edge": "parallel" });
    let run = sub.start(&workflow, input).id("parallel").await.unwrap();
    assert_eq!(
        run.result().timeout(LONG).await.unwrap(),
        "both",
        "{}",
        ns.name
    );
    let input = serde_json::json!({ "edge": "first-step" });
    let first = sub.start(&workflow, input).id("first").await.unwrap();
    assert_eq!(first.result().timeout(LONG).await.unwrap(), "[1.5]");
    let history = run.history().await.unwrap();
    // § gtezqzzdn@nkqhy
    // Both timers taken before either fired: the branches ran at once.
    let kinds: Vec<&str> = history.iter().map(|e| e.kind.as_str()).collect();
    assert_eq!(
        kinds,
        ["timer", "timer", "fired", "fired", "completed"],
        "{}",
        ns.name
    );
    // § end gtezqzzdn
    // § gtezqzzdn.a@ckceb
    // The longer sleep, called first, is the first timer.
    let timers: Vec<_> = (history.iter())
        .filter(|e| e.kind == "timer")
        .map(|e| (e.data["occurrence"].clone(), e.data["until"].to_string()))
        .collect();
    assert!(timers[0].1 > timers[1].1, "{}: {timers:?}", ns.name);
    // § end gtezqzzdn.a
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wait_that_nothing_would_end_traps() {
    let module = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("edges");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    // § gtezqzzdn.c@vzpcr
    for edge in ["wait-none", "wait-taken"] {
        let input = serde_json::json!({ "edge": edge });
        let run = sub.start(&workflow, input).id(edge).await.unwrap();
        let error = blocked(&sub, &workflow, run.chain()).await;
        assert_eq!(error.kind, "WasmTrap", "{}: {edge}", ns.name);
    }
    // § end gtezqzzdn.c
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_replay_and_every_attempt_runs_in_an_instance_of_its_own() {
    let module = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("edges");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let input = serde_json::json!({ "edge": "fresh" });
    let run = sub.start(&workflow, input).id("fresh").await.unwrap();
    // § s3vk5gvsj@jwfhg
    // Each count starts from zero: no replay or attempt saw another's memory.
    assert_eq!(
        run.result().timeout(LONG).await.unwrap(),
        "1,1,1",
        "{}",
        ns.name
    );
    // § end s3vk5gvsj
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_code_calling_what_a_step_calls_and_a_step_calling_a_verb_trap() {
    let edges = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let greeter = sleep_then_step(Arc::default());
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let (edges, greeter) = (edges.workflow("edges"), greeter.workflow("sleep_then_step"));
    let worker = script(&sub, (edges.clone(), greeter.clone()))
        .start()
        .unwrap();
    // § mry4d64zv.a@9n5qj
    let input = serde_json::json!({ "edge": "code-step-key" });
    let keyed = sub.start(&edges, input).id("code-step-key").await.unwrap();
    let error = blocked(&sub, &edges, keyed.chain()).await;
    assert_eq!(error.kind, "WasmTrap", "{}", ns.name);
    let input = serde_json::json!({ "name": "bump-in-code" });
    let bumped = sub.start(&greeter, input).id("bump-in-code").await.unwrap();
    let error = blocked(&sub, &greeter, bumped.chain()).await;
    assert_eq!(error.kind, "WasmTrap", "{}", ns.name);
    let input = serde_json::json!({ "edge": "step-verb" });
    let verb = sub.start(&edges, input).id("step-verb").await.unwrap();
    assert_eq!(
        verb.result().timeout(LONG).await.unwrap(),
        "WasmTrap",
        "{}",
        ns.name
    );
    // § end mry4d64zv.a
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_step_that_export_does_not_list_fails_not_retryable() {
    let module = Module::new(&component("edges"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("edges");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let input = serde_json::json!({ "edge": "unlisted" });
    let run = sub.start(&workflow, input).id("unlisted").await.unwrap();
    // § ztt9a58wy.d@agsd7
    assert_eq!(
        run.result().timeout(LONG).await.unwrap(),
        "Error false",
        "{}",
        ns.name
    );
    // § end ztt9a58wy.d
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wasm_workflow_blocks_on_what_json_cannot_hold_and_fails_as_its_steps_say() {
    let module = Module::new(&component("failures"), BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("failures");
    let native = substantial::Workflow::without_input("native", |_c| async move {
        Err::<(), _>(Error::Fail(substantial::Failure {
            kind: "Mine".into(),
            message: "mine".into(),
            retryable: false,
            details: Some(serde_json::json!({ "why": "mine" })),
        }))
    });
    let worker = script(&sub, (workflow.clone(), native.clone()))
        .start()
        .unwrap();
    let native_run = sub.start(&native, ()).id("native").await.unwrap();
    let start = |failure: &'static str| {
        let input = serde_json::json!({ "failure": failure });
        sub.start(&workflow, input).id(failure)
    };
    // § ea0fw6qrw.b@wpkvx
    for (failure, kind) in [
        ("nan-result", "Json"),
        ("nan-message", "InvalidArgument"),
        ("huge-published", "InvalidArgument"),
        ("nan-arguments", "InvalidArgument"),
    ] {
        let run = start(failure).await.unwrap();
        let error = blocked(&sub, &workflow, run.chain()).await;
        assert_eq!(error.kind, kind, "{}: {failure}", ns.name);
    }
    // § end ea0fw6qrw.b
    // § b60bm4szk.a@y5sqf
    for failure in [
        "fraction-sleep",
        "fraction-receive",
        "fraction-wait",
        "fraction-step",
        "fraction-every",
        "fraction-timeout",
    ] {
        let run = start(failure).await.unwrap();
        let error = blocked(&sub, &workflow, run.chain()).await;
        assert_eq!(error.kind, "InvalidArgument", "{}: {failure}", ns.name);
        assert_eq!(kinds(&run).await, [""; 0], "{}: {failure}", ns.name);
    }
    // § end b60bm4szk.a
    // § ztt9a58wy.c@3810z
    for (failure, cause, retried) in [
        ("nan-value", ("Json", false), false),
        ("step-error", ("Error", true), true),
        ("step-permanent", ("Error", false), false),
        ("step-wrapped", ("Error", false), false),
    ] {
        let run = start(failure).await.unwrap();
        let (error, of) = failed(&run).await;
        assert_eq!(error.kind, "StepFailed", "{}: {failure}", ns.name);
        let of = of.unwrap_or_else(|| panic!("{}: {failure} has no cause", ns.name));
        assert_eq!(
            (of.kind.as_str(), of.retryable),
            cause,
            "{}: {failure}",
            ns.name
        );
        let kinds = kinds(&run).await;
        let was_retried = kinds.contains(&"step_retry".to_owned());
        assert_eq!(was_retried, retried, "{}: {failure} {kinds:?}", ns.name);
    }
    // § end ztt9a58wy.c
    // § q2x1ma914@svrkd
    let run = start("own-failure").await.unwrap();
    let native = native_run.result().timeout(LONG).await;
    let Err(Error::RunFailed { error: native, .. }) = native else {
        panic!("{}: the native failure ended {native:?}", ns.name);
    };
    let (error, _) = failed(&run).await;
    assert_eq!(error, *native, "{}", ns.name);
    assert_eq!(error.kind, "Mine", "{}", ns.name);
    // § end q2x1ma914
    worker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_abandoned_attempt_stops_at_once_and_a_host_error_traps_its_attempt() {
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let bumps = Arc::new(AtomicU32::new(0));
    let spinning = sleep_then_step(bumps.clone()).workflow("sleep_then_step");
    let failing = Module::new(
        &component("sleep_then_step"),
        BOUNDS,
        |linker: &mut Linker<StepState>| {
            linker.instance("example:embedder/counter")?.func_wrap(
                "bump",
                |_, (): ()| -> wasmtime::Result<(u32,)> {
                    Err(wasmtime::format_err!("the counter is down"))
                },
            )
        },
    )
    .unwrap()
    .workflow("failing");
    let worker = script(&sub, (spinning.clone(), failing.clone()))
        .start()
        .unwrap();
    // § ztt9a58wy.b@b2k49
    let input = serde_json::json!({ "name": "spin" });
    let spun = sub.start(&spinning, input).id("spin").await.unwrap();
    assert_eq!(
        spun.result().timeout(LONG).await.unwrap(),
        "StepTimeout",
        "{}",
        ns.name
    );
    let after = bumps.load(Ordering::SeqCst);
    assert!(after > 0, "{}: the step never bumped", ns.name);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(bumps.load(Ordering::SeqCst), after, "{}", ns.name);
    // § end ztt9a58wy.b
    // § jy9pjegjy.c@e684j
    let input = serde_json::json!({ "name": "wasm" });
    let down = sub.start(&failing, input).id("down").await.unwrap();
    let (error, cause) = failed(&down).await;
    assert_eq!(error.kind, "StepFailed", "{}", ns.name);
    let cause = cause.unwrap_or_else(|| panic!("{}: no cause", ns.name));
    assert_eq!(
        (cause.kind.as_str(), cause.retryable),
        ("WasmTrap", false),
        "{}",
        ns.name
    );
    assert!(
        cause.message.contains("the counter is down"),
        "{}: {cause:?}",
        ns.name
    );
    // § end jy9pjegjy.c
    worker.shutdown().await.unwrap();
}

/// The component of the text `wat`.
fn wat(wat: &str) -> Vec<u8> {
    ::wat::parse_str(wat).expect("the text is a component")
}

#[test]
fn a_module_with_threads_does_not_compile() {
    // § ad2tnbnvg@8d2qk
    let shared = wat("(component (core module (memory 1 1 shared)))");
    let Err(Error::ConfigError(message)) = Module::new(&shared, BOUNDS, |_| Ok(())) else {
        panic!("a module with a shared memory loaded");
    };
    assert!(message.contains("does not compile"), "{message}");
    // § end ad2tnbnvg
}

#[test]
fn a_module_of_another_minor_version_of_the_world_is_refused() {
    let importing = |version: &str| {
        wat(&format!(
            r#"(component (import "substantial:wasm/context@{version}"
                (instance (export "chain" (func (result string))))))"#
        ))
    };
    // § j67tqxstm.a@01hc8
    let Err(Error::ConfigError(message)) = Module::new(&importing("0.2.0"), BOUNDS, |_| Ok(()))
    else {
        panic!("a module of the world 0.2.0 loaded");
    };
    assert!(message.contains("imports what neither"), "{message}");
    // A patch version links: what refuses these is their missing export.
    for version in ["0.1.0", "0.1.1", "0.1.99"] {
        let Err(Error::ConfigError(message)) = Module::new(&importing(version), BOUNDS, |_| Ok(()))
        else {
            panic!("a module with no export loaded");
        };
        assert!(message.contains("exports no"), "{version}: {message}");
    }
    // § end j67tqxstm.a
}

/// `component`, naming the version `version` of the world wherever it named its own.
fn of_version(mut component: Vec<u8>, version: &str) -> Vec<u8> {
    let own = b"@0.1.1";
    assert_eq!(version.len(), own.len());
    let named: Vec<usize> = (0..component.len() - own.len())
        .filter(|&i| component[i..].starts_with(own))
        .collect();
    assert!(!named.is_empty(), "the component names no version");
    for i in named {
        component[i..i + own.len()].copy_from_slice(version.as_bytes());
    }
    component
}

/// A module compiled before the world had its last verbs, or after it gains others.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_module_of_another_patch_of_the_world_runs() {
    // § j67tqxstm.a@r38mk
    for version in ["@0.1.0", "@0.1.9"] {
        let bytes = of_version(component("same_source"), version);
        let module = Module::new(&bytes, BOUNDS, |_| Ok(())).unwrap();
        let ns = on_memory();
        let sub = internal::create(ns.store).await.unwrap();
        let workflow = module.workflow("same_source");
        let worker = script(&sub, workflow.clone()).start().unwrap();
        let input = serde_json::json!({"name": "old"});
        let run = sub.start(&workflow, input).await.unwrap();
        let greeting = run.result().timeout(LONG).await.unwrap();
        let greeted = format!("hello old, step {}/greet/0", run.chain());
        assert_eq!(greeting, greeted, "{}: {version}", ns.name);
        worker.shutdown().await.unwrap();
    }
    // § end j67tqxstm.a
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_module_whose_workflow_has_other_types_loads_then_blocks_its_runs() {
    let other = wat(r#"(component
            (core module $m (func (export "f")))
            (core instance $i (instantiate $m))
            (func $f (canon lift (core func $i "f")))
            (instance $w (export "run" (func $f)) (export "step" (func $f)))
            (export "substantial:wasm/workflow@0.1.0" (instance $w)))"#);
    // § jf9zy7nf7.a@20c3h
    let module = Module::new(&other, BOUNDS, |_| Ok(())).unwrap();
    let ns = on_memory();
    let sub = internal::create(ns.store).await.unwrap();
    let workflow = module.workflow("other");
    let worker = script(&sub, workflow.clone()).start().unwrap();
    let run = sub
        .start(&workflow, serde_json::json!({}))
        .id("other")
        .await
        .unwrap();
    let error = blocked(&sub, &workflow, run.chain()).await;
    assert_eq!(error.kind, "ConfigError", "{}", ns.name);
    worker.shutdown().await.unwrap();
    // § end jf9zy7nf7.a
}
