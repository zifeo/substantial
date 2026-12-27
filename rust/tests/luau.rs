//! Workflows written in Luau, served through the Luau runner from their source.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use common::script;
use serde_json::{Value, json};
use substantial as s;
use substantial::luau::{Kit, Limits, StepOptions};
use substantial::testing::Env;
use substantial::{Error, RunStatus};

const LIMITS: Limits = Limits {
    memory: 16 << 20,
    code_time: Duration::from_millis(500),
};

fn kit() -> Kit {
    Kit::new(LIMITS).step("echo", |value: Value| async move {
        Ok::<_, anyhow::Error>(value)
    })
}

async fn env() -> Env {
    let t0 = chrono::DateTime::parse_from_rfc3339("2026-11-06T09:00:00Z").unwrap();
    Env::open(t0.into()).await.unwrap()
}

/// `order`, a child that waits for its answer and ends with it.
fn order() -> s::Workflow<Value> {
    s::Workflow::new("order", |c: s::Context, input: Value| async move {
        c.publish("order", &input)?;
        c.receive::<Value>("answer").await
    })
}

/// The workflow of `source`, a function of `c` and `input`, started once and settled.
async fn started(env: &Env, kit: &Kit, source: &str, input: Value) -> s::Run<Value> {
    let flow = kit.script("flow.luau", source).unwrap().workflow("flow");
    env.worker(vec![flow.clone(), order()])
        .preset(s::Preset::Script)
        .start()
        .unwrap();
    let run = env.start(&flow, input).id("r").await.unwrap();
    env.settle().await.unwrap();
    run
}

/// What `source`, the body of a workflow, ends with.
async fn ended(kit: &Kit, body: &str, input: Value) -> Result<Value, Error> {
    let env = env().await;
    let source = format!("return function(c, input) {body}\nend");
    let run = started(&env, kit, &source, input).await;
    let ended = run
        .result()
        .raise_on_block()
        .timeout(Duration::from_secs(5));
    let ended = ended.await;
    env.close().await;
    ended
}

/// The value that the body of a workflow without steps gives.
async fn value(body: &str) -> Value {
    ended(&kit(), body, json!({})).await.unwrap()
}

/// What blocks a run whose workflow has this body.
async fn blocks(kit: &Kit, body: &str) -> s::Failure {
    match ended(kit, body, json!({})).await {
        Err(Error::RunBlocked { error, .. }) => *error,
        other => panic!("{body}: {other:?}"),
    }
}

/// What fails a run whose workflow has this body.
async fn fails(kit: &Kit, body: &str) -> s::Failure {
    match ended(kit, body, json!({})).await {
        Err(Error::RunFailed { error, .. }) => *error,
        other => panic!("{body}: {other:?}"),
    }
}

#[tokio::test]
async fn a_script_calls_every_verb_of_the_context() {
    let source = r#"
        return function(c, input)
          local before = c:now()
          c:sleep(minutes(1))
          c:sleep_until(before + minutes(2))
          local slept = c:now() - before
          c:publish("seen", { who = input.who })
          local a = c:start("order", { task = "a" }, { id = c:chain() .. ".a" })
          local b = c:start("order", { task = "b" })
          c:send(a:chain(), "answer", { n = 1 })
          b:send("answer", { n = 2 })
          local both = c:wait_until(function() return a:done() and b:done() end)
          local late = c:wait_until(function() return false end, { timeout = 5 })
          local ok, none = pcall(function() return c:receive("nothing", { timeout = 5 }) end)
          return {
            slept = slept, both = both, late = late,
            a = a:result(), again = c:result(a:chain()), b = b:result(),
            none = none.kind, ok = ok,
            chance = c:random() < 1, id = #c:uuid(), patched = c:patched("new"),
            cost = c:cost().requests > 0, echo = c:echo({ 1, 2 }), who = input.who,
          }
        end
    "#;
    let env = env().await;
    let run = started(&env, &kit(), source, json!({ "who": "ada" })).await;
    env.advance(s::minutes(10)).await.unwrap();
    let expected = json!({
        "slept": 120, "both": true, "late": false,
        "a": { "n": 1 }, "again": { "n": 1 }, "b": { "n": 2 },
        "none": "WaitTimeout", "ok": false,
        "chance": true, "id": 36, "patched": true,
        "cost": true, "echo": [1, 2], "who": "ada",
    });
    assert_eq!(run.result().await.unwrap(), expected);
    let seen: Option<Value> = run.read("seen").await.unwrap();
    assert_eq!(seen, Some(json!({ "who": "ada" })));
    env.check().await.unwrap();
}

#[tokio::test]
async fn a_replay_runs_the_code_again_and_no_step() {
    let (steps, plain) = (Arc::new(AtomicU32::new(0)), Arc::new(AtomicU32::new(0)));
    let (stepped, called) = (steps.clone(), plain.clone());
    let kit = Kit::new(LIMITS)
        .step("bump", move || {
            let n = stepped.fetch_add(1, Ordering::SeqCst) + 1;
            async move { Ok::<_, anyhow::Error>(n) }
        })
        .function("twice", move |n: u32| {
            called.fetch_add(1, Ordering::SeqCst);
            Ok::<_, anyhow::Error>(n * 2)
        });
    let env = env().await;
    let source = "return function(c) local n = twice(c:bump()) c:receive('go') return n end";
    let run = started(&env, &kit, source, json!({})).await;
    run.send("go", 1).await.unwrap();
    env.settle().await.unwrap();
    assert_eq!(run.result().await.unwrap(), json!(2));
    assert_eq!(steps.load(Ordering::SeqCst), 1);
    assert_eq!(plain.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_script_reaches_nothing_but_what_it_is_given() {
    for gone in [
        "io",
        "debug",
        "coroutine",
        "collectgarbage",
        "gcinfo",
        "loadstring",
        "getfenv",
        "setfenv",
        "newproxy",
        "_G",
        "table.foreach",
    ] {
        assert_eq!(
            value(&format!("return {gone} == nil")).await,
            json!(true),
            "{gone}"
        );
    }
    // Every global left is one this list names, so an upgrade of Luau adds none in silence.
    let error = blocks(&kit(), "math.pi = 3").await;
    assert_eq!(
        error.message,
        "flow.luau:1: attempt to modify a readonly table"
    );
    let error = blocks(&kit(), "return require('os')").await;
    assert_eq!(error.message, "flow.luau:1: no module \"os\", only []");
    // Without the address, which differs from a replay to the next.
    let shown =
        "local t = {} return { tostring(t), `{t}`, string.format('%s', print), tostring(1) }";
    assert_eq!(
        value(shown).await,
        json!(["table", "table", "function", "1"])
    );
    let weak = "setmetatable({}, { ['__' .. 'mode'] = 'k' })";
    let error = blocks(&kit(), weak).await;
    assert!(
        error
            .message
            .starts_with("flow.luau:1: a table with weak references"),
        "{error}"
    );
}

#[tokio::test]
async fn a_walk_without_an_order_is_refused() {
    for walk in [
        "for k in { [{}] = 1 } do end",
        "for k in pairs({ [print] = 1 }) do end",
        "for k in next, { [{}] = 1 } do end",
        "local t = {} for k in if t then { [t] = 1 } else t do end",
    ] {
        let error = blocks(&kit(), walk).await;
        assert!(
            error.message.starts_with("flow.luau:1: "),
            "{walk}: {error}"
        );
        assert!(
            error.message.contains("no two replays order alike"),
            "{walk}: {error}"
        );
    }
    let walks = "local seen = {}
        for k, v in { a = 1 } do table.insert(seen, k .. v) end
        for i, v in ipairs({ 'x', 'y' }) do table.insert(seen, i .. v) end
        for k, v in pairs({ b = 2 }) do table.insert(seen, k .. v) end
        for word in string.gmatch('c d', '%a') do table.insert(seen, word) end
        for v in setmetatable({}, { __iter = function() return next, { e = 1 } end }) do
          table.insert(seen, v)
        end
        return seen";
    assert_eq!(
        value(walks).await,
        json!(["a1", "1x", "2y", "b2", "c", "d", "e"])
    );
}

#[tokio::test]
async fn values_cross_as_json_and_an_empty_list_stays_one() {
    let input = json!({
        "none": [], "nothing": {}, "gone": null, "holes": [1, null, 3], "n": 1.5, "whole": 3,
        "deep": { "list": [[], {}] },
    });
    let body = "input.made = {} input.object = object() input.gone_is = input.gone == nil
        input.hole = input.holes[2] == null input.count = #input.holes
        return c:echo(input)";
    let given = ended(&kit(), body, input).await.unwrap();
    let expected = json!({
        "none": [], "nothing": {}, "holes": [1, null, 3], "n": 1.5, "whole": 3,
        "deep": { "list": [[], {}] },
        "made": [], "object": {}, "gone_is": true, "hole": true, "count": 3,
    });
    assert_eq!(given, expected);
    for (value, why) in [
        ("{ f = print }", "a function, which is not JSON at f"),
        ("{ a = { 1, nil, 3 } }", "a list without its item 2 at a"),
        ("{ 1, b = 2 }", "a table with both named fields and items"),
        ("{ n = { 0/0 } }", "the number NaN at n[1]"),
        ("{ '\\xff' }", "a string that is not UTF-8 at [1]"),
        (
            "(function() local t = {} t.t = t return t end)()",
            "a table that holds itself, or is too deep",
        ),
    ] {
        let error = blocks(&kit(), &format!("c:echo({value})")).await;
        assert_eq!(
            error.message,
            format!("flow.luau:1: invalid argument: argument 1 is {why}")
        );
        assert_eq!(error.kind, "InvalidArgument");
        let error = blocks(&kit(), &format!("\nreturn {value}")).await;
        assert_eq!(
            error.message,
            format!("flow.luau:1: the workflow returns {why}")
        );
        assert_eq!(error.kind, "Json");
    }
}

#[tokio::test]
async fn an_error_keeps_what_it_is_and_names_the_line_of_the_script() {
    let kit = Kit::new(LIMITS)
        .step("broken", || async {
            Err::<(), _>(anyhow::anyhow!("no luck"))
        })
        .function("picky", |n: u32| match n {
            0 => Err(anyhow::anyhow!("not zero")),
            n => Ok(n),
        })
        .module(
            "lib",
            "return { boom = function() local t = nil return t.x end }",
        );
    // A failure of what the script asked fails the run, as it is.
    let failed = ended(&kit, "\nc:broken()", json!({})).await;
    let Err(Error::RunFailed { error, cause, .. }) = failed else {
        panic!("{failed:?}")
    };
    assert_eq!(error.kind, "StepFailed");
    assert!(error.message.starts_with("flow.luau:2: "), "{error}");
    assert_eq!(cause.unwrap().message, "no luck");
    let error = fails(&kit, "\n\nfail('Refused', 'the budget is spent')").await;
    assert_eq!(
        (error.kind.as_str(), error.message.as_str()),
        ("Refused", "flow.luau:3: the budget is spent")
    );
    let error = fails(&kit, "c:receive('x', { timeout = 0 })").await;
    assert_eq!(error.kind, "WaitTimeout");
    // An error of the script blocks it.
    for (body, message) in [
        (
            "\nlocal t = nil\nreturn t.x",
            "flow.luau:3: attempt to index nil with 'x'",
        ),
        ("\nerror('lost')", "flow.luau:2: lost"),
        ("\nassert(false, 'lost')", "flow.luau:2: lost"),
        ("\npicky(0)", "flow.luau:2: picky: not zero"),
        (
            "\npicky('a')",
            "flow.luau:2: picky: argument 1: invalid type: string \"a\", expected u32",
        ),
        (
            "\npicky(1, 2)",
            "flow.luau:2: picky: 2 arguments given, 1 at most taken",
        ),
        (
            "\nrequire('lib').boom()",
            "flow.luau:2: lib:1: attempt to index nil with 'x'",
        ),
        (
            "\nc.sleep(1)",
            "flow.luau:2: sleep is called with a colon, c:sleep(...)",
        ),
    ] {
        let error = blocks(&kit, body).await;
        assert_eq!(
            (error.kind.as_str(), error.message.as_str()),
            ("LuauError", message)
        );
    }
    for (body, message) in [
        (
            "\nc:sleep(-1)",
            "-1 is not a duration in seconds, zero or more",
        ),
        (
            "\nc:receive('x', { timout = 1 })",
            "no option \"timout\", only [\"timeout\"]",
        ),
        (
            "\nc:start('order', { 1 })",
            "the input is a list, where only a table of named fields goes",
        ),
    ] {
        let error = blocks(&kit, body).await;
        assert_eq!(
            error.message,
            format!("flow.luau:2: invalid argument: {message}")
        );
        assert_eq!(error.kind, "InvalidArgument");
    }
}

#[tokio::test]
async fn a_script_catches_a_failure_and_not_its_own_end() {
    let kit = kit().step("broken", || async {
        Err::<(), _>(anyhow::anyhow!("no luck"))
    });
    let body = "local ok, e = pcall(function() c:broken() end)
        local same, text = pcall(error, 'plain')
        local _, table = pcall(error, { code = 7 })
        local handled = { xpcall(function() c:broken() end, function(e) return e.kind end) }
        return { ok, e.kind, e.cause.message, text, table.code, handled[2], tostring(e) ~= nil }";
    let caught = ended(&kit, body, json!({})).await.unwrap();
    assert_eq!(
        caught,
        json!([
            false,
            "StepFailed",
            "no luck",
            "plain",
            7,
            "StepFailed",
            true
        ])
    );
    // Raised again, it is the same failure.
    for again in ["error(e)", "assert(false, e)"] {
        let body = format!("local ok, e = pcall(function() c:broken() end) {again}");
        assert_eq!(fails(&kit, &body).await.kind, "StepFailed");
    }
    // Cancelled, continued or out of its bounds, the script goes on nowhere.
    let cancelled = ended(
        &kit,
        "pcall(function() c:cancel('enough') end) return 1",
        json!({}),
    )
    .await;
    let Err(Error::RunFailed { status, error, .. }) = cancelled else {
        panic!("{cancelled:?}")
    };
    assert_eq!(
        (status, error.message.as_str()),
        (RunStatus::Cancelled, "enough")
    );
    let continues = "if input.n == 1 then return 'next' end
        pcall(function() c:continue_as_new({ n = 1 }) end) return 'same'";
    assert_eq!(
        ended(&kit, continues, json!({})).await.unwrap(),
        json!("next")
    );
}

#[tokio::test]
async fn a_script_past_its_bounds_blocks_its_run_alone() {
    let started = Instant::now();
    let error = blocks(
        &kit(),
        "\nwhile true do pcall(function() while true do end end) end",
    )
    .await;
    assert_eq!(
        error.message,
        "flow.luau:2: the code computed for more than 500ms between two verbs"
    );
    assert!(started.elapsed() < Duration::from_secs(10));
    let hoard = "\nlocal t = {}\nwhile true do pcall(function() table.insert(t, string.rep('x', 1e6) .. #t) end) end";
    let error = blocks(&kit(), hoard).await;
    assert_eq!(
        error.message,
        "flow.luau:3: the script needs more memory than its bound"
    );
    // Counted anew after each verb: together, these compute for longer than the bound.
    let spread = "local function burn() local n = 0 for i = 1, 1e5 do n += i % 7 end end
        for i = 1, 40 do burn() c:echo(i) end return 'done'";
    assert_eq!(
        ended(&kit(), spread, json!({})).await.unwrap(),
        json!("done")
    );
}

#[tokio::test]
async fn a_function_given_to_wait_until_may_not_wait() {
    for verb in [
        "c:sleep(1)",
        "c:receive('x')",
        "c:echo(1)",
        "child:result()",
        "c:publish('a', 1)",
    ] {
        let body = format!(
            "local child = c:start('order', {{}})\nc:wait_until(function()\n return {verb} end)"
        );
        let error = blocks(&kit(), &body).await;
        assert!(
            error
                .message
                .starts_with("flow.luau:3: the function given to wait_until calls "),
            "{error}"
        );
    }
    let hidden = "c:wait_until(function()\n pcall(function() c:sleep(1) end) return true end)";
    let error = blocks(&kit(), hidden).await;
    assert!(
        (error.message).starts_with("flow.luau:2: the function given to wait_until calls sleep"),
        "{error}"
    );
    for (does, told) in [
        ("fail('K', 'm')", "m"),
        (
            "while true do end",
            "the code computed for more than 500ms between two verbs",
        ),
    ] {
        let body = format!("c:wait_until(function()\n {does} return true end)");
        let error = blocks(&kit(), &body).await;
        assert_eq!(error.message, format!("flow.luau:2: {told}"));
    }
    let error = blocks(&kit(), "c:wait_until(function()\n return nil + 1 end)").await;
    assert_eq!(
        error.message,
        "flow.luau:2: attempt to perform arithmetic (add) on nil and number"
    );
}

/// The keys of a table are walked in an order of their own, whatever the table held before: Luau's
/// own depends on the addresses of the tables that were its keys, others in each instance.
#[tokio::test]
async fn a_walk_has_one_order_whatever_the_table_held() {
    let body = "local gone, t = {}, {}
        for i = 1, 40 do gone[i] = {} t[gone[i]] = i end
        for _, name in { 'dan', 'alice', 'carol', 'bob' } do t[name] = 1 end
        t[3] = 1 t[1.5] = 1 t[true] = 1
        for i = 1, 40 do t[gone[i]] = nil end
        local walked, stepped = {}, {}
        for k in t do table.insert(walked, tostring(k)) end
        for k in pairs(t) do table.insert(walked, tostring(k)) end
        for k in next, t do table.insert(walked, tostring(k)) end
        local k = next(t)
        while k ~= nil do table.insert(stepped, tostring(k)) k = next(t, k) end
        t.bob = nil
        for k in t do if k == 'alice' then t.carol = nil end table.insert(stepped, tostring(k)) end
        return { walked = table.concat(walked, ' '), stepped = table.concat(stepped, ' '),
          empty = next({}) == nil, falsy = select(2, next({ a = false })) == false }";
    let once = "1.5 3 alice bob carol dan true";
    assert_eq!(
        value(body).await,
        json!({
            "walked": ([once; 3].join(" ")), "stepped": format!("{once} 1.5 3 alice dan true"),
            "empty": true, "falsy": true,
        })
    );
    let stepped = "local t, seen = {}, 0 for i = 1, 5000 do t['k' .. i] = i end
        for k, v in setmetatable({}, { __iter = function() return next, t end }) do seen += v end
        local again = {}
        for k in next, { b = 1, a = 2 } do table.insert(again, k) end
        local few = { x = 1 } next(few, 'x') few.y = 2
        return { seen, table.concat(again), next(few, (next(few))) }";
    assert_eq!(value(stepped).await, json!([12_502_500, "ab", "y", 2]));
    let hidden = "local t = setmetatable({ [{}] = 1 }, { __metatable = { __iter = true } })
        for k in t do end";
    let error = blocks(&kit(), hidden).await;
    assert!(
        error.message.contains("no two replays order alike"),
        "{error}"
    );
}

#[tokio::test]
async fn what_has_no_end_is_stopped_by_a_bound() {
    // Luau keeps one text of two alike.
    let kit = kit().step("large", |i: u32| async move {
        Ok::<_, anyhow::Error>(format!("{i}{}", "x".repeat(10 << 20)))
    });
    let kit = kit.module(
        "hoard",
        "local t = {} while true do table.insert(t, {}) end",
    );
    for (body, told) in [
        ("while true do c:chain() end", "computed for more than"),
        ("while true do c:patched('x') end", "computed for more than"),
        (
            "while true do c:wait_until(function() return true end) end",
            "computed for more than",
        ),
        (
            "for state in c:iterate({}) do end",
            "computed for more than",
        ),
        (
            "while true do pcall(function() c:start('bad name', {}) end) end",
            "computed for more than",
        ),
        (
            "while true do pcall(function() c:sleep(1e14) end) end",
            "computed for more than",
        ),
        (
            "while true do c:wait_until(function() for i = 1, 1e5 do end return true end) end",
            "computed for more than",
        ),
        (
            "local a = c:start('order', {}) a:send('answer', 1) a:result() while true do a:result() end",
            "computed for more than",
        ),
        (
            "local s = string.rep('a', 4e6) return string.find(s, string.rep('a', 2e6) .. 'b', 1, true)",
            "computed for more than",
        ),
        (
            "local s = string.rep('a', 4e6) return #s:split(string.rep('a', 2e6) .. 'b')",
            "computed for more than",
        ),
        (
            "pcall(require, 'hoard') return 'caught'",
            "needs more memory than its bound",
        ),
        (
            "local held = {} for i = 1, 5 do pcall(function() held[i] = c:large(i) end) end return 1",
            "needs more memory than its bound",
        ),
    ] {
        let started = Instant::now();
        let error = blocks(&kit, body).await;
        assert!(error.message.contains(told), "{body}: {error}");
        assert!(
            error.message.starts_with("flow.luau:1: "),
            "{body}: {error}"
        );
        assert!(started.elapsed() < Duration::from_secs(20), "{body}");
    }
    // A table held twice at each of its levels is written twice at each: 2^40 items here.
    let shared = "local t = { 1 } for i = 1, 40 do t = { t, t } end";
    for given in [
        "c:echo(t)",
        "c:publish('t', t)",
        "c:start('order', { t = t })",
    ] {
        let error = blocks(&kit, &format!("{shared} {given}")).await;
        assert!(
            error.message.contains("than the memory of the script"),
            "{given}: {error}"
        );
    }
    let keys = "local inner = { [string.rep('x', 1e6)] = 1 } local l = {}
        for i = 1, 3000 do l[i] = inner end c:echo(l)";
    let error = blocks(&kit, keys).await;
    assert!(error.message.contains("than the memory"), "{error}");
    let error = blocks(&kit, &format!("{shared} return t")).await;
    assert!(error.message.contains("than the memory"), "{error}");
}

/// Only the script's own time counts, and only until the run records something.
#[tokio::test]
async fn an_honest_script_is_not_stopped() {
    // The step keeps the thread of the script busy, as other runs of its worker would.
    let kit = kit().step("busy", |ms: u64| async move {
        let from = Instant::now();
        while from.elapsed() < Duration::from_millis(ms) {
            std::hint::spin_loop();
        }
        Ok::<_, anyhow::Error>(ms)
    });
    let burn = "local function burn() local n = 0 for i = 1, 1e6 do n += i % 7 end end";
    for body in [
        "for i = 1, 4 do c:busy(300) end return 1".to_owned(),
        format!(
            "{burn} for i = 1, 12 do burn() c:wait_until(function() return false end, {{ timeout = 0.001 }}) end return 1"
        ),
        format!(
            "{burn} for i = 1, 12 do burn() c:start('swift', {{ n = i }}):result() end return 1"
        ),
    ] {
        let env = env().await;
        let source = format!("return function(c, input) {body}\nend");
        let flow = kit.script("flow.luau", &source).unwrap().workflow("flow");
        let swift = s::Workflow::new("swift", |_, input: Value| async move { Ok(input) });
        let worker = env.worker(vec![flow.clone(), swift]);
        worker.preset(s::Preset::Script).start().unwrap();
        let run = env.start(&flow, json!({})).await.unwrap();
        env.advance(s::minutes(1)).await.unwrap();
        let ended = run
            .result()
            .raise_on_block()
            .timeout(Duration::from_secs(5));
        assert_eq!(ended.await.unwrap(), json!(1), "{body}");
        env.close().await;
    }
}

/// An embedder that runs a script in a workflow of its own gets the error of a function given to
/// `wait_until` as it gets any other.
#[tokio::test]
async fn an_embedder_gets_the_error_of_a_wait() {
    let source = "return function(c)\n c:wait_until(function()\n return nil + 1 end) end";
    let script = kit().script("inside.luau", source).unwrap();
    let outer = s::Workflow::new("outer", move |c: s::Context, input: Value| {
        let script = script.clone();
        async move {
            match script.run(c, input).await {
                Err(Error::Code(f)) => Ok(json!(f.message)),
                other => Ok(json!(format!("{other:?}"))),
            }
        }
    });
    let env = env().await;
    let worker = env.worker(outer.clone()).preset(s::Preset::Script);
    worker.start().unwrap();
    let run = env.start(&outer, json!({})).await.unwrap();
    env.settle().await.unwrap();
    assert_eq!(
        run.result().await.unwrap(),
        json!("inside.luau:3: attempt to perform arithmetic (add) on nil and number")
    );
}

#[tokio::test]
async fn what_a_script_gives_a_verb_is_checked() {
    for (call, told) in [
        ("os.time()", "use c:now()"),
        ("math.random(3)", "use c:random()"),
        ("c:start('Order Name', {})", "Order Name"),
        ("c:start('a/b', {})", "a/b"),
        ("c:continue_as_new_to('../moved', {})", "../moved"),
        (
            "c:start('order', {}, { abandon = 'false' })",
            "the option abandon is a string, not a boolean",
        ),
        (
            "c:receive('x', { timeout = '5' })",
            "the option timeout is a string, not a number",
        ),
        (
            "local h = c:start('order', {}) h.chain()",
            "chain is called with a colon",
        ),
        ("minutes()", "attempt to perform arithmetic"),
        (
            "table.sort({ 3, 2, 1 }, function(a, b) c:sleep(1) return a < b end)",
            "a verb waits inside a function that Luau calls itself",
        ),
        (
            "local t = {} for i = 1, 130 do t = { t } end c:echo(t)",
            "too deep",
        ),
    ] {
        let error = blocks(&kit(), &format!("\n{call}")).await;
        assert!(
            error.message.starts_with("flow.luau:2: "),
            "{call}: {error}"
        );
        assert!(error.message.contains(told), "{call}: {error}");
        assert!(!error.message.contains("substantial:"), "{call}: {error}");
    }
    let own = "error('the vegetable: 0xBEEF00001 is bad')";
    let error = blocks(&kit(), own).await;
    assert_eq!(
        error.message,
        "flow.luau:1: the vegetable: 0xBEEF00001 is bad"
    );
    let error = blocks(&kit(), "error({})").await;
    assert!(!error.message.contains("0x"), "{error}");
    assert_eq!(value("print('\\xff') return 1").await, json!(1));
}

/// A loop compressed at every turn reads as one that never was, its state gone through JSON.
#[tokio::test]
async fn a_loop_keeps_its_state_through_compressions() {
    let source = "return function(c, input)
        for state in c:iterate({ round = 0, got = {} }) do
          state.round += 1
          table.insert(state.got, c:receive('next'))
          if state.round == input.rounds then return state end
        end
    end";
    let mut ends = Vec::new();
    for after in ["0", "1000,1MiB"] {
        let env = env().await;
        let flow = kit().script("flow.luau", source).unwrap().workflow("flow");
        let worker = env.worker(&flow).preset(s::Preset::Script);
        worker.set("continue_as_new_after", after).start().unwrap();
        let run = env
            .start(&flow, json!({ "rounds": 3 }))
            .id("r")
            .await
            .unwrap();
        for i in 1..=3 {
            run.send("next", i).await.unwrap();
            env.settle().await.unwrap();
        }
        ends.push(run.result().await.unwrap());
        let events = run.history().await.unwrap().len();
        assert_eq!(events < 3, after == "0", "{events} events");
    }
    assert_eq!(ends[0], json!({ "round": 3, "got": [1, 2, 3] }));
    assert_eq!(ends[0], ends[1]);
    let error = blocks(&kit(), "for n in c:iterate(1) do end").await;
    assert_eq!(
        error.message,
        "flow.luau:1: invalid argument: the state of iterate is 1, where only a table of named fields goes"
    );
}

/// The state keeps the chains of the children, whose handles the next runs ask for.
#[tokio::test]
async fn a_loop_compressed_at_every_turn_keeps_its_children() {
    let source = "return function(c)
        for state in c:iterate({ turn = 0 }) do
          state.turn += 1
          if state.turn == 1 then
            state.kept = c:start('order', {}, { id = 'kept' }):chain()
            state.dropped = c:start('order', {}, { id = 'dropped' }):chain()
          elseif state.turn == 3 then
            local kept, dropped = c:child(state.kept), c:child(state.dropped)
            dropped:cancel('enough')
            c:wait_until(function() return kept:done() and dropped:done() end)
            local ok, e = pcall(function() return dropped:result() end)
            local _, stranger = pcall(function() c:child('stranger') end)
            return { kept = kept:result(), ok = ok, status = e.status, stranger = stranger.kind }
          end
        end
    end";
    let env = env().await;
    let flow = kit().script("flow.luau", source).unwrap().workflow("flow");
    env.worker(vec![flow.clone(), order()])
        .preset(s::Preset::Script)
        .set("continue_as_new_after", "0")
        .start()
        .unwrap();
    let run = env.start(&flow, json!({})).id("r").await.unwrap();
    env.settle().await.unwrap();
    let kept = env.run(order(), "kept");
    kept.send("answer", "found").await.unwrap();
    let expected = json!({
        "kept": "found", "ok": false, "status": "cancelled", "stranger": "RunNotFound",
    });
    assert_eq!(run.result().await.unwrap(), expected);
}

#[tokio::test]
async fn a_changed_script_blocks_its_run_at_the_line_that_differs() {
    let env = env().await;
    let flow = |source: &str| kit().script("flow.luau", source).unwrap().workflow("flow");
    let first = flow("return function(c)\n c:sleep(1)\n c:receive('go') end");
    let worker = env
        .worker(&first)
        .preset(s::Preset::Script)
        .start()
        .unwrap();
    let run = env.start(&first, json!({})).id("r").await.unwrap();
    env.advance(s::minutes(1)).await.unwrap();
    worker.shutdown().await.unwrap();
    let changed = flow("return function(c)\n c:echo(1)\n c:receive('go') end");
    env.worker(&changed)
        .preset(s::Preset::Script)
        .start()
        .unwrap();
    run.send("go", 1).await.unwrap();
    env.settle().await.unwrap();
    let ended = run.result().raise_on_block().await;
    let Err(Error::RunBlocked { error, .. }) = ended else {
        panic!("{ended:?}")
    };
    assert_eq!(error.kind, "NonDeterminism");
    assert!(error.message.starts_with("flow.luau:2: "), "{error}");
}

/// The script its input holds, run within a workflow of the embedder's own.
#[tokio::test]
async fn a_workflow_of_the_embedder_runs_a_script_its_input_holds() {
    let kit = kit().module("lib", "return { add = function(a, b) return a + b end }");
    let within = s::Workflow::new("scripts", move |c: s::Context, input: Value| {
        let kit = kit.clone();
        async move {
            let script = kit.script("given.luau", input["source"].as_str().unwrap());
            let script = script.map_err(|e| Error::fail("Script", e.to_string()))?;
            let given = script.run(c.clone(), json!({ "n": 2 })).await?;
            c.step("after", move || {
                let given = given.clone();
                async move { Ok::<_, anyhow::Error>(json!({ "given": given })) }
            })
            .await
        }
    });
    let env = env().await;
    env.worker(&within)
        .preset(s::Preset::Script)
        .start()
        .unwrap();
    let source = "local lib = require('lib') return function(c, input) c:sleep(1) return lib.add(c:echo(1), input.n) end";
    let run = env
        .start(&within, json!({ "source": source }))
        .await
        .unwrap();
    env.advance(s::minutes(1)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), json!({ "given": 3 }));
    let run = env
        .start(&within, json!({ "source": "return function(" }))
        .await
        .unwrap();
    env.settle().await.unwrap();
    let Err(Error::RunFailed { error, .. }) = run.result().await else {
        panic!("a source that does not compile")
    };
    assert_eq!(error.kind, "Script");
    assert!(error.message.contains("given.luau:1: "), "{error}");
}

#[test]
fn what_cannot_run_is_refused_before_any_run() {
    let refused = |kit: Kit, source: &str| match kit.script("flow.luau", source) {
        Err(Error::ConfigError(message)) => message,
        Err(e) => panic!("{e:?}"),
        Ok(_) => panic!("{source:?} is not refused"),
    };
    let fine = "return function() end";
    let compared = "return function(c, input) return input.kind == '__mode' and '__walk' end";
    kit().script("flow.luau", compared).unwrap();
    let named = kit().module("@kit/tools", "return 1");
    let requires = "return function() return require('@kit/tools') end";
    named.script("flow.luau", requires).unwrap();
    let nothing = || async { Ok::<_, anyhow::Error>(()) };
    let plain = || Ok::<_, anyhow::Error>(());
    for (kit, source, message) in [
        (
            kit(),
            "\nlocal x = = 1",
            "flow.luau:2: Expected identifier when parsing expression, got '='",
        ),
        (kit(), "\nerror('early')", "flow.luau:2: early"),
        (
            kit(),
            "\nlocal meta = {} meta.__mode = 'v'",
            "flow.luau:2: a table with weak references loses its entries when memory is collected, at another moment at each replay",
        ),
        (
            kit(),
            "\nlocal function __walk(t) return t end",
            "flow.luau:2: __walk is the runner's own",
        ),
        (
            kit(),
            "return 1",
            "flow.luau:1: the script returns a number, not its workflow, a function(c, input)",
        ),
        (
            kit().step("sleep", nothing),
            fine,
            "a script cannot call a step as c:sleep()",
        ),
        (
            kit().step("git-head", nothing),
            fine,
            "a script cannot call a step as c:git-head()",
        ),
        (
            kit().step("echo", nothing),
            fine,
            "the step \"echo\" is given twice",
        ),
        (
            kit().function("pairs", plain),
            fine,
            "a script cannot call a function as pairs()",
        ),
        (
            kit().module("flow.luau", ""),
            fine,
            "the script \"flow.luau\" has the name of a module",
        ),
        (
            kit().signature("ecko", "()"),
            fine,
            "a signature for \"ecko\", which is no step or function",
        ),
        (
            kit().module("lib", "return ("),
            fine,
            "lib:1: Expected identifier when parsing expression, got <eof>",
        ),
        (
            Kit::new(Limits {
                memory: 0,
                ..LIMITS
            }),
            fine,
            "a script's bounds are positive: Limits { memory: 0, code_time: 500ms }",
        ),
    ] {
        assert_eq!(refused(kit, source), message);
    }
}

#[tokio::test]
async fn a_step_of_the_kit_keeps_its_options() {
    let tries = Arc::new(AtomicU32::new(0));
    let tried = tries.clone();
    let retry = s::Retry {
        max_attempts: 3,
        initial: s::seconds(1),
        max: s::seconds(1),
        multiplier: 1.0,
        deadline: None,
    };
    let options = StepOptions {
        retry: Some(retry),
        ..StepOptions::default()
    };
    let kit = Kit::new(LIMITS).step_with("flaky", options, move |a: String, b: Option<u32>| {
        let n = tried.fetch_add(1, Ordering::SeqCst);
        async move {
            match n {
                2 => Ok(format!("{a} {b:?} {}", s::step_key())),
                _ => Err(anyhow::anyhow!("not yet")),
            }
        }
    });
    let env = env().await;
    let run = started(
        &env,
        &kit,
        "return function(c) return c:flaky('a') end",
        json!({}),
    )
    .await;
    env.advance(s::minutes(1)).await.unwrap();
    assert_eq!(run.result().await.unwrap(), json!("a None r/flaky/0"));
    assert_eq!(tries.load(Ordering::SeqCst), 3);
}

#[test]
fn the_definitions_hold_the_verbs_and_those_of_the_kit() {
    let definitions = kit()
        .function("short", |text: String| Ok::<_, anyhow::Error>(text))
        .signature("echo", "(value: Json) -> Json")
        .signature("short", "(text: string) -> string")
        .types("type Json = any")
        .definitions();
    for line in [
        "type Json = any",
        "  echo: (self: Context, value: Json) -> Json,",
        "declare short: (text: string) -> string",
        "  sleep: (self: Context, seconds: number) -> (),",
    ] {
        assert!(
            definitions.lines().any(|l| l == line),
            "{line}\n{definitions}"
        );
    }
}

/// On a real store and a real clock, a run goes on in a worker that made its script anew.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_run_goes_on_with_another_worker() {
    let (url, _dir) = {
        let dir = tempfile::tempdir().unwrap();
        (format!("file://{}", dir.path().display()), dir)
    };
    let sub = s::Substantial::create(url.as_str()).await.unwrap();
    let source =
        "return function(c) local a = c:echo('a') c:receive('go') return a .. c:echo('b') end";
    let flow = || kit().script("flow.luau", source).unwrap().workflow("flow");
    let worker = script(&sub, flow()).start().unwrap();
    let run = sub.start(&flow(), json!({})).id("r").await.unwrap();
    common::eventually("the wait", async || {
        run.status().await.unwrap() == RunStatus::Suspended
    })
    .await;
    worker.shutdown().await.unwrap();
    run.send("go", 1).await.unwrap();
    let worker = script(&sub, flow()).start().unwrap();
    assert_eq!(
        run.result().timeout(common::LONG).await.unwrap(),
        json!("ab")
    );
    worker.shutdown().await.unwrap();
}
