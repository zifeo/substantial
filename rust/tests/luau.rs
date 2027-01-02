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
    kit_within(LIMITS)
}

/// For the scripts that fill their memory: a slow machine takes more than the time of `LIMITS` to.
const PATIENT: Limits = Limits {
    code_time: Duration::from_secs(10),
    ..LIMITS
};

fn kit_within(limits: Limits) -> Kit {
    Kit::new(limits).step("echo", |value: Value| async move {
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

// § one nq6x404d6@b0aq8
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
            error.message.contains("no order of their own"),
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
            format!("flow.luau:1: the script returns {why}")
        );
        assert_eq!(error.kind, "Json");
    }
}

// § one vx0hcm53y.b@gjd90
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
    let error = blocks(&kit_within(PATIENT), hoard).await;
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

// § one zzag4p3v4@mz5ea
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
    assert!(error.message.contains("no order of their own"), "{error}");
}

#[tokio::test]
async fn what_has_no_end_is_stopped_by_a_bound() {
    let kit = kit();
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
    // Luau keeps one text of two alike.
    let kit = kit_within(PATIENT).step("large", |i: u32| async move {
        Ok::<_, anyhow::Error>(format!("{i}{}", "x".repeat(10 << 20)))
    });
    let kit = kit.module(
        "hoard",
        "local t = {} while true do table.insert(t, {}) end",
    );
    for body in [
        "pcall(require, 'hoard') return 'caught'",
        "local held = {} for i = 1, 5 do pcall(function() held[i] = c:large(i) end) end return 1",
    ] {
        let error = blocks(&kit, body).await;
        assert!(
            (error.message).starts_with("flow.luau:1: the script needs more memory than its bound"),
            "{body}: {error}"
        );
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
            error.message.contains("more memory than its bound"),
            "{given}: {error}"
        );
    }
    let keys = "local inner = { [string.rep('x', 1e6)] = 1 } local l = {}
        for i = 1, 3000 do l[i] = inner end c:echo(l)";
    let error = blocks(&kit, keys).await;
    assert!(
        error.message.contains("more memory than its bound"),
        "{error}"
    );
    let error = blocks(&kit, &format!("{shared} return t")).await;
    assert!(
        error.message.contains("more memory than its bound"),
        "{error}"
    );
}

/// Its messages go to the next `receive`, and the error of a function that a stopped branch waited
/// with blocks the run, whichever branch is first.
#[tokio::test]
async fn a_branch_that_stopped_loses_nothing() {
    let env = env().await;
    let source = "return function(c)
        local jobs = {}
        while #jobs < 2 do
          local job = c:race({
            function() return c:receive('job') end,
            function() c:sleep(1) return false end,
          })
          if job then table.insert(jobs, job) end
        end
        return jobs
      end";
    let run = started(&env, &kit(), source, json!({})).await;
    for job in ["first", "second"] {
        env.advance(Duration::from_millis(2_500)).await.unwrap();
        run.send("job", job).await.unwrap();
        env.settle().await.unwrap();
    }
    // § one p6tzbmjaq.b@qtzj2
    assert_eq!(run.result().await.unwrap(), json!(["first", "second"]));
    env.close().await;

    let ended = value(
        "return c:race({
           function() c:wait_until(function() error('never asked') end) end,
           function() return 1 end,
         })",
    );
    assert_eq!(ended.await, json!(1));
    // Asked once as it starts, then when the message comes, which ends the other branch too.
    let fails = "function()
        local asked = 0
        c:wait_until(function() asked = asked + 1 if asked > 1 then error('odd') end end)
      end";
    let ends = "function() return c:receive('note') end";
    for branches in [[fails, ends], [ends, fails]] {
        let race = format!("c:race({{ {} }})", branches.join(", "));
        let body = format!("c:send(c:chain(), 'note', 1) return {race}");
        let error = blocks(&kit(), &body).await;
        assert_eq!(error.kind, "LuauError", "{body}");
        assert!(error.message.contains("odd"), "{error}");
    }
}

/// A branch that lost, or that another's failure stopped, waits for nothing anymore: its receive would
/// refuse the next one, as two that wait at once for one name.
#[tokio::test]
async fn a_branch_that_stopped_waits_for_nothing() {
    // § one xvqmavert.e@52x6w
    let forever = "function() return c:receive('x') end";
    let nested = format!("function() return c:all({{ {forever}, function() c:sleep(9) end }}) end");
    let saga = format!("function() return c:saga({forever}) end");
    let raced = format!("function() return c:race({{ {saga}, {nested} }}) end");
    for branch in [forever, &*nested, &*saga, &*raced] {
        for beside in [
            format!("c:race({{ {branch}, function() return 1 end }})"),
            format!("pcall(c.all, c, {{ {branch}, function() fail('No', '') end }})"),
        ] {
            let body = format!(
                "{beside}
                local ok, e = pcall(function() c:receive('x', {{ timeout = 5 }}) end)
                return e.kind"
            );
            let env = env().await;
            let source = format!("return function(c) {body}\nend");
            let run = started(&env, &kit(), &source, json!({})).await;
            env.advance(Duration::from_secs(5)).await.unwrap();
            let ended = run.result().raise_on_block().await.unwrap();
            assert_eq!(ended, json!("WaitTimeout"), "{beside}");
            env.close().await;
        }
    }
}

/// How a run ended comes from the code that ended it, which a trial replaces.
#[tokio::test]
async fn code_that_ends_another_way_is_told_the_same() {
    let env = env().await;
    let source = |end: &str| format!("return function(c) c:publish('k', 1) {end}\nend");
    let run = started(&env, &kit(), &source("return 1"), json!({})).await;
    assert_eq!(run.result().await.unwrap(), json!(1));
    // § ct30ppb06@0pxq1
    for end in ["return 2", "fail('Late', 'no')", "c:cancel('no')"] {
        let script = kit().script("flow.luau", &source(end)).unwrap();
        let tried = run.try_with(script.workflow("flow")).await.unwrap();
        assert_eq!(tried, s::Trial::Same, "{end}");
    }
    let script = kit()
        .script("flow.luau", "return function(c) return 1 end")
        .unwrap();
    let tried = run.try_with(script.workflow("flow")).await.unwrap();
    assert!(
        matches!(tried, s::Trial::Differs(_)),
        "a call left out: {tried:?}"
    );
    // § end ct30ppb06
    env.close().await;
}

/// `c:race` ends with the first of its branches, in every replay the same, and stops the others.
#[tokio::test]
async fn a_script_races_its_branches() {
    // § one xvqmavert.e@8efra
    let body = "
        c:send(c:chain(), 'word', 'told')
        local word = c:race({
          function() return c:receive('word') end,
          function() c:sleep(minutes(1)) return 'late' end,
        })
        local slow = c:race({
          function() return c:receive('never') end,
          function() c:sleep(1) return 'late' end,
        })
        c:sleep(1)
        local ok, e = pcall(function()
          c:race({ function() fail('Lost', 'first') end, function() c:sleep(minutes(1)) end })
        end)
        return { word = word, slow = slow, kind = e.kind, none = c:race({ function() end }) == nil }";
    let env = env().await;
    let source = format!("return function(c) {body}\nend");
    let run = started(&env, &kit(), &source, json!({})).await;
    env.advance(Duration::from_secs(1)).await.unwrap();
    env.advance(Duration::from_secs(1)).await.unwrap();
    let raced = run.result().raise_on_block().await.unwrap();
    assert_eq!(
        raced,
        json!({ "word": "told", "slow": "late", "kind": "Lost", "none": true })
    );
    env.close().await;
    for (body, told) in [
        ("c:race({})", "c:race takes a function at least"),
        (
            "c:race({ 1 })",
            "c:race takes functions, and item 1 is none",
        ),
    ] {
        let error = blocks(&kit(), body).await;
        assert!(error.message.contains(told), "{error}");
    }
}

/// The branches of `c:all` go on together, and end as the calls of the host's `try_join!` do.
// § one xvqmavert.c@32r4w
#[tokio::test]
async fn branches_run_side_by_side() {
    let running = Arc::new(AtomicU32::new(0));
    let most = Arc::new(AtomicU32::new(0));
    let (now, seen) = (running.clone(), most.clone());
    let kit = kit().step("busy", move |n: u32| {
        let (now, seen) = (now.clone(), seen.clone());
        async move {
            seen.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(50)).await;
            now.fetch_sub(1, Ordering::SeqCst);
            match n {
                0 => Err(anyhow::Error::from(s::Permanent::new(anyhow::anyhow!(
                    "no"
                )))),
                n => Ok(n),
            }
        }
    });
    let body = "local before, slow = 7, false
        local got = c:all({
          function() return c:busy(1) end,
          function() local n = c:busy(2) + before slow = true return n end,
          function() c:wait_until(function() return slow end) end,
          function() return c:all({ function() return c:busy(3) end }) end,
        })
        return { got = got, none = c:all({}) }";
    assert_eq!(
        ended(&kit, body, json!({})).await.unwrap(),
        json!({ "got": [1, 9, null, [3]], "none": [] })
    );
    assert_eq!(most.load(Ordering::SeqCst), 3);
    let error = fails(
        &kit,
        "c:all({\n function() return c:busy(1) end,\n function() return c:busy(0) end })",
    )
    .await;
    assert_eq!(
        error.message,
        "flow.luau:3: step busy failed after 1 attempt: no"
    );
    let caught = "local ok, e = pcall(function()
          return c:all({ function() return c:busy(0) end })
        end)
        return { ok = ok, kind = e.kind, cause = e.cause.message }";
    assert_eq!(
        ended(&kit, caught, json!({})).await.unwrap(),
        json!({ "ok": false, "kind": "StepFailed", "cause": "no" })
    );
    for (body, told) in [
        (
            "c:all({\n function() return nil + 1 end })",
            "flow.luau:2: attempt to perform",
        ),
        (
            "\nc:all({ c:busy(1) })",
            "flow.luau:2: invalid argument: c:all takes functions, and item 1 is none",
        ),
        (
            "c:all({\n function() c:wait_until(function() error('odd') end) end,
              function() c:wait_until(function() return false end) end })",
            "flow.luau:2: odd",
        ),
        (
            "c:all({\n function() while true do end end })",
            "the code computed for more than",
        ),
    ] {
        let error = blocks(&kit, body).await;
        assert!(error.message.contains(told), "{body}: {error}");
    }
}

/// A kit whose step `book` is undone by `unbook`, and what the undos did.
fn booking() -> (Kit, Arc<std::sync::Mutex<Vec<String>>>) {
    let undone = Arc::new(std::sync::Mutex::new(Vec::new()));
    let told = undone.clone();
    let kit = kit()
        .step("book", |what: String, nights: u32| async move {
            Ok::<_, anyhow::Error>(format!("{what} for {nights}"))
        })
        // It takes the value and the first argument, not the second.
        .undo("book", move |booked: String, what: String| {
            told.lock().unwrap().push(format!("{what}: {booked}"));
            async move {
                match what.as_str() {
                    "castle" => Err(anyhow::anyhow!("no way back")),
                    _ => Ok(()),
                }
            }
        });
    (kit, undone)
}

#[tokio::test]
async fn a_saga_undoes_its_steps_once_a_failure_leaves_it() {
    // § one ctp0q370t.a@yvdq0, xvqmavert.d@j8xbg
    let (kit, undone) = booking();
    let took = || std::mem::take(&mut *undone.lock().unwrap());
    let caught = "local out = c:saga(function() return c:book('barn', 1) end)
        local ok, e = pcall(function()
          c:saga(function()
            c:book('inn', 2)
            c:all({ function() c:book('tent', 3) end })
            fail('Full', 'no room')
          end)
        end)
        return { out = out, ok = ok, kind = e.kind }";
    assert_eq!(
        ended(&kit, caught, json!({})).await.unwrap(),
        json!({ "out": "barn for 1", "ok": false, "kind": "Full" })
    );
    assert_eq!(took(), ["tent: tent for 3", "inn: inn for 2"]);

    let stuck = "local ok, e = pcall(function()
          c:saga(function() c:book('castle', 1) fail('Full', '') end)
        end)
        return { e.kind, e.step, e.error.message }";
    assert_eq!(
        ended(&kit, stuck, json!({})).await.unwrap(),
        json!([
            "UndoFailed",
            "book.undo",
            "step book.undo failed after 1 attempt: no way back"
        ])
    );
    took();

    let error = fails(&kit, "c:book('inn', 2)\nc:rollback('enough')").await;
    assert_eq!(error.kind, "RolledBack");
    assert_eq!(error.message, "flow.luau:2: enough");
    assert_eq!(took(), ["inn: inn for 2"]);

    let left = "c:saga(function() c:book('inn', 2) c:cancel('no more') end)";
    let error = ended(&kit, left, json!({})).await.unwrap_err();
    assert!(error.to_string().contains("no more"), "{error}");
    assert_eq!(took(), ["inn: inn for 2"]);

    // A bug undoes nothing, even caught: the run waits for the script to be corrected.
    let bug = "pcall(function() c:saga(function()\n c:book('inn', 2)\n local x = nil + 1 end) end)";
    let error = blocks(&kit, bug).await;
    assert_eq!(error.kind, "LuauError");
    assert!(error.message.starts_with("flow.luau:3: "), "{error}");
    assert!(took().is_empty());
    for refused in [
        "c:sleep(-1)",
        "c:receive('go', { timeot = 3 })",
        "c:publish('x', print)",
    ] {
        let body =
            format!("pcall(function() c:saga(function()\n c:book('inn', 2)\n {refused} end) end)");
        let error = blocks(&kit, &body).await;
        assert_eq!(error.kind, "InvalidArgument", "{refused}");
        assert!(
            error.message.starts_with("flow.luau:3: "),
            "{refused}: {error}"
        );
        assert!(took().is_empty(), "{refused}");
    }

    // A continuation is no failure.
    let next = "if input.on then return 'on' end
        c:saga(function() c:book('inn', 2) c:continue_as_new({ on = true }) end)";
    assert_eq!(ended(&kit, next, json!({})).await.unwrap(), json!("on"));
    assert!(took().is_empty());
}

#[tokio::test]
async fn a_run_blocked_in_a_saga_goes_on_once_its_script_is_corrected() {
    // § one xvqmavert.d@j8xbg
    let (kit, undone) = booking();
    let env = env().await;
    let source = |last: &str| {
        format!("return function(c) return c:saga(function() c:book('inn', 2) {last} end) end")
    };
    let run = started(&env, &kit, &source("c:sleep(-1)"), json!({})).await;
    // Blocked, it is tried again, and still undoes nothing.
    env.advance(s::minutes(2)).await.unwrap();
    let fixed = kit.script("flow.luau", &source("return 'booked'")).unwrap();
    let fixed = fixed.workflow("flow");
    assert_eq!(run.try_with(&fixed).await.unwrap(), s::Trial::Same);
    assert!(undone.lock().unwrap().is_empty());
    env.close().await;
}

/// The steps of a branch stay in its saga whatever became of the threads that ended before it,
/// whose addresses new ones take.
#[tokio::test]
async fn a_branch_stays_in_its_saga_as_others_end() {
    let busy = |ms: u64| async move {
        tokio::time::sleep(Duration::from_millis(ms)).await;
        Ok::<_, anyhow::Error>(ms)
    };
    let (kit, undone) = booking();
    let kit = kit.step("busy", busy);
    // Two hundred branches end, and as many sagas open once their threads were collected.
    let body = "local function ended() end
        local function crowd(f, last)
          local all = table.create(200, f)
          table.insert(all, last)
          return all
        end
        c:all({
          function() c:all(crowd(ended, function() c:busy(5) c:busy(65) end)) end,
          function()
            c:busy(1)
            for i = 1, 40 do local t = {} for j = 1, 2000 do t[j] = { j } end end
            c:all(crowd(function()
              pcall(function()
                c:saga(function() c:busy(120) c:book('inn', 2) fail('Full', 'no') end)
              end)
            end, ended))
          end,
        })
        return 'done'";
    assert_eq!(ended(&kit, body, json!({})).await.unwrap(), json!("done"));
    assert_eq!(undone.lock().unwrap().len(), 200);
}

/// A handler that fails on a message that came before it was bound, whatever the code makes of it.
#[tokio::test]
async fn a_handler_that_fails_as_it_is_bound_blocks_its_run() {
    let scripted = |body: &str| {
        let source = format!("return function(c)\nc:receive('go') {body}\nend");
        let script = kit().script("flow.luau", &source).unwrap();
        (
            script.workflow("w"),
            "LuauError",
            "flow.luau:2: attempt to index",
        )
    };
    let decoded = "message \"n\" one: ";
    let cases = [
        scripted("c:handle('n', function(v) local x = v.y.z end) c:sleep(1)"),
        scripted("pcall(function() c:handle('n', function(v) local x = v.y.z end) end)"),
        (
            s::Workflow::new("w", |c: s::Context, _: Value| async move {
                c.receive::<Value>("go").await?;
                c.handle("n", |_: String| ())?;
                Ok(json!("bound"))
            }),
            "MessageDecode",
            decoded,
        ),
        (
            s::Workflow::new("w", |c: s::Context, _: Value| async move {
                c.receive::<Value>("go").await?;
                Ok(json!(c.handle("n", |_: String| ()).is_ok()))
            }),
            "MessageDecode",
            decoded,
        ),
    ];
    // § one aeby9bgqd.d@fr11g, zzag4p3v4.a@chsr7
    for (flow, kind, told) in cases {
        let env = env().await;
        let worker = env.worker(vec![flow.clone()]);
        worker.preset(s::Preset::Script).start().unwrap();
        let run = env.start(&flow, json!({})).id("r").await.unwrap();
        for (name, id) in [("n", "one"), ("go", "two")] {
            run.send(name, 1).id(id).await.unwrap();
            env.settle().await.unwrap();
        }
        match run.result().raise_on_block().await {
            Err(Error::RunBlocked { error, .. }) => {
                assert_eq!(error.kind, kind);
                assert!(error.message.starts_with(told), "{error}");
            }
            other => panic!("{other:?}"),
        }
        env.close().await;
    }
}

#[tokio::test]
async fn a_step_may_have_any_name_a_verb_does_not() {
    let kit = kit().step("next_fire", || async { Ok::<_, anyhow::Error>(1) });
    let body = "return c:next_fire()";
    assert_eq!(ended(&kit, body, json!({})).await.unwrap(), json!(1));
}

#[tokio::test]
async fn handlers_take_messages_in_order_and_may_not_wait() {
    let env = env().await;
    let source = "return function(c)
        local seen, more = {}, 0
        c:receive('go')
        c:handle_all({
          b = function(v) table.insert(seen, 'b' .. v) end,
          a = function(v) table.insert(seen, 'a' .. v) c:publish('last', v) end,
        })
        c:handle('a', function() more += 1 end)
        c:wait_until(function() return #seen == 4 end)
        return { seen = seen, more = more }
      end";
    let run = started(&env, &kit(), source, json!({})).await;
    for (name, value) in [("a", 1), ("b", 2), ("go", 0), ("b", 3), ("a", 4)] {
        run.send(name, value).await.unwrap();
        env.settle().await.unwrap();
    }
    // § one aeby9bgqd@ddnbr, zzag4p3v4.a@f0mnc
    assert_eq!(
        run.result().await.unwrap(),
        json!({ "seen": ["a1", "b2", "b3", "a4"], "more": 2 })
    );
    assert_eq!(run.read::<Value>("last").await.unwrap(), Some(json!(4)));
    env.close().await;
    for (handler, told) in [
        (
            "function()\n c:sleep(1) end",
            "flow.luau:2: a handler calls c:sleep(), which waits",
        ),
        (
            "function()\n pcall(function() c:now() end) end",
            "flow.luau:2: a handler calls c:now()",
        ),
        (
            "function(v)\n v.x = 1 end",
            "flow.luau:2: attempt to index number with 'x'",
        ),
        (
            "function()\n while true do end end",
            "flow.luau:2: the code computed for more than",
        ),
    ] {
        let body = format!("c:send(c:chain(), 'n', 1) c:handle('n', {handler}) c:sleep(1)");
        let error = blocks(&kit(), &body).await;
        assert!(error.message.starts_with(told), "{handler}: {error}");
    }
}

#[tokio::test]
async fn polls_schedules_and_logs_check_what_they_are_given() {
    for (body, told) in [
        (
            "c:poll(function() end, { every = 1 })",
            "c:poll needs the option timeout",
        ),
        ("c:poll(function() end)", "c:poll needs the option every"),
        (
            "c:poll(function() end, { every = 0, timeout = 1 })",
            "every is a positive duration",
        ),
        (
            "c:poll(function() end, { every = 1, timeout = -1 })",
            "-1 is not a duration",
        ),
        (
            "c:poll(function() end, { every = 1, timeout = 0.0004 })",
            "a duration is a whole number of milliseconds",
        ),
        (
            "c:poll(function() return 1 end, { every = 0.0015, timeout = 1 })",
            "a duration is a whole number of milliseconds",
        ),
        (
            "c:schedule(function() end, { every = 1 })",
            "no option \"every\"",
        ),
        (
            "c:log('loud', 'x')",
            "the level \"loud\" of c:log is none of",
        ),
        (
            "c:all({ function() c:schedule(function() end) end, function() c:schedule(function() end) end })",
            "c:schedule is called once",
        ),
    ] {
        let error = blocks(&kit(), &format!("\n{body}")).await;
        assert!(
            error.message.starts_with("flow.luau:2: "),
            "{body}: {error}"
        );
        assert!(error.message.contains(told), "{body}: {error}");
    }
    let polled = "local n = 0
        local got = c:poll(function() n += 1 if n == 1 then return null end return c:echo(n) end,
          { every = 1, timeout = 5 })
        return { got = got, waited = c:now() - input.t0 }";
    let env = env().await;
    let source = format!("return function(c, input) {polled} end");
    let t0 = env.now().timestamp();
    let run = started(&env, &kit(), &source, json!({ "t0": t0 })).await;
    env.advance(s::seconds(1)).await.unwrap();
    assert_eq!(
        run.result().await.unwrap(),
        json!({ "got": 2, "waited": 1 })
    );
    env.close().await;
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

// § one ee2w598yk@vwvdn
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
    let compared = "return function(c, input) return input.kind == '__mode' end";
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
            "\nsetmetatable({}, { __mode = 'v' })",
            "flow.luau:2: a table with weak references loses its entries when memory is collected, at a moment no script can know",
        ),
        (
            kit(),
            "return 1",
            "flow.luau:1: the script returns a number, not its entry, a function(host, input)",
        ),
        (
            kit(),
            "local function f() return 42 end\nif f() > 0 then\n  return f()\nend\nreturn function() end",
            "flow.luau:3: the script returns a number, not its entry, a function(host, input)",
        ),
        (
            kit(),
            "local x = 1\n-- no return",
            "flow.luau:2: the script returns a nil, not its entry, a function(host, input)",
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
fn a_supplied_step_signature_never_silently_becomes_any() {
    let folder = tempfile::tempdir().unwrap();
    let source = "return function(c) return c:echo(1) end";
    for signature in ["EchoFn", "not a signature", "", "(n: number) ->"] {
        for kit in [
            kit().signature("echo", signature),
            Kit::new(LIMITS)
                .signature("echo", signature)
                .step("echo", |x: String| async move { Ok::<_, Error>(x) }),
        ] {
            let kit = kit.types("type EchoFn = (x: string) -> string");
            let error = |e: Error| matches!(e, Error::ConfigError(m) if m.contains("echo") && m.contains("signature"));
            assert!(
                kit.script("flow.luau", source).is_err_and(error),
                "{signature:?}"
            );
            assert!(kit.write_types(&folder).is_err_and(error));
            assert!(
                !kit.definitions()
                    .contains("echo: (self: Context, ...any) -> any")
            );
            #[cfg(feature = "luau-types")]
            assert!(kit.check_types("flow.luau", source).is_err_and(error));
        }
    }
    assert!(folder.path().read_dir().unwrap().next().is_none());
    let literal = kit().signature("echo", r#"(mark: "(" | ".") -> string"#);
    assert!(literal.definitions().contains(r#"mark: "(" | ".""#));
    literal.script("flow.luau", source).unwrap();
    #[cfg(feature = "luau-types")]
    assert!(
        literal
            .check_types("flow.luau", r#"return function(c) return c:echo("(") end"#)
            .unwrap()
            .is_empty()
    );
    let kit = kit()
        .types("type EchoFn = (x: string) -> string")
        .function("upper", |x: String| Ok::<_, Error>(x))
        .signature("upper", "EchoFn");
    let definitions = kit.definitions();
    assert!(definitions.contains("declare upper: EchoFn"));
    assert!(definitions.contains("echo: (self: Context, ...any) -> any"));
    kit.script("flow.luau", source).unwrap();
    #[cfg(feature = "luau-types")]
    assert!(kit.check_types("flow.luau", source).unwrap().is_empty());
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

#[test]
fn the_definitions_are_written_where_an_editor_reads_them() {
    let folder = tempfile::tempdir().unwrap();
    let file = kit().write_types(&folder).unwrap();
    assert_eq!(file, folder.path().join("substantial-script.d.luau"));
    let written = std::fs::read_to_string(file).unwrap();
    let (first, definitions) = written.split_once('\n').unwrap();
    assert!(first.starts_with("-- Written by"), "{first}");
    assert_eq!(definitions, kit().definitions());
    let settings = std::fs::read_to_string(folder.path().join(".luaurc")).unwrap();
    let settings: Value = serde_json::from_str(&settings).unwrap();
    assert_eq!(settings, json!({ "languageMode": "strict" }));
}

#[cfg(feature = "luau-types")]
mod types {
    use super::*;

    const FLOW: &str = "return function(c, input)
  local prices = require('prices')
  c:sleep(minutes(1))
  return c:charge(input.order, prices.total(2))
end";

    fn priced() -> Kit {
        Kit::new(Limits {
            memory: 64 << 20,
            ..PATIENT
        })
        .step("charge", |order: String, amount: f64| async move {
            Ok::<_, anyhow::Error>(format!("{order} {amount}"))
        })
        .signature("charge", "(order: string, amount: number) -> string")
        .module(
            "prices",
            "local prices = {}\nfunction prices.total(n: number): number return n * 2 end\nreturn prices",
        )
    }

    fn told(kit: &Kit, source: &str) -> Vec<String> {
        let mistakes = kit.check_types("flow.luau", source).unwrap();
        mistakes.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn a_script_is_checked_against_its_kit() {
        assert!(told(&priced(), FLOW).is_empty());
        for (right, wrong, mistake) in [
            (
                "c:charge(",
                "c:chrage(",
                "flow.luau:4:10: Key 'chrage' not found in table 'Context'",
            ),
            (
                "input.order",
                "42",
                "flow.luau:4:19: Expected this to be 'string', but got 'number'",
            ),
            (
                "minutes(1)",
                "'1'",
                "flow.luau:3:11: Expected this to be 'number', but got 'string'",
            ),
            (
                "prices.total",
                "prices.tax",
                "flow.luau:4:32: Key 'tax' not found in table 'prices'",
            ),
        ] {
            assert_eq!(told(&priced(), &FLOW.replace(right, wrong)), [mistake]);
        }
    }

    #[test]
    fn the_scripts_of_the_documentation_are_right() {
        let steps = "ask build charge check_fraud copy_files deploy export_url fetch list_page \
                     print_ticket register reserve reserve_seat send_receipt sh ship summarize upload";
        let kit = steps
            .split_whitespace()
            .fold(kit_within(PATIENT), |kit, step| {
                kit.step(
                    step,
                    |value: Value| async move { Ok::<_, anyhow::Error>(value) },
                )
            });
        let pages = [
            include_str!("../../README.md"),
            include_str!("../../docs/interfaces.md"),
        ];
        let blocks = pages.iter().flat_map(|page| page.split("```lua\n").skip(1));
        let mut seen = 0;
        for block in blocks.map(|block| block.split("```").next().unwrap()) {
            let whole = block.starts_with("return function(c");
            let script = match whole {
                true => block.to_owned(),
                false => format!("return function(c, input)\n{block}\nend"),
            };
            let mut mistakes = told(&kit, &script);
            // An extract names what the script around it has.
            mistakes.retain(|said| whole || !said.contains("Unknown global"));
            assert_eq!(mistakes, [""; 0], "{script}");
            seen += 1;
        }
        assert!(seen > 10, "{seen}");
    }

    #[test]
    fn every_verb_is_taken_as_a_script_writes_it() {
        let source = "return function(c, input)
  c:handle('ask', function(value) return nil end)
  c:handle('tell', function(value) c:publish('k', value) end)
  c:handle_all({ a = function(value) end, b = function(value) return value end })
  local ok, e = pcall(function() c:sleep(1) end)
  if not ok then c:log('warn', e.kind .. e.message) c:log('info', 3) end
  local _, kind = xpcall(function() c:sleep(1) end, function(e) return e.kind end)
  local told
  c:handle('told', function(value) told = value end)
  c:wait_until(function() return told end)
  local fine, gave = pcall(c.receive, c, 'x', { timeout = 3 })
  if fine then c:log('info', gave) end
  c:saga(function() c:sleep(1) end)
  local paid = c:saga(function()
    if input.card then return c:receive('paid') end
    return nil
  end)
  local early = c:saga(function()
    if input.card then return 1 end
  end)
  c:schedule(function(at) c:start('tick', { at = at }) end)
  c:schedule(function(at) if at > 3 then return true end end)
  c:schedule(function(at) return at < 3 end, { upgrade = true })
  local found = c:poll(function() return c:receive('status') end, { every = minutes(1), timeout = hours(1) })
  local other = c:poll(function() if input.x then return 3 end end, { every = 1, timeout = 2 })
  local first = c:race({ function() return c:receive('a') end, function() c:sleep(3) end })
  local child = c:start('order', {})
  local held = c:wait_until(function() return child:done() and input.ready end, { timeout = 3 })
  local names = {}
  for _, item in input.items do table.insert(names, item.name) end
  for i, item in ipairs(input.items) do names[i] = item.name .. '!' end
  for state in c:iterate({ notes = {}, turn = 0 }, { upgrade = true }) do
    state.turn = state.turn + 1
    state.last = c:now()
    table.insert(state.notes, { head = found, other = other, first = first, early = early })
    if #state.notes > 3 then break end
  end
  if held then c:continue_as_new({ paid = paid }) end
  if input.stop then return c:cancel('stop') end
  local seed = math.floor(c:random() * 10)
  local rows = object()
  rows.total = seed
  rows[c:uuid()] = null
  return rows
end";
        assert_eq!(told(&priced(), source), [""; 0]);
    }

    #[test]
    fn what_a_workflow_does_not_have_is_a_mistake() {
        for call in [
            "coroutine.running()",
            "debug.traceback()",
            "os.time()",
            "unpack({})",
        ] {
            let source = format!("return function(c) return {call} end");
            assert_eq!(told(&priced(), &source).len(), 1, "{call}");
        }
    }

    #[test]
    fn a_check_that_cannot_answer_is_no_script_without_mistakes() {
        let refused = |kit: Kit, source: &str| match kit.check_types("flow.luau", source) {
            Err(Error::ConfigError(why)) => why,
            other => panic!("{other:?}"),
        };
        let wrong = refused(priced().types("type Json = Missing"), FLOW);
        assert!(wrong.contains("definitions"), "{wrong}");
        let small = Limits {
            memory: 5 << 20,
            ..PATIENT
        };
        let long = "do local n: number = 1 end\n".repeat(20_000) + FLOW;
        let stopped = refused(Kit::new(small), &long);
        assert!(stopped.contains("Memory"), "{stopped}");
        let twice = refused(priced().module("prices", "return 1"), FLOW);
        assert!(twice.contains("given twice"), "{twice}");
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
