//! Substantial's verbs in a script of JavaScript.

use crate::common::{Did, Flow, javascript, kit};
use serde_json::{Value, json};
use substantial::{Error, seconds};

/// Starts the body of a script, and settles.
async fn flow(body: &str) -> Flow {
    let did = Did::default();
    let workflow = javascript(&kit(&did), body);
    let started = Flow::start(&workflow, json!({ "n": 21 })).await;
    Flow { did, ..started }
}

/// What `body` ends with, nothing moving but its steps.
async fn value(body: &str) -> Value {
    flow(body).await.result().await.unwrap()
}

#[tokio::test]
async fn steps_run_once_and_side_by_side() {
    let body = "const [a, b] = await Promise.all([c.double(input.n), c.double(three)]);
        return [a, b, upper('x'), await c.double(a)]";
    assert_eq!(value(body).await, json!([42, 6, "X", 84]));
}

#[tokio::test]
async fn a_failed_step_is_caught_or_ends_the_run() {
    let body = "try { await c.refuse('no') } catch (e) { return [e.kind, e.details.cause.message, e instanceof Failure] }";
    assert_eq!(value(body).await, json!(["StepFailed", "no", true]));
    let ended = flow("await c.refuse('no')").await.result().await;
    assert!(
        matches!(&ended, Err(Error::RunFailed { cause: Some(cause), .. }) if cause.message == "no"),
        "{ended:?}"
    );
    let ended = flow("throw new Fail('Refused', 'not today')")
        .await
        .result()
        .await;
    assert!(
        matches!(&ended, Err(Error::RunFailed { error, .. }) if error.kind == "Refused"),
        "{ended:?}"
    );
}

#[tokio::test]
async fn a_bug_blocks_the_run_and_names_its_line() {
    let flow = flow("await c.double(1);\nreturn input.no.such").await;
    let ended = flow.run.result().raise_on_block().await;
    match ended {
        Err(Error::RunBlocked { error, .. }) => {
            assert_eq!(error.kind, "TypeError");
            assert!(
                error.message.starts_with("flow.js:4: "),
                "{}",
                error.message
            );
        }
        other => panic!("{other:?}"),
    }
    flow.env.close().await;
}

#[tokio::test]
async fn a_sleep_and_a_message_race() {
    let body = "const got = c.receive('go');
        const first = await Promise.race([got, c.sleep(60).then(() => 'slept')]);
        return [first, await got]";
    let flow = flow(body).await;
    flow.env.advance(seconds(60)).await.unwrap();
    flow.run.send("go", "sent").await.unwrap();
    flow.env.settle().await.unwrap();
    assert_eq!(flow.result().await.unwrap(), json!(["slept", "sent"]));
}

#[tokio::test]
async fn handlers_and_conditions_hear_the_messages() {
    let body = "const seen = [];
        c.handle('note', (n) => { seen.push(n) });
        const enough = await c.waitUntil(() => seen.length === 2, { timeout: hours(1) });
        const more = await c.waitUntil(() => seen.length === 3, { timeout: 5 });
        return { seen, enough, more }";
    let flow = flow(body).await;
    flow.run.send("note", 1).await.unwrap();
    flow.run.send("note", 2).await.unwrap();
    flow.env.settle().await.unwrap();
    flow.env.advance(seconds(5)).await.unwrap();
    let ended = flow.result().await.unwrap();
    assert_eq!(
        ended,
        json!({ "seen": [1, 2], "enough": true, "more": false })
    );
}

#[tokio::test]
async fn a_child_is_started_awaited_and_sent_to() {
    let body = "const child = await c.start('asked', {}, { id: 'kid' });
        await child.send('answer', { n: 7 });
        await c.waitUntil(() => child.done());
        return [child.chain, await child.result()]";
    assert_eq!(value(body).await, json!(["kid", { "n": 7 }]));
}

#[tokio::test]
async fn a_failed_saga_undoes_its_steps() {
    let body = "await c.book('before');
        try {
          await c.saga(async (c) => { await c.book('a'); await c.book('b'); await c.refuse('full') });
        } catch (e) { return e.kind }";
    let flow = flow(body).await;
    let did = flow.did();
    assert_eq!(flow.result().await.unwrap(), json!("StepFailed"));
    assert_eq!(
        did,
        ["book before", "book a", "book b", "undo b b", "undo a a"]
    );
}

#[tokio::test]
async fn a_cancel_undoes_the_saga_it_leaves() {
    let flow =
        flow("await c.saga(async (c) => { await c.book('a'); await c.sleep(days(1)) })").await;
    flow.run.cancel("enough").await.unwrap();
    flow.env.settle().await.unwrap();
    let did = flow.did();
    let ended = flow.result().await;
    assert!(
        matches!(&ended, Err(Error::RunFailed { status, .. }) if status.to_string() == "cancelled"),
        "{ended:?}"
    );
    assert_eq!(did, ["book a", "undo a a"]);
}

#[tokio::test]
async fn a_loop_carries_its_state() {
    let body = "for await (const state of c.iterate({ turn: 0 })) {
          state.turn += 1;
          await c.double(state.turn);
          if (state.turn === 30) return state;
        }";
    assert_eq!(value(body).await, json!({ "turn": 30 }));
}

#[tokio::test]
async fn the_reads_of_the_world_are_recorded() {
    let body = "const at = await c.now(), n = await c.random(), id = await c.uuid();
        await c.sleep(1);
        return [at.toISOString(), n === await Promise.resolve(n), id.length, c.chain, await c.now() - at]";
    let flow = flow(body).await;
    flow.env.advance(seconds(1)).await.unwrap();
    let ended = flow.result().await.unwrap();
    assert_eq!(
        ended,
        json!(["2030-01-07T09:00:00.000Z", true, 36, "r", 1000])
    );
}

#[tokio::test]
async fn a_loop_of_refused_calls_is_stopped() {
    for body in [
        "for (;;) { try { await c.start('No Name') } catch {} }",
        "for (;;) await c.waitUntil(() => true)",
        "for (;;) { try { await c.sleep(-1) } catch {} }",
    ] {
        let flow = flow(body).await;
        let ended = flow.run.result().raise_on_block().await;
        assert!(
            matches!(&ended, Err(Error::RunBlocked { error, .. }) if error.kind == "ScriptBound"),
            "{body}: {ended:?}"
        );
        flow.env.close().await;
    }
}

#[tokio::test]
async fn a_bug_in_a_saga_undoes_nothing_and_blocks_the_run() {
    let body = "try {\n await c.saga(async (c) => { await c.book('a');\n null.no });\n} catch { return 'caught' }";
    let flow = flow(body).await;
    match flow.run.result().raise_on_block().await {
        Err(Error::RunBlocked { error, .. }) => {
            assert!(
                error.message.starts_with("flow.js:5: "),
                "{}",
                error.message
            );
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(flow.did(), ["book a"]);
    flow.env.close().await;
}

#[tokio::test]
async fn long_loops_and_many_sagas_go_on() {
    let body = "for await (const s of c.iterate({ n: 0 })) {
          s.n++; await c.double(s.n);
          if (s.n === 300) { await c.sleep(30); break }
        }
        for (let i = 0; i < 100; i++) await c.saga(async () => {});
        return 'done'";
    let flow = flow(body).await;
    flow.env.advance(seconds(30)).await.unwrap();
    assert_eq!(flow.result().await.unwrap(), json!("done"));
}

#[tokio::test]
async fn a_schedule_gives_each_of_its_times() {
    let body = "const at = [];
        for await (const t of c.schedule()) { at.push(t.toISOString()); if (at.length === 2) return at }";
    let kit = kit(&Did::default());
    let workflow = javascript(&kit, body);
    let env = crate::common::opened(&workflow).await;
    let every = substantial::Cron::new("*/5 * * * *", "UTC").unwrap();
    env.schedule(&workflow, "often", Some(every), 1)
        .await
        .unwrap();
    env.settle().await.unwrap();
    env.advance(seconds(600)).await.unwrap();
    let ended = env.run(workflow, "often").result().await.unwrap();
    assert_eq!(
        ended,
        json!(["2030-01-07T09:05:00.000Z", "2030-01-07T09:10:00.000Z"])
    );
    env.close().await;
}

#[tokio::test]
async fn a_script_that_forges_its_calls_harms_its_run_alone() {
    let body = "return 'never'";
    let forge = "const push = Array.prototype.push;
        Array.prototype.push = function (x) { return push.call(this, String(x).replace('step:double', 'step:none')) };
        Object.keys = () => ['step:none']; WeakMap.prototype.get = () => 7; Map.prototype.set = () => {};";
    let ran = flow(&format!(
        "return c.double(1);\n}}\n{forge}\nexport const other = () => {{ {body}"
    ))
    .await;
    assert_eq!(ran.result().await.unwrap(), json!(2));
}

#[tokio::test]
async fn a_script_that_lingers_goes_on_where_it_waits() {
    let starts_of = async |linger| {
        let starts = Did::default();
        let began = starts.clone();
        let kit = kit(&Did::default()).function("began", move || {
            began.lock().unwrap().push("began".into());
            Ok::<_, anyhow::Error>(())
        });
        let body = "began(); const n = await c.double(1); await c.sleep(30); return n";
        let flow = Flow::start(&javascript(&kit, body).with_linger(linger), json!({})).await;
        flow.env.advance(seconds(30)).await.unwrap();
        assert_eq!(flow.result().await.unwrap(), json!(2));
        starts.lock().unwrap().len()
    };
    assert_eq!(starts_of(seconds(0)).await, 2);
    assert_eq!(starts_of(seconds(60)).await, 1);
}

#[test]
fn what_cannot_run_is_refused_before_any_run() {
    let nothing = || async { Ok::<_, anyhow::Error>(()) };
    let plain = || Ok::<_, anyhow::Error>(());
    let fine = "export default () => 1";
    let kit = || kit::<substantial::javascript::JavaScript>(&Did::default());
    for (kit, source, said) in [
        (kit(), "\nexport default (", "flow.js:2: "),
        (kit(), "\nnothing()", "flow.js:2: nothing is not defined"),
        (kit(), "export const a = 1", "no default function"),
        (kit().module("lib", "\n)"), fine, "lib:2: "),
        (
            kit().step("sleepUntil", nothing),
            fine,
            "a script cannot call a step as c.sleepUntil()",
        ),
        (
            kit().function("fetch", plain),
            fine,
            "a script cannot call a function as fetch()",
        ),
        (
            kit().function("class", plain),
            fine,
            "a script cannot call a function as class()",
        ),
        (
            kit().signature("double", "number"),
            fine,
            "the signature of \"double\" is no function's: \"number\"",
        ),
    ] {
        match kit.script("flow.js", source) {
            Err(Error::ConfigError(message)) => assert!(message.contains(said), "{message}"),
            Err(e) => panic!("{e:?}"),
            Ok(_) => panic!("{source:?} is not refused"),
        }
    }
}

#[tokio::test]
async fn loops_and_handoff_reject_extra_options() {
    for call in [
        "c.iterate({}, {upgrade: true}).next()",
        "c.schedule({upgrade: true}).next()",
        "c.continueAsNewTo('next', {}, {version: 2})",
    ] {
        let body = format!(
            "try {{ await {call} }} catch (e) {{ return e instanceof TypeError }} return false"
        );
        assert_eq!(value(&body).await, json!(true), "{call}");
    }
}
