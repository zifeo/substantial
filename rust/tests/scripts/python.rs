//! Substantial's verbs in a script of Python. Where JavaScript has the same workflow, each goes on
//! from what the other recorded.

use crate::common::{Did, Flow, javascript, kit, opened};
use serde_json::{Value, json};
use substantial::{Error, Trial, Workflow, seconds};

/// The workflow `flow` whose body is `body`, indented by two spaces at least.
fn python(did: &Did, body: &str) -> Workflow<Value> {
    let source = format!("import asyncio\nasync def main(c, input):\n{body}\n");
    let kit: substantial::python::Kit = kit(did);
    kit.script("flow.py", &source).unwrap().workflow("flow")
}

async fn flow(body: &str) -> Flow {
    let did = Did::default();
    let started = Flow::start(&python(&did, body), json!({ "n": 21 })).await;
    Flow { did, ..started }
}

async fn value(body: &str) -> Value {
    flow(body).await.result().await.unwrap()
}

#[tokio::test]
async fn steps_run_once_and_side_by_side() {
    let body = "  a, b = await asyncio.gather(c.double(input['n']), c.double(3))
  async with asyncio.TaskGroup() as tasks:
    one = tasks.create_task(c.double(a))
  return [a, b, upper('x'), one.result()]";
    assert_eq!(value(body).await, json!([42, 6, "X", 84]));
}

#[tokio::test]
async fn a_failed_step_is_caught_or_ends_the_run() {
    let body = "  try: await c.refuse('no')
  except Failure as e: return [e.kind, e.details['cause']['message']]";
    assert_eq!(value(body).await, json!(["StepFailed", "no"]));
    let ended = flow("  await c.refuse('no')").await.result().await;
    assert!(
        matches!(&ended, Err(Error::RunFailed { cause: Some(cause), .. }) if cause.message == "no"),
        "{ended:?}"
    );
    let ended = flow("  raise Fail('Refused', 'not today')")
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
    let flow = flow("  await c.double(1)\n  return input['no']").await;
    match flow.run.result().raise_on_block().await {
        Err(Error::RunBlocked { error, .. }) => {
            assert_eq!(error.kind, "KeyError");
            assert!(
                error.message.starts_with("flow.py:4: "),
                "{}",
                error.message
            );
        }
        other => panic!("{other:?}"),
    }
    flow.env.close().await;
}

#[tokio::test]
async fn a_timeout_of_asyncio_is_durable() {
    let body = "  try:
    async with asyncio.timeout(60): await c.receive('go')
  except TimeoutError: pass
  await asyncio.sleep(30)
  return (await c.now()).isoformat()";
    let flow = flow(body).await;
    flow.env.advance(seconds(60)).await.unwrap();
    flow.env.advance(seconds(30)).await.unwrap();
    let ended = flow.result().await.unwrap();
    assert_eq!(ended, json!("2030-01-07T09:01:30+00:00"));
}

#[tokio::test]
async fn a_receive_given_up_takes_no_message() {
    let body = "  task = asyncio.create_task(c.receive('go'))
  await c.sleep(1)
  task.cancel()
  return await c.receive('go')";
    let flow = flow(body).await;
    flow.env.advance(seconds(1)).await.unwrap();
    flow.run.send("go", "kept").await.unwrap();
    flow.env.settle().await.unwrap();
    assert_eq!(flow.result().await.unwrap(), json!("kept"));
}

#[tokio::test]
async fn handlers_and_conditions_hear_the_messages() {
    let body = "  seen = []
  c.handle('note', seen.append)
  enough = await c.wait_until(lambda: len(seen) == 2, timeout=hours(1))
  more = await c.wait_until(lambda: len(seen) == 3, timeout=5)
  return [seen, enough, more]";
    let flow = flow(body).await;
    flow.run.send("note", 1).await.unwrap();
    flow.run.send("note", 2).await.unwrap();
    flow.env.settle().await.unwrap();
    flow.env.advance(seconds(5)).await.unwrap();
    assert_eq!(flow.result().await.unwrap(), json!([[1, 2], true, false]));
}

#[tokio::test]
async fn a_child_is_started_awaited_and_sent_to() {
    let body = "  child = await c.start('asked', id='kid')
  await child.send('answer', {'n': 7})
  await c.wait_until(child.done)
  return [child.chain, await child.result()]";
    assert_eq!(value(body).await, json!(["kid", { "n": 7 }]));
}

#[tokio::test]
async fn a_failed_saga_undoes_its_steps_and_a_bug_undoes_nothing() {
    let body = "  await c.book('before')
  try:
    async with c.saga():
      await c.book('a')
      await asyncio.gather(c.book('b'))
      await c.refuse('full')
  except Failure as e: return e.kind";
    let failed = flow(body).await;
    let did = failed.did();
    assert_eq!(failed.result().await.unwrap(), json!("StepFailed"));
    assert_eq!(
        did,
        ["book before", "book a", "book b", "undo b b", "undo a a"]
    );
    let body = "  try:
    async with c.saga():
      await c.book('a')
      null.no
  except Exception: return 'caught'";
    let bug = flow(body).await;
    match bug.run.result().raise_on_block().await {
        Err(Error::RunBlocked { error, .. }) => assert_eq!(error.kind, "NameError"),
        other => panic!("{other:?}"),
    }
    assert_eq!(bug.did(), ["book a"]);
    bug.env.close().await;
}

#[tokio::test]
async fn a_cancel_undoes_the_saga_it_leaves() {
    let body = "  async with c.saga():
    await c.book('a')
    await c.sleep(days(1))";
    let flow = flow(body).await;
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
async fn a_schedule_gives_each_of_its_times() {
    let body = "  at = []
  async for t in c.schedule():
    at.append(t.isoformat())
    if len(at) == 2: return at";
    let workflow = python(&Did::default(), body);
    let env = opened(&workflow).await;
    let every = substantial::Cron::new("*/5 * * * *", "UTC").unwrap();
    env.schedule(&workflow, "often", Some(every), 1)
        .await
        .unwrap();
    env.settle().await.unwrap();
    env.advance(seconds(600)).await.unwrap();
    let ended = env.run(workflow, "often").result().await.unwrap();
    assert_eq!(
        ended,
        json!(["2030-01-07T09:05:00+00:00", "2030-01-07T09:10:00+00:00"])
    );
    env.close().await;
}

/// The same workflow in both languages: each replays what the other recorded.
#[tokio::test]
async fn python_and_javascript_record_the_same() {
    let flows = [
        (
            "  n = await c.double(input['n'])
  await c.sleep(minutes(1))
  return await asyncio.gather(c.double(n), c.double(1))",
            "const n = await c.double(input.n); await c.sleep(minutes(1));
             return Promise.all([c.double(n), c.double(1)])",
        ),
        (
            "  child = await c.start('asked')
  await child.send('answer', 5)
  return await child.result()",
            "const child = await c.start('asked'); await child.send('answer', 5); return child.result()",
        ),
        (
            "  async for state in c.iterate({'turn': 0}):
    state['turn'] += 1
    c.publish('turn', state['turn'])
    await c.double(state['turn'])
    if state['turn'] == 3: return state",
            "for await (const state of c.iterate({ turn: 0 })) {
               state.turn += 1; c.publish('turn', state.turn); await c.double(state.turn);
               if (state.turn === 3) return state;
             }",
        ),
        (
            "  seen = [(await c.now()).timestamp() * 1000, await c.random(), str(await c.uuid())]
  return [*seen, c.patched('fix')]",
            "const seen = [(await c.now()).getTime(), await c.random(), await c.uuid()];
             return [...seen, c.patched('fix')]",
        ),
    ];
    let did = Did::default();
    for (ours, theirs) in flows {
        let ours = python(&did, ours);
        let theirs = javascript(&kit(&did), theirs);
        for (first, other) in [(&ours, &theirs), (&theirs, &ours)] {
            let flow = Flow::start(first, json!({ "n": 21 })).await;
            flow.env.advance(seconds(60)).await.unwrap();
            let trial = flow.run.try_with(other.clone()).await.unwrap();
            assert!(matches!(trial, Trial::Same), "{trial:?}");
            flow.result().await.unwrap();
        }
    }
}

#[tokio::test]
async fn a_failure_in_a_group_of_tasks_undoes_its_saga() {
    let body = "  try:
    async with c.saga():
      await c.book('a')
      async with asyncio.TaskGroup() as tasks:
        tasks.create_task(c.refuse('full'))
  except* Failure: pass
  return 'on'";
    let flow = flow(body).await;
    let did = flow.did();
    assert_eq!(flow.result().await.unwrap(), json!("on"));
    assert_eq!(did, ["book a", "undo a a"]);
}
