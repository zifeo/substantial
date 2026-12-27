// What a `result` wait tells of a run blocked by an error of its code.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createOn } from "../src/client.ts";
import {
  type Context,
  InvalidArgument,
  milliseconds,
  RunBlocked,
  seconds,
  testing,
  WaitTimeout,
  workflow,
} from "../src/mod.ts";
import { blockedBy, eachAdapter, LONG, script } from "./helpers.ts";

eachAdapter("a result tells of a blocked run", async (store) => {
  let fixed = false;
  const buggy = workflow("buggy", async (_c: Context) => {
    if (!fixed) throw new RangeError("a bug");
    return "fixed";
  });
  const sub = await createOn(store);
  const run = await sub.start(buggy);
  await assert.rejects(
    run.result({ timeout: milliseconds(50) }),
    (e) => e instanceof WaitTimeout && e.blocked === undefined && !/blocked/.test(e.message),
  );
  // § hzew2nw4v.a@fhpzr
  const waiting = run.result({ raiseOnBlock: true }).then(
    () => assert.fail("ended"),
    (e) => e,
  );
  const began = performance.now();
  {
    await using _ = script(sub, [buggy]);
    const told = await waiting;
    assert.ok(told instanceof RunBlocked, String(told));
    // Well under the 20 s a listing is held: the block itself wakes the wait.
    assert.ok(performance.now() - began < 10_000);
    assert.deepEqual([told.run, told.error.type], [run.chain, "RangeError"]);
    assert.match(told.message, /blocked: RangeError: a bug; tried again at \d{4}-/);
    await blockedBy(sub, buggy, run);
  }
  // Blocked already, and no worker left.
  await assert.rejects(run.result({ raiseOnBlock: true }), RunBlocked);
  // § end hzew2nw4v.a
  // § hzew2nw4v.b@gbh82
  // A wait shorter than its first read, on a store under load, tells nothing of the run.
  let late: unknown;
  for (const timeout of [seconds(1), seconds(10)]) {
    late = await run.result({ timeout }).catch((e: unknown) => e);
    if (!(late instanceof WaitTimeout) || late.blocked !== undefined) break;
  }
  assert.ok(late instanceof WaitTimeout, String(late));
  assert.equal(late.blocked?.type, "RangeError");
  assert.match(late.message, /it is blocked, RangeError: a bug$/);
  // § end hzew2nw4v.b
  // Without the option the wait goes on through the block, to the end a fix brings.
  fixed = true;
  await using _ = script(sub, [buggy]);
  assert.equal(await run.result({ timeout: LONG }), "fixed");
  const again = await sub.start(buggy);
  assert.equal(await again.result({ timeout: LONG, raiseOnBlock: true }), "fixed");
  await assert.rejects(run.result({ raiseOnBlock: 1 as never }), InvalidArgument);
});

test("a test environment tells of a blocked run", async () => {
  const buggy = workflow("buggy", async (_c: Context) => {
    throw new RangeError("a bug");
  });
  await using env = await testing.Env.open({ now: new Date("2030-01-07T09:00:00Z") });
  const run = await env.start(buggy);
  await using _ = env.worker([buggy], { preset: "script" });
  await assert.rejects(run.result({ raiseOnBlock: true }), RunBlocked);
  await assert.rejects(run.result({ timeout: seconds(1) }), /it is blocked, RangeError: a bug/);
});
