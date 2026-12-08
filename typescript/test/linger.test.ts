// Linger (I-18): a run that keeps its worker's lease and its paused code between wakeups, and a
// head created with the lease of the worker that takes the run at once.
import assert from "node:assert/strict";
import { createOn } from "../src/client.ts";
import {
  ConfigError,
  type Context,
  type Duration,
  minutes,
  type Run,
  seconds,
  workflow,
} from "../src/mod.ts";
import type { AnyWorkflow } from "../src/workflow.ts";
import { eachAdapter, eventually, LONG, script } from "./helpers.ts";

const starts = new Map<string, number>();

function started(name: string): void {
  starts.set(name, (starts.get(name) ?? 0) + 1);
}

const kid = workflow("kid", async (c: Context) => await c.step("k", () => 1));

const pipeline = workflow(
  "pipeline",
  async (c: Context) => {
    started("pipeline");
    await c.step("a", () => null);
    const child = await c.start(kid, undefined, { id: "k1" });
    return await child.result();
  },
  { linger: minutes(1) },
);

function waiter(linger: Duration, version?: number): AnyWorkflow {
  return workflow(
    "waiter",
    async (c: Context) => {
      started("waiter");
      return await c.receive<string>("go");
    },
    version === undefined ? { linger } : { linger, version },
  );
}

async function lingers(run: Run<unknown>): Promise<void> {
  await eventually(
    "the run lingers",
    async () => (await run.status()) === "suspended" && (await run.holder()) !== undefined,
  );
}

eachAdapter(
  "a job started beside its worker resumes its parent",
  async (store) => {
    starts.clear();
    const sub = await createOn(store);
    {
      await using _ = script(sub, [pipeline, kid]);
      const run = await sub.start(pipeline, undefined, { id: "p1" });
      assert.equal(await run.result({ timeout: LONG }), 1);
    }
    // § one nq3jsk76s@b2qkh
    assert.equal(starts.get("pipeline"), 1, "the parent resumed on its child's end");
  },
  ["memory"],
);

eachAdapter(
  "a lingering run names its holder and is let go at the end of its linger",
  async (store) => {
    starts.clear();
    const sub = await createOn(store);
    const waits = waiter(seconds(2));
    {
      await using worker = script(sub, [waits]);
      const run = await sub.start(waits, undefined);
      await lingers(run);
      // § one e7ebw8rxp@r8k2k
      assert.equal(await run.holder(), worker.id);
      assert.equal(await run.status(), "suspended");
      await eventually("the linger ends", async () => (await run.holder()) === undefined);
      await run.send("go", "now");
      assert.equal(await run.result({ timeout: LONG }), "now");
    }
    assert.equal(starts.get("waiter"), 2, "replayed once its linger ended");
  },
  ["memory"],
);

eachAdapter(
  "a wakeup within the linger resumes the code",
  async (store) => {
    starts.clear();
    const sub = await createOn(store);
    const waits = waiter(minutes(1));
    await using _ = script(sub, [waits]);
    const run = await sub.start(waits, undefined);
    await lingers(run);
    await run.send("go", "now");
    assert.equal(await run.result({ timeout: LONG }), "now");
    assert.equal(starts.get("waiter"), 1, "resumed, not replayed");
    assert.equal(await run.holder(), undefined, "an ended run holds no lease");
  },
  ["memory"],
);

eachAdapter(
  "a shutdown lets lingering runs go",
  async (store) => {
    const sub = await createOn(store);
    const waits = waiter(minutes(1));
    const worker = script(sub, [waits]);
    const run = await sub.start(waits, undefined);
    await lingers(run);
    await worker.shutdown();
    assert.equal(await run.holder(), undefined);
  },
  ["memory"],
);

eachAdapter(
  "a drain lets lingering runs go",
  async (store) => {
    const sub = await createOn(store);
    const waits = waiter(minutes(1));
    const worker = script(sub, [waits]);
    const run = await sub.start(waits, undefined);
    await lingers(run);
    await worker.drain({ within: seconds(1) });
    assert.equal(await run.holder(), undefined);
  },
  ["memory"],
);

eachAdapter(
  "linger settings are checked",
  async (store) => {
    // § q6qn4p3r6@ctz7c
    const sub = await createOn(store);
    assert.throws(() => script(sub, [waiter(seconds(1))], { lingering: 0 }), ConfigError);
    assert.throws(() => script(sub, [kid], { linger: seconds(1), lingering: 0 }), ConfigError);
    assert.throws(() => script(sub, [kid], { lingering: -1 }), ConfigError);
    assert.throws(
      () => script(sub, [waiter(seconds(1), 1), waiter(seconds(2), 2)]),
      (e) => e instanceof ConfigError && e.message.includes("different lingers"),
    );
  },
  ["memory"],
);
