// Cancellation (I-13), waits replayed from the history, and messages across a compression.
import assert from "node:assert/strict";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { createOn } from "../src/client.ts";
import {
  Cancelled,
  type Context,
  isControl,
  milliseconds,
  minutes,
  RolledBack,
  RunFailed,
  Substantial,
  seconds,
  stepSignal,
  workflow,
} from "../src/mod.ts";
import { eachAdapter, eventually, LONG, script, token } from "./helpers.ts";

/** A workflow whose step runs until its signal is aborted, which the test reads: the step call's
 * error is `raised`, and `aborted` the time its signal was aborted. */
function transcribing() {
  const seen: { signal?: AbortSignal; aborted?: number; raised?: unknown } = {};
  const started = Promise.withResolvers<void>();
  const body = async () => {
    const signal = stepSignal();
    seen.signal = signal;
    signal.addEventListener("abort", () => (seen.aborted = performance.now()), { once: true });
    started.resolve();
    await sleep(minutes(1).ms, undefined, { signal });
    return "text";
  };
  const wf = workflow("transcribing", async (c: Context) => {
    try {
      return await c.step("transcribe", body, { timeout: minutes(5) });
    } catch (e) {
      seen.raised = e;
      throw e;
    }
  });
  return { wf, seen, started: started.promise };
}

/** The kinds of the events of the step calls `run` recorded. */
async function stepEvents(run: { history(): Promise<{ kind: string }[]> }): Promise<string[]> {
  return (await run.history()).map((e) => e.kind).filter((k) => k.startsWith("step"));
}

eachAdapter("a cancel abandons the step attempt it finds running", async (store) => {
  const maxIdle = seconds(1);
  const { wf, seen, started } = transcribing();
  const sub = await createOn(store);
  await using _ = script(sub, [wf], { maxIdle });
  const run = await sub.start(wf);
  await started;
  const sent = performance.now();
  await run.cancel("not needed");
  const failed = await run.result({ timeout: LONG }).catch((e) => e);
  // § vmk2ydwta.f@rpasj
  assert.ok(seen.signal?.aborted, "the attempt's signal is aborted");
  assert.ok(seen.raised instanceof Cancelled, String(seen.raised));
  assert.ok(failed instanceof RunFailed && failed.status === "cancelled", String(failed));
  assert.deepEqual(await stepEvents(run), [], "the attempt's outcome is not recorded");
  // § end vmk2ydwta.f
  const took = (seen.aborted ?? Number.POSITIVE_INFINITY) - sent;
  // A full worker, at its concurrency of 1, lists at max_idle only, and the replay hands the
  // cancel on at once.
  // § vmk2ydwta.h@5r0a6
  assert.ok(took < maxIdle.ms + 500, `abandoned ${Math.round(took)} ms after the cancel`);
});

test("a full worker sees a cancel from another process within max_idle", async () => {
  const maxIdle = seconds(1);
  const url = `memory://cancel-full-${token()}`;
  const { wf, seen, started } = transcribing();
  const sub = await Substantial.create(url);
  const other = await Substantial.create(url);
  await using _ = script(sub, [wf], { concurrency: 1, maxIdle });
  const run = await sub.start(wf);
  await started;
  const sent = performance.now();
  await other.run(wf, run.chain).cancel("from another process");
  const failed = await run.result({ timeout: LONG }).catch((e) => e);
  const took = (seen.aborted ?? Number.POSITIVE_INFINITY) - sent;
  // § vmk2ydwta.h@m0hj4
  assert.ok(took < maxIdle.ms + 500, `abandoned ${Math.round(took)} ms after the cancel`);
  // § vmk2ydwta.f@8jvcv
  assert.ok(seen.raised instanceof Cancelled, String(seen.raised));
  assert.ok(failed instanceof RunFailed && failed.status === "cancelled", String(failed));
  assert.deepEqual(await stepEvents(run), []);
  // § end vmk2ydwta.f
});

eachAdapter(
  "an undo in flight runs to its end through a cancel",
  async (store) => {
    const undoing = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const undone: { value: string; aborted: boolean }[] = [];
    const refunding = workflow("refunding", async (c: Context) => {
      await c.step("charge", () => "payment", {
        undo: async (value) => {
          const signal = stepSignal();
          undoing.resolve();
          await release.promise;
          undone.push({ value, aborted: signal.aborted });
        },
      });
      await c.rollback("refused");
    });
    const sub = await createOn(store);
    await using _ = script(sub, [refunding]);
    const run = await sub.start(refunding);
    await undoing.promise;
    await run.cancel("not needed");
    // Many listings of max_idle, 50 ms: the cancel reached the replay.
    await sleep(500);
    release.resolve();
    const failed = await run.result({ timeout: LONG }).catch((e) => e);
    // § vmk2ydwta.f@2ckkc
    assert.deepEqual(undone, [{ value: "payment", aborted: false }]);
    assert.ok(failed instanceof RunFailed && failed.status === "cancelled", String(failed));
    const kinds = (await run.history()).map((e) => e.kind);
    // The cancel came while the undo ran, whose outcome is recorded after it.
    assert.deepEqual(kinds, ["step", "message", "step", "cancelled"]);
  },
  ["memory", "file"],
);

/** Whether a "finish" message came, kept up to date by a handler. */
function finished(c: Context): { done: boolean } {
  const s = { done: false };
  c.handle("finish", () => {
    s.done = true;
  });
  return s;
}

eachAdapter("a cancelled run may roll back and still ends cancelled", async (store) => {
  const undone: string[] = [];
  const careful = workflow("careful", async (c: Context) => {
    await c.step("charge", () => "payment", { undo: (v) => undone.push(v) });
    const s = finished(c);
    try {
      await c.waitUntil(() => s.done);
    } catch (e) {
      if (!(e instanceof Cancelled)) throw e;
      await c.rollback("cancelled");
    }
  });
  const sub = await createOn(store);
  await using _ = script(sub, [careful]);
  const run = await sub.start(careful);
  await eventually("the run suspended", async () => (await run.status()) === "suspended");
  await run.cancel("not needed");
  const failed = await run.result({ timeout: LONG }).catch((e) => e);
  assert.ok(failed instanceof RunFailed, String(failed));
  assert.equal(failed.status, "cancelled");
  assert.equal(failed.error.message, "not needed");
  assert.deepEqual(undone, ["payment"]);
});

eachAdapter(
  "a caught c.cancel or rollback ends the run as the code ends it",
  async (store) => {
    const caught = workflow("caught", async (c: Context) => {
      const seen = [];
      try {
        await c.cancel("changed my mind");
      } catch (e) {
        if (!(e instanceof Cancelled)) throw e;
        seen.push(e.message);
      }
      try {
        await c.rollback("not this way");
      } catch (e) {
        if (!(e instanceof RolledBack)) throw e;
        seen.push(e.message);
      }
      return seen;
    });
    const sub = await createOn(store);
    await using _ = script(sub, [caught]);
    const run = await sub.start(caught);
    assert.deepEqual(await run.result({ timeout: LONG }), ["changed my mind", "not this way"]);
    assert.equal(await run.status(), "completed");
  },
  ["memory"],
);

eachAdapter(
  "a saga that sees Cancelled undoes its steps",
  async (store) => {
    const undone: string[] = [];
    const holder = workflow("holder", async (c: Context) => {
      await c.saga(async () => {
        await c.step("reserve", () => "seat", { undo: (v) => undone.push(v) });
        await c.receive("never");
      });
    });
    const sub = await createOn(store);
    await using _ = script(sub, [holder]);
    const run = await sub.start(holder);
    await eventually("the run suspended", async () => (await run.status()) === "suspended");
    await run.cancel("stop");
    const failed = await run.result({ timeout: LONG }).catch((e) => e);
    assert.ok(failed instanceof RunFailed && failed.status === "cancelled", String(failed));
    assert.deepEqual(undone, ["seat"]);
  },
  ["memory", "file"],
);

eachAdapter("a wait already satisfied replays from the history", async (store) => {
  const replays: boolean[] = [];
  const twice = workflow("twice", async (c: Context) => {
    const s = finished(c);
    const first = await c.waitUntil(() => s.done, { timeout: milliseconds(5000) });
    replays.push(first);
    await c.sleep(milliseconds(100));
    const late = await c.waitUntil(() => false, { timeout: milliseconds(100) });
    return [first, late];
  });
  const sub = await createOn(store);
  await using _ = script(sub, [twice]);
  const run = await sub.start(twice);
  await run.send("finish");
  assert.deepEqual(await run.result({ timeout: LONG }), [true, false]);
  assert.ok(replays.length >= 2, `replayed: ${replays}`);
  assert.ok(replays.every((r) => r));
});

eachAdapter("messages not consumed yet cross a compression", async (store) => {
  const looping = workflow("looping", async (c: Context) => {
    const s = { seen: [] as string[] };
    for await (const _ of c.iterate(s)) {
      const note = await c.receive<string>("note");
      s.seen.push(note);
      if (s.seen.length === 3) break;
    }
    return s.seen;
  });
  const sub = await createOn(store);
  const run = await sub.start(looping);
  for (const note of ["a", "b", "c"]) await run.send("note", note);
  await using _ = script(sub, [looping], { continueAsNewAfter: 0 });
  assert.deepEqual(await run.result({ timeout: LONG }), ["a", "b", "c"]);
});

eachAdapter(
  "control flow is told apart",
  async (store) => {
    const quitting = workflow("quitting", async (c: Context) => {
      try {
        await c.cancel("bye");
      } catch (e) {
        if (isControl(e)) throw e;
      }
      return "swallowed";
    });
    const sub = await createOn(store);
    await using _ = script(sub, [quitting]);
    const failed = await (await sub.start(quitting)).result({ timeout: LONG }).catch((e) => e);
    assert.ok(failed instanceof RunFailed && failed.status === "cancelled", String(failed));
  },
  ["memory"],
);
