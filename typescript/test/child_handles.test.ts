// `c.child`: a run gets the handle of a child that an earlier run of its chain started, ported
// from the Python tests under the same names.
import assert from "node:assert/strict";
import { test } from "node:test";
import * as s from "../src/mod.ts";
import { withEnv } from "./testing_helpers.ts";

// Every loop below is compressed at each of its turns.
const everyTurn = { preset: "script", continueAsNewAfter: 0 } as const;

const waiter = s.workflow("waiter", async (c) => await c.receive<string>("go"));

const awaits = s.workflow("awaits", async (c) => {
  for await (const state of c.iterate({ turn: 0, child: "" })) {
    state.turn += 1;
    if (state.turn === 1) state.child = (await c.start(waiter)).chain;
    if (state.turn === 3) {
      const child = await c.child<string>(state.child);
      const before = child.done;
      await c.waitUntil(() => child.done);
      return [before, await child.result(), await child.result()];
    }
  }
  throw new Error("the loop ended");
});

test(
  "a later run awaits a child of an earlier one",
  withEnv(async (env) => {
    await using _worker = env.worker([awaits, waiter], everyTurn);
    const run = await env.start(awaits, undefined, { id: "r" });
    await env.settle();
    assert.equal(await run.status(), "suspended");
    for await (const child of env.runs(waiter))
      await env.run(waiter, child.chain).send("go", "found");
    // § one zesc0qve3@cxgxb
    assert.deepEqual(await run.result(), [false, "found", "found"]);
  }),
);

const cancels = s.workflow("cancels", async (c) => {
  for await (const state of c.iterate({ turn: 0, child: "" })) {
    state.turn += 1;
    if (state.turn === 1) {
      state.child = (await c.start(waiter)).chain;
      continue;
    }
    const child = await c.child(state.child);
    await child.cancel("no longer needed");
    try {
      await child.result();
    } catch (e) {
      if (e instanceof s.RunFailed) return [e.status, e.error.message];
      throw e;
    }
  }
  throw new Error("the child was not cancelled");
});

test(
  "a later run cancels a child of an earlier one",
  withEnv(async (env) => {
    await using _worker = env.worker([cancels, waiter], everyTurn);
    const run = await env.start(cancels);
    // § one zesc0qve3@fx5tr
    assert.deepEqual(await run.result(), ["cancelled", "no longer needed"]);
  }),
);

const quick = s.workflow("quick", async (_c, { n }: { n: number }) => {
  if (n < 0) throw new s.Fail("Negative", `${n} is negative`);
  return n;
});

const reads = s.workflow("reads", async (c) => {
  for await (const state of c.iterate({ turn: 0, ended: "", failed: "" })) {
    state.turn += 1;
    if (state.turn === 1) {
      const [ended, failed] = [await c.start(quick, { n: 7 }), await c.start(quick, { n: -7 })];
      // Their ends are consumed here, by the run that started them.
      await c.waitUntil(() => ended.done && failed.done);
      [state.ended, state.failed] = [ended.chain, failed.chain];
    }
    if (state.turn === 3) {
      const ended = await c.child<number>(state.ended);
      const failed = await c.child<number>(state.failed);
      const done = [ended.done, failed.done];
      await c.receive("go");
      try {
        await failed.result();
      } catch (e) {
        if (e instanceof s.RunFailed) return [done, await ended.result(), e.error.type];
        throw e;
      }
    }
  }
  throw new Error("the loop ended");
});

test(
  "a later run reads the end that an earlier one consumed",
  withEnv(async (env) => {
    await using _worker = env.worker([reads, quick], everyTurn);
    const run = await env.start(reads, undefined, { id: "r" });
    await env.settle();
    const kinds = (await run.history()).map((e) => e.kind);
    // One read each, recorded, so that the replay after the message reads none.
    // § one zesc0qve3.b@ee31q
    assert.deepEqual(kinds, ["watched", "watched"]);
    await run.send("go");
    assert.deepEqual(await run.result(), [[true, true], 7, "Negative"]);
  }),
);

/** Its first run ends with a message consumed that nothing read. */
const later = s.workflow("later", async (c, { turn }: { turn: number }): Promise<string> => {
  if (turn === 0) {
    await c.receive("go");
    await c.continueAsNew({ turn: 1 });
  }
  return await c.receive<string>("word", { timeout: s.minutes(1) });
});

test(
  "a message no run read goes to the next",
  withEnv(async (env) => {
    const run = await env.start(later, { turn: 0 });
    await run.send("word", "kept");
    await run.send("go", null);
    await using _worker = env.worker([later], { preset: "script" });
    await env.settle();
    // § one er426j04s.b@msbt7
    assert.equal(await run.result(), "kept");
  }),
);

const asks = s.workflow("asks", async (c, { chain }: { chain: string }) => {
  try {
    await c.child(chain);
  } catch (e) {
    if (e instanceof s.RunNotFound) return e.message;
    throw e;
  }
  throw new Error("a handle on no child of the run");
});

test(
  "a chain that is no child has no handle",
  withEnv(async (env) => {
    await using _worker = env.worker([asks, waiter], { preset: "script" });
    await env.start(waiter, undefined, { id: "stranger" });
    await env.settle();
    for (const chain of ["stranger", "nobody"]) {
      const run = await env.start(asks, { chain });
      // § one zesc0qve3.a@pw9db
      assert.ok((await run.result()).includes(chain));
    }
    await env.run(waiter, "stranger").send("go", "on");
    await env.settle();
  }),
);

/** Its last run asks twice at once for a child whose end the first consumed. */
const twice = s.workflow(
  "twice",
  async (c, { turn, chain }: { turn: number; chain: string }): Promise<unknown[]> => {
    if (turn === 0) {
      const child = await c.start(quick, { n: 7 });
      await child.result();
      await c.continueAsNew({ turn: 1, chain: child.chain });
    }
    const ask = () =>
      c.result("nobody").then(
        () => false,
        (e: unknown) => {
          if (s.isControl(e)) throw e;
          return e instanceof s.RunNotFound;
        },
      );
    const [one, two, a, b] = await Promise.all([
      c.child<number>(chain),
      c.child<number>(chain),
      ask(),
      ask(),
    ]);
    const go = await c.receive<string>("go");
    return [await one.result(), await two.result(), a && b, go];
  },
);

test(
  "two calls at once for one chain are replayed alike",
  withEnv(async (env) => {
    await using _worker = env.worker([twice, quick], { preset: "script" });
    const run = await env.start(twice, { turn: 0, chain: "" });
    await env.settle();
    await run.send("go", "on");
    await env.settle();
    assert.deepEqual(await run.result({ raiseOnBlock: true }), [7, 7, true, "on"]);
  }),
);
