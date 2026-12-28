// Branches that end, or go on, while others do, and what the core refuses of a run, which no try mends.
// The ports of `python/tests/test_races.py` that a promise can write.
import assert from "node:assert/strict";
import { test } from "node:test";
import * as s from "../src/mod.ts";
import { withEnv } from "./testing_helpers.ts";

test(
  "a receive that lost a race is raced again",
  withEnv(async (env) => {
    const ticking = s.workflow("ticking", async (c, { jobs }: { jobs: number }) => {
      const taken: string[] = [];
      let ticks = 0;
      let job = c.receive<string>("job");
      while (taken.length < jobs && ticks < 9) {
        const got = await Promise.race([job, c.sleep(s.seconds(1)).then(() => undefined)]);
        if (got === undefined) {
          ticks += 1;
          continue;
        }
        taken.push(got);
        if (taken.length < jobs) job = c.receive("job");
      }
      return taken;
    });
    await using _ = env.worker([ticking], { preset: "service" });
    const run = await env.start(ticking, { jobs: 3 });
    await env.advance(s.seconds(2.5));
    await run.send("job", "first");
    await env.settle();
    await env.advance(s.seconds(1.5));
    await run.send("job", "second");
    await run.send("job", "third");
    await env.advance(s.seconds(9));
    assert.deepEqual(await run.result(), ["first", "second", "third"]);
  }),
);

test(
  "a saga goes on after the one around it failed",
  withEnv(async (env) => {
    const ran: string[] = [];
    const did = (c: s.Context, name: string) =>
      c.step(name, () => void ran.push(name), { undo: () => void ran.push(`undo ${name}`) });
    const nested = s.workflow("nested", async (c) => {
      let going: Promise<void> | undefined;
      try {
        await c.saga(async () => {
          await did(c, "outer");
          going = c.saga(async () => {
            await did(c, "early");
            await c.sleep(s.minutes(1));
            await did(c, "late");
          });
          const fails = c.sleep(s.seconds(1)).then(() => {
            throw new s.Fail("Full", "no room");
          });
          await Promise.all([going, fails]);
        });
      } catch (e) {
        if (!(e instanceof s.Fail)) throw e;
      }
      await going;
      return "recovered";
    });
    await using _ = env.worker([nested], { preset: "service" });
    const run = await env.start(nested, undefined);
    await env.advance(s.minutes(2));
    assert.equal(await run.result(), "recovered");
    // § one ctp0q370t.d@01y8z
    assert.deepEqual(ran, ["outer", "early", "undo early", "undo outer", "late"]);
  }),
);

test(
  "a time before 1970 has passed",
  withEnv(async (env) => {
    const early = s.workflow("early", async (c) => {
      await c.sleepUntil(new Date("1969-07-20T00:00:00Z"));
      return "awake";
    });
    await using _ = env.worker([early], { preset: "script" });
    const run = await env.start(early, undefined);
    await env.settle();
    assert.equal(await run.result(), "awake");
  }),
);

test(
  "a run failed under the name of a step's failure is read",
  withEnv(async (env) => {
    const failing = s.workflow("failing", async () => {
      throw new s.Fail("StepFailed", "by hand");
    });
    const awaiting = s.workflow("awaiting", async (c) => {
      const child = await c.start(failing, undefined);
      try {
        await child.result();
      } catch (e) {
        if (!(e instanceof s.RunFailed)) throw e;
        return `${e.error.type}: ${e.error.message}, ${e.cause}`;
      }
      return "no failure";
    });
    await using _ = env.worker([failing, awaiting], { preset: "script" });
    const parent = await env.start(awaiting, undefined);
    await env.settle();
    assert.equal(await parent.result(), "StepFailed: by hand, undefined");
  }),
);
