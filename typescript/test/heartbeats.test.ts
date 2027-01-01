// Heartbeats of step attempts (I-6): an attempt silent past its heartbeat timeout fails with a
// retryable `StepTimeout`, one that beats goes on. The ports of `rust/tests/heartbeats.rs`.
import assert from "node:assert/strict";
import { test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { RealClock } from "../src/clock.ts";
import { MAX_TIMER_MS } from "../src/durations.ts";
import * as s from "../src/mod.ts";
import {
  Abandoned,
  type Context,
  type Duration,
  heartbeat,
  milliseconds,
  minutes,
  NotInWorkflow,
  RunFailed,
  StepFailed,
  Substantial,
  seconds,
  UndoFailed,
  workflow,
} from "../src/mod.ts";
import { attempt } from "../src/step.ts";
import { eventually, LONG, script, token } from "./helpers.ts";
import { T0 } from "./testing_helpers.ts";

const BEAT = milliseconds(150);

test("an attempt cannot outrun its timer by keeping the event loop busy", async (t) => {
  const clock = new RealClock();
  let now = 0;
  t.mock.method(clock, "elapsed", () => now);
  for (const beats of [false, true]) {
    const body = () => {
      now += 15;
      if (beats) heartbeat();
      return "late";
    };
    const { outcome } = await attempt(
      clock,
      "work",
      body,
      "key",
      beats ? 100 : 10,
      new AbortController().signal,
      beats ? 10 : undefined,
    );
    assert.equal(outcome.outcome.case, "error");
    assert.equal(outcome.outcome.value.type, "StepTimeout");
    assert.equal(outcome.outcome.value.retryable, true);
    assert.equal(
      outcome.outcome.value.message,
      beats ? "no heartbeat within 10 ms" : "attempt past 10 ms",
    );
  }
});

test("an attempt and a heartbeat longer than one Node timer expire at their deadlines", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  const timers = t.mock.method(globalThis, "setTimeout");
  const clock = new RealClock();
  let now = 0;
  t.mock.method(clock, "elapsed", () => now);
  const tick = (ms: number) => {
    now += ms;
    t.mock.timers.tick(ms);
  };
  for (const beats of [false, true]) {
    const long = MAX_TIMER_MS + 10;
    const heartbeat = beats ? { timeoutMs: long, last: now } : undefined;
    let signal: AbortSignal | undefined;
    const result = clock.attempt(
      "work",
      "key",
      (s) => {
        signal = s;
        return new Promise(() => {});
      },
      beats ? long * 3 : long,
      new AbortController().signal,
      heartbeat,
    );
    assert.ok(signal);
    tick(MAX_TIMER_MS);
    assert.equal(signal.aborted, false);
    if (heartbeat) heartbeat.last = now;
    tick(9);
    assert.equal(signal.aborted, false);
    if (beats) tick(MAX_TIMER_MS);
    assert.equal(signal.aborted, false);
    tick(1);
    assert.equal(signal.aborted, true);
    assert.equal(await result, beats ? "silent" : undefined);
  }
  for (const { arguments: args } of timers.mock.calls) {
    assert.ok(Number(args[1]) <= MAX_TIMER_MS);
  }
});

/** A step that runs 500 ms, beating every 50 ms when `beats`: "ok", or its cause's type and
 * message. */
async function working(c: Context, name: string, beats: boolean, own?: Duration): Promise<string> {
  const body = async () => {
    for (let i = 0; i < 10; i++) {
      await sleep(50);
      if (beats) heartbeat();
    }
    return null;
  };
  const options = own === undefined ? {} : { heartbeatTimeout: own };
  try {
    await c.step(name, body, { timeout: seconds(5), ...options });
    return "ok";
  } catch (e) {
    if (e instanceof StepFailed) return `${e.cause.type}: ${e.cause.message}`;
    throw e;
  }
}

test("a silent attempt fails and a beating one goes on", async () => {
  const sub = await Substantial.create(`memory://heartbeats-${token()}`);
  const own = workflow("own", async (c: Context) => [
    await working(c, "silent", false, BEAT),
    await working(c, "beating", true, BEAT),
    await working(c, "unset", false),
  ]);
  const inherited = workflow(
    "inherited",
    async (c: Context) => [
      await working(c, "silent", false),
      await working(c, "patient", false, seconds(2)),
    ],
    { heartbeatTimeout: BEAT },
  );
  await using _ = script(sub, [own, inherited]);
  const silent = "StepTimeout: no heartbeat within 150 ms";
  // § vvp37rp40@shs66
  assert.deepEqual(await (await sub.start(own)).result({ timeout: LONG }), [silent, "ok", "ok"]);
  assert.deepEqual(await (await sub.start(inherited)).result({ timeout: LONG }), [silent, "ok"]);
});

test("a silent attempt is retried and an undo has its step's heartbeat", async () => {
  const sub = await Substantial.create(`memory://heartbeats-retried-${token()}`);
  let attempts = 0;
  const retried = workflow("retried", async (c: Context) =>
    c.step(
      "flaky",
      async () => {
        const n = attempts++;
        for (let i = 0; i < 10; i++) {
          await sleep(50);
          if (n > 0) heartbeat();
        }
        return n;
      },
      {
        retry: { maxAttempts: 2, initial: milliseconds(10), max: milliseconds(10), multiplier: 1 },
        heartbeatTimeout: BEAT,
      },
    ),
  );
  const undone = workflow("undone", async (c: Context) => {
    await c.step("charge", () => 1, {
      heartbeatTimeout: BEAT,
      undo: () => sleep(500),
    });
    try {
      await c.rollback("refused");
    } catch (e) {
      if (e instanceof UndoFailed) return `${e.step}: ${e.failure.message}`;
      throw e;
    }
    return "not undone";
  });
  await using _ = script(sub, [retried, undone]);
  assert.equal(await (await sub.start(retried)).result({ timeout: LONG }), 1, "the second beat");
  assert.equal(attempts, 2);
  const ended = (await (await sub.start(undone)).result({ timeout: LONG })) as string;
  // § vvp37rp40.b@wqybh
  assert.ok(ended.startsWith("charge.undo: "), ended);
  assert.ok(ended.includes("no heartbeat within 150 ms"), ended);
});

test("a beating step learns at its next heartbeat that it was abandoned", async () => {
  const sub = await Substantial.create(`memory://heartbeats-abandoned-${token()}`);
  const beats = { timed: 0, cancelled: 0 };
  const raised: { timed?: unknown; cancelled?: unknown } = {};
  /** Beats every 20 ms, past the end of its attempt, until a heartbeat throws. */
  const beating = (name: keyof typeof beats) => async () => {
    for (;;) {
      await sleep(20);
      try {
        heartbeat();
      } catch (e) {
        raised[name] = e;
        throw e;
      }
      beats[name] += 1;
    }
  };
  const timed = workflow("timed", async (c: Context) => {
    try {
      return await c.step("timed", beating("timed"), { timeout: milliseconds(200) });
    } catch (e) {
      if (e instanceof StepFailed) return e.cause.type;
      throw e;
    }
  });
  const cancelled = workflow("cancelled", async (c: Context) =>
    c.step("cancelled", beating("cancelled"), { timeout: minutes(5) }),
  );
  await using _ = script(sub, [timed, cancelled]);
  assert.equal(await (await sub.start(timed)).result({ timeout: LONG }), "StepTimeout");
  await eventually("a heartbeat past the timeout", () => raised.timed !== undefined);
  const run = await sub.start(cancelled);
  await eventually("a few heartbeats", () => beats.cancelled > 2);
  await run.cancel("not needed");
  const failed = await run.result({ timeout: LONG }).catch((e) => e);
  assert.ok(failed instanceof RunFailed && failed.status === "cancelled", String(failed));
  await eventually("a heartbeat past the cancel", () => raised.cancelled !== undefined);
  // § vvp37rp40.c@xadey
  for (const e of [raised.timed, raised.cancelled]) {
    assert.ok(e instanceof Abandoned, String(e));
    assert.equal(e.message, "the step attempt was abandoned");
  }
});

test("a heartbeat outside a step throws", () => {
  // § vvp37rp40.a@j2zv5
  let thrown: unknown;
  try {
    heartbeat();
  } catch (e) {
    thrown = e;
  }
  assert.ok(thrown instanceof NotInWorkflow, String(thrown));
});

test("a held attempt is silent past its heartbeat timeout", async () => {
  await using env = await s.testing.Env.open({ now: T0 });
  let signal: AbortSignal | undefined;
  const held = workflow("held", async (c: Context) => {
    try {
      await c.step(
        "export",
        () => {
          signal = s.stepSignal();
        },
        {
          timeout: s.minutes(10),
          heartbeatTimeout: s.minutes(1),
        },
      );
      return "ok";
    } catch (e) {
      if (e instanceof StepFailed) return e.cause.type;
      throw e;
    }
  });
  await using _ = env.worker([held], { preset: "service" });
  const hold = env.hold("export");
  const run = await env.start(held);
  await env.advance(milliseconds(s.minutes(1).ms - 1));
  assert.equal(hold.held, 1, "still within its heartbeat timeout");
  assert.equal(signal?.aborted, false);
  await env.advance(milliseconds(1));
  assert.equal(hold.held, 0);
  assert.equal(signal?.reason.name, "TimeoutError");
  assert.match(signal?.reason.message, /no heartbeat/);
  assert.equal(await run.result(), "StepTimeout");
  await env.check();
});
