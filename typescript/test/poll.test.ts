// `c.poll`: a step tried again until it returns a value or its timeout passes, whose answer alone
// is recorded, ported from the Python tests under the same names.
import assert from "node:assert/strict";
import { test } from "node:test";
import * as s from "../src/mod.ts";
import { blockedIn, withEnv } from "./testing_helpers.ts";

let pokes = 0;
const service = { preset: "service" } as const;

/** Clears the pokes, then runs `fn` in a fresh environment at `T0`. */
function polled(fn: (env: s.testing.Env) => Promise<void>): () => Promise<void> {
  return withEnv(async (env) => {
    pokes = 0;
    await fn(env);
  });
}

const poller = s.workflow(
  "poller",
  async (c, input: { n: number; every: number; timeout: number }) => {
    const check = () => {
      pokes += 1;
      return pokes >= input.n ? "ready" : null;
    };
    const every = s.minutes(input.every);
    return await c.poll("check", check, { every, timeout: s.minutes(input.timeout) });
  },
);

test(
  "poll returns the first value that is not null",
  polled(async (env) => {
    await using _worker = env.worker([poller], service);
    const run = await env.start(poller, { n: 3, every: 1, timeout: 10 });
    await env.advance(s.minutes(2));
    assert.equal(await run.result(), "ready");
    assert.equal(pokes, 3);
    const events = (await run.history()).filter((e) => e.data.name === "check");
    assert.deepEqual(
      events.map((e) => [e.kind, e.data.occurrence]),
      [
        ["poll", 0],
        ["step", 0],
      ],
    );
  }),
);

test(
  "an empty try leaves no trace",
  polled(async (env) => {
    await using _worker = env.worker([poller], service);
    const run = await env.start(poller, { n: 1000, every: 1, timeout: 10_000 });
    await env.advance(s.minutes(1));
    const before = await run.history();
    const seen = await run.changes();
    await env.advance(s.minutes(500));
    assert.equal(pokes, 502);
    assert.deepEqual(await run.history(), before);
    assert.deepEqual((await run.changes(seen.cursor)).items, []);
  }),
);

test(
  "a poll ends when its first call said, whatever worker goes on",
  polled(async (env) => {
    const run = await env.start(poller, { n: 100, every: 3, timeout: 10 });
    {
      await using _worker = env.worker([poller], service);
      await env.advance(s.minutes(4));
    }
    await using _worker = env.worker([poller], service);
    await env.advance(s.minutes(5));
    assert.equal(await run.status(), "suspended");
    await env.advance(s.minutes(1));
    assert.equal(await run.result(), null);
    assert.equal(pokes, 5);
  }),
);

const taken: number[] = [];

/** Goes on only for an answer or a message, as an actor that waits for its pipeline. */
const actor = s.workflow("actor", async (c, input: { state: number[] }): Promise<number[]> => {
  const check = () => {
    pokes += 1;
    return pokes >= 30 ? "ready" : null;
  };
  const answer = c.poll("check", check, { every: s.minutes(1), timeout: s.hours(2) });
  const n = await Promise.race([answer.then(() => null), c.receive<number>("event")]);
  if (n === null) return input.state;
  await c.step("take", () => {
    taken.push(n);
  });
  return await c.continueAsNew({ state: [...input.state, n] });
});

test(
  "a message between two tries is taken once",
  polled(async (env) => {
    taken.length = 0;
    await using _worker = env.worker([actor], service);
    const run = await env.start(actor, { state: [] });
    for (const n of [0, 1, 2, 3]) {
      await env.advance(s.seconds(150));
      await run.send("event", n);
    }
    await env.advance(s.hours(1));
    assert.deepEqual(await run.result(), [0, 1, 2, 3]);
    assert.deepEqual(taken, [0, 1, 2, 3]);
  }),
);

test(
  "a cancel ends a poll between two tries",
  polled(async (env) => {
    await using _worker = env.worker([poller], service);
    const run = await env.start(poller, { n: 100, every: 1, timeout: 60 });
    await env.advance(s.seconds(150));
    await run.cancel("enough");
    await assert.rejects(run.result(), /enough/);
    await env.advance(s.hours(2));
    assert.equal(pokes, 3);
  }),
);

/** Races a poll with a sleep of 150 s in a loop, each poll that lost given up when `stop` says so. */
const loser = s.workflow("loser", async (c, input: { stop: boolean }): Promise<string> => {
  const check = () => {
    pokes += 1;
    return null;
  };
  let reason = "";
  for (let i = 0; i < 3; i++) {
    const lost = new AbortController();
    const options = { every: s.minutes(1), timeout: s.hours(9), signal: lost.signal };
    const answer = c.poll("check", check, options);
    await Promise.race([answer, c.sleep(s.seconds(150))]);
    if (input.stop) {
      lost.abort(new Error("lost"));
      reason = await answer.then(
        () => "answered",
        (e) => e.message,
      );
    }
  }
  await c.sleep(s.hours(1));
  return reason;
});

test(
  "a poll given up tries no more",
  polled(async (env) => {
    await using _worker = env.worker([loser], service);
    const run = await env.start(loser, { stop: true });
    await env.advance(s.hours(2));
    assert.equal(await run.result(), "lost");
    assert.equal(pokes, 9);
    // Without its signal, each goes on until the run ends.
    pokes = 0;
    const going = await env.start(loser, { stop: false });
    await env.advance(s.hours(2));
    await going.result();
    assert.ok(pokes > 180, `${pokes}`);
  }),
);

test(
  "a signal aborted before the poll makes no try",
  polled(async (env) => {
    const early = s.workflow("early", async (c) => {
      const signal = AbortSignal.abort(new Error("too late"));
      const options = { every: s.minutes(1), timeout: s.hours(1), signal };
      return await c.poll("check", () => "tried", options).catch((e) => e.message);
    });
    await using _worker = env.worker([early], service);
    const run = await env.start(early);
    assert.equal(await run.result(), "too late");
    assert.deepEqual(
      (await run.history()).map((e) => e.kind),
      ["completed"],
    );
  }),
);

/** What a host made of `c.poll` when each try was recorded, under the name of `poller`. */
const before = s.workflow(
  "poller",
  async (c, input: { n: number; every: number; timeout: number }) => {
    const check = () => {
      pokes += 1;
      return pokes >= input.n ? "ready" : null;
    };
    const deadline = (await c.now()).getTime() + s.minutes(input.timeout).ms;
    for (;;) {
      const value = await c.step("check", check);
      const left = deadline - (await c.now()).getTime();
      if (value !== null || left <= 0) return value;
      await c.sleep(s.minutes(input.every));
    }
  },
);

test(
  "a poll recorded before ends as it began",
  polled(async (env) => {
    const run = await env.start(before, { n: 5, every: 1, timeout: 10 });
    {
      await using _worker = env.worker([before], service);
      await env.advance(s.seconds(150));
    }
    await using _worker = env.worker([poller], service);
    await env.advance(s.minutes(2));
    assert.equal(await run.result(), "ready");
    assert.equal(pokes, 5);
    const events = (await run.history()).filter((e) => e.data.name === "check");
    assert.deepEqual(
      events.map((e) => `${e.kind} ${e.data.occurrence}`),
      ["step 0", "step 1", "step 2", "step 3", "step 4"],
    );
  }),
);

test(
  "poll returns undefined once its timeout passed",
  polled(async (env) => {
    await using _worker = env.worker([poller], service);
    const run = await env.start(poller, { n: 100, every: 3, timeout: 10 });
    await env.advance(s.minutes(9));
    assert.equal(pokes, 4);
    await env.advance(s.minutes(1));
    // A workflow's `undefined` is recorded as JSON's `null`.
    assert.equal(await run.result(), null);
    // At 0, 3, 6 and 9 minutes, and at 10, the sleep bounded by the time left.
    assert.equal(pokes, 5);
  }),
);

test(
  "a recorded poke never runs again",
  polled(async (env) => {
    await using _worker = env.worker([poller], { ...service, continueAsNewAfter: 0 });
    const run = await env.start(poller, { n: 2, every: 1, timeout: 10 });
    await env.advance(s.minutes(1));
    assert.equal(await run.result(), "ready");
    assert.equal(pokes, 2);
  }),
);

const flaky = s.workflow("flaky", async (c) => {
  const check = () => {
    pokes += 1;
    if (pokes === 1) throw new Error("provider down");
    return pokes;
  };
  const retry = { maxAttempts: 2, initial: s.seconds(1), max: s.seconds(1), multiplier: 1 };
  return await c.poll("check", check, { every: s.minutes(1), timeout: s.minutes(5), retry });
});

test(
  "each poke retries as its step says",
  polled(async (env) => {
    await using _worker = env.worker([flaky], service);
    const run = await env.start(flaky);
    await env.advance(s.seconds(1));
    assert.equal(await run.result(), 2);
    const events = (await run.history()).filter((e) => e.data.name === "check");
    assert.deepEqual(
      events.map((e) => e.kind),
      ["poll", "step_retry", "step"],
    );
  }),
);

for (const [every, timeout, message] of [
  [0, 10, /every is a positive Duration/],
  // A Duration is never negative: building one fails before `poll` sees it.
  [1, -1, /not negative/],
] as const) {
  test(
    `poll checks every and timeout [${every} ${timeout}]`,
    polled(async (env) => {
      await using _worker = env.worker([poller], service);
      const run = await env.start(poller, { n: 1, every, timeout });
      const error = await blockedIn(env, poller, run);
      assert.equal(error.type, "InvalidArgument");
      assert.match(error.message, message);
    }),
  );
}
