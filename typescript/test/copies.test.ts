// `run.changes`, `run.snapshot`, `sub.import` and `worker.settle`: a chain followed from outside,
// copied to another namespace in the middle of its work, and advanced in one call, ported from the
// Python tests under the same names.
import assert from "node:assert/strict";
import { test } from "node:test";
import * as s from "../src/mod.ts";
import type { Env } from "../src/testing/env.ts";
import { T0, withEnv } from "./testing_helpers.ts";

const scout = s.workflow("scout", async (c, _input: { ask: string }) => {
  return await c.receive<string>("answer");
});

const look = s.step("look", (turn: number) => `seen ${turn}`);

interface State {
  turn: number;
  notes: string[];
}

const search = s.workflow("search", async (c, { turns }: { turns: number }) => {
  for await (const state of c.iterate<State>({ turn: 0, notes: [] })) {
    state.turn += 1;
    const seen = await look(state.turn);
    const child = await c.start(scout, { ask: seen }, { id: `${c.chain}.${state.turn}` });
    await c.sleep(s.minutes(5));
    state.notes.push(`${seen}, ${await child.result()}, ${await c.receive("word")}`);
    c.publish("notes", state.notes);
    if (state.turn === turns) return state.notes;
  }
  throw new Error("the loop ended");
});

const expected = ["seen 1, found 1, word 1", "seen 2, found 2, word 2"];

/** Both workflows, the loop compressed at each of its turns. */
function serve(env: Env): s.Worker {
  return env.worker([search, scout], { preset: "script", continueAsNewAfter: 0 });
}

async function turn(env: Env, n: number): Promise<void> {
  await env.run(scout, `r.${n}`).send("answer", `found ${n}`);
  await env.run(search, "r").send("word", `word ${n}`);
  await env.advance(s.minutes(5));
}

test(
  "changes follow a chain through its compressions",
  withEnv(async (env) => {
    await using _worker = serve(env);
    const run = await env.start(search, { turns: 2 }, { id: "r" });
    await env.settle();
    const first = await run.changes();
    // § jgb487yzp@kb7m4
    assert.equal(first.gap, undefined);
    assert.deepEqual(
      first.items.map((item) => item.kind),
      ["step", "child", "timer"],
    );
    const none = { items: [], cursor: first.cursor, gap: undefined };
    assert.deepEqual(await run.changes(first.cursor), none);
    await turn(env, 1);
    await turn(env, 2);
    assert.deepEqual(await run.result(), expected);
    const rest = await run.changes(first.cursor);
    const whole = await run.changes();
    assert.deepEqual([...first.items, ...rest.items], whole.items);
    assert.deepEqual(
      whole.items.filter((e) => e.run !== "r"),
      await run.history(),
    );
    // § end jgb487yzp
    // A reset gives the history it replays in place of the run's before.
    await run.retry({ keep: 2 });
    const [rewound] = (await run.changes(rest.cursor)).items;
    // § jgb487yzp.b@9zh3n
    assert.ok(rewound?.kind === "rewound" && "history" in rewound);
    assert.deepEqual(rewound.history, (await run.history()).slice(0, 2));
    // § end jgb487yzp.b
    for (const cursor of ["other:1", "nothing"]) {
      // § one jgb487yzp.a@x1smd
      await assert.rejects(run.changes(cursor), s.InvalidArgument);
    }
    await assert.rejects(env.run(search, "nobody").changes(), s.RunNotFound);
  }),
);

test("a run copied in the middle of its work goes on in another namespace", async () => {
  await using there = await s.testing.Env.open({ now: T0 });
  await using _there = serve(there);
  await there.start(search, { turns: 2 }, { id: "r" });
  await there.settle();
  await turn(there, 1);
  await there.run(search, "r").send("word", "word 2");
  await there.settle();
  const snapshot = await there.run(search, "r").snapshot();
  await using here = await s.testing.Env.open({ now: there.now });
  await using _here = serve(here);
  // § r65wf3qc1@y0883
  assert.equal(await here.import(snapshot), "created");
  await turn(here, 2);
  assert.deepEqual(await here.run(search, "r").result(), expected);
  // § end r65wf3qc1
  const end = await here.run(search, "r").snapshot();
  // Where it came from has not gone on by itself: it takes the copy that has.
  assert.equal(await there.import(end), "continued");
  assert.equal(await there.import(end), "unchanged");
  assert.deepEqual(await there.run(search, "r").result(), expected);
});

/** The answer of the child whose end the event is. */
function answered(event: { data: Record<string, unknown> } | undefined): unknown {
  return (event?.data.ended as { value: unknown } | undefined)?.value;
}

test("a snapshot is refused where another history is", async () => {
  await using there = await s.testing.Env.open({ now: T0 });
  await using _there = serve(there);
  await there.start(search, { turns: 1 }, { id: "r" });
  await there.settle();
  const snapshot = await there.run(search, "r").snapshot();
  await using here = await s.testing.Env.open({ now: T0 });
  await using _here = serve(here);
  await here.import(snapshot);
  for (const [env, answer] of [
    [here, "here"],
    [there, "there"],
  ] as const) {
    await env.run(scout, "r.1").send("answer", answer);
    await env.settle();
  }
  const theirs = await there.run(search, "r").snapshot();
  const refused = await here.import(theirs).then(
    () => undefined,
    (e: unknown) => e,
  );
  // § j7fdqke17@rfnpf
  assert.ok(refused instanceof s.ImportRefused);
  const { chain, run, event, held, given } = refused.apart;
  assert.deepEqual([chain, run], ["r", "r"]);
  const history = await here.run(search, "r").history();
  assert.ok(event !== undefined);
  assert.deepEqual(held, { kind: history[event]?.kind, data: history[event]?.data });
  assert.equal(answered(held), "here");
  assert.equal(answered(given), "there");
  assert.match(refused.message, /here.*there/);
  assert.deepEqual(await here.run(search, "r").history(), history);
  // § end j7fdqke17
  const edited = theirs.replace('"there"', '"where"');
  // § one j7fdqke17.a@4vve7
  await assert.rejects(
    here.import(edited),
    (e) => e instanceof s.InvalidArgument && e.message.includes("not as it was taken"),
  );
});

test("an import keeps the messages the copy it replaces has not read", async () => {
  await using there = await s.testing.Env.open({ now: T0 });
  await using _there = serve(there);
  const run = await there.start(search, { turns: 1 }, { id: "r" });
  await there.settle();
  await using here = await s.testing.Env.open({ now: T0 });
  await here.import(await run.snapshot());
  await here.run(search, "r").send("word", "word 1");
  await there.run(scout, "r.1").send("answer", "found 1");
  await there.settle();
  assert.equal(await here.import(await run.snapshot()), "continued");
  await using _here = serve(here);
  // § j7fdqke17.b@q8c81
  await here.advance(s.minutes(5));
  assert.deepEqual(await here.run(search, "r").result(), expected.slice(0, 1));
  // § end j7fdqke17.b
  // § one j7fdqke17.f@x536a
  assert.equal(await here.run(scout, "r.1").status(), "cancelled");
});

const counter = s.workflow("counter", async (c, { left }: { left: number }): Promise<void> => {
  await c.sleep(s.days(1));
  if (left > 0) await c.continueAsNew({ left: left - 1 });
});

test(
  "changes say which runs are past their retention",
  withEnv(async (env) => {
    await using _worker = env.worker([counter], { preset: "script", retention: 1 });
    const run = await env.start(counter, { left: 6 }, { id: "n" });
    await env.settle();
    const first = await run.changes();
    await env.advance(s.days(5));
    const rest = await run.changes(first.cursor);
    // § jgb487yzp.c@v5dph
    assert.equal(rest.gap?.after, "n");
    const [oldest] = rest.items;
    assert.ok(oldest !== undefined && "run" in oldest);
    assert.deepEqual([oldest.run, oldest.kind], [rest.gap?.before, "timer"]);
    const whole = await run.changes();
    assert.deepEqual([whole.items, whole.gap?.after], [rest.items, undefined]);
    // § end jgb487yzp.c
    await run.cancel("done");
    await env.settle();
  }),
);

const tree: s.Workflow<{ depth: number }, number> = s.workflow(
  "tree",
  async (c, { depth }: { depth: number }): Promise<number> => {
    if (depth === 0) return await c.receive<number>("go");
    const children = [];
    for (let i = 0; i < 2; i++) children.push(await c.start(tree, { depth: depth - 1 }));
    let sum = 0;
    for (const child of children) sum += await child.result();
    return sum;
  },
);

test(
  "a worker settles every run its work starts",
  withEnv(async (env) => {
    const run = await env.start(tree, { depth: 3 });
    // One run at a time, so that each child is served after its parent let its place go.
    const settled = await env.worker([tree], { preset: "script", concurrency: 1 }).settle();
    // § m2284agp0.a@1vs7k
    assert.deepEqual(settled, { held: [] });
    const waiting = [];
    for await (const info of env.runs(tree)) waiting.push(info.waitingOn);
    assert.deepEqual(waiting, Array(15).fill("message"));
    // § end m2284agp0.a
    await run.cancel("done");
    await env.worker([tree], { preset: "script" }).settle();
  }),
);

test(
  "a worker that settles says what another one holds",
  withEnv(async (env) => {
    const held = env.hold("look");
    const crashed = env.worker([search, scout], { preset: "script" });
    const run = await env.start(search, { turns: 1 }, { id: "r" });
    await env.settle();
    assert.equal(held.held, 1);
    const holder = await run.holder();
    crashed.crash();
    held.release();
    const settled = await env.worker([search, scout], { preset: "script" }).settle();
    const [left] = settled.held;
    assert.ok(settled.held.length === 1 && left !== undefined);
    assert.deepEqual([left.chain, left.worker], ["r", holder]);
    // § one r65wf3qc1.a@rbbck
    await assert.rejects(run.snapshot(), (e) => e instanceof s.NotAtRest && e.chain === "r");
    await env.advance(s.milliseconds(left.until.getTime() - env.now.getTime() + 1));
    const after = await env.worker([search, scout], { preset: "script" }).settle();
    assert.deepEqual(after, { held: [] });
    assert.equal(await run.holder(), undefined);
    await run.cancel("done");
    await env.worker([search, scout], { preset: "script" }).settle();
  }),
);

test(
  "a worker that settles names the runs held now",
  withEnv(async (env) => {
    const held = env.hold("look");
    await using _holder = env.worker([search, scout], { preset: "script" });
    const run = await env.start(search, { turns: 1 }, { id: "r" });
    await env.settle();
    const other = env.worker([search, scout], { preset: "script" });
    await env.settle();
    // It saw the run held, and has let it go since.
    held.release();
    await env.settle();
    assert.deepEqual(await other.settle(), { held: [] });
    await run.cancel("done");
    await env.settle();
  }),
);

test("an end brought back is told where it is imported", async () => {
  await using here = await s.testing.Env.open({ now: T0 });
  await using _here = serve(here);
  const run = await here.start(search, { turns: 1 }, { id: "r" });
  await here.settle();
  const lent = await here.run(scout, "r.1").snapshot();
  await using there = await s.testing.Env.open({ now: T0 });
  await using _there = serve(there);
  assert.equal(await there.import(lent), "created");
  await there.run(scout, "r.1").send("answer", "found 1");
  await there.settle();
  const back = await there.run(scout, "r.1").snapshot();
  assert.equal(await here.import(back), "continued");
  await run.send("word", "word 1");
  await here.advance(s.minutes(5));
  // § one j7fdqke17.e@tjn81
  assert.deepEqual(await run.result(), expected.slice(0, 1));
});

test("a copy that a worker holds is not replaced", async () => {
  await using there = await s.testing.Env.open({ now: T0 });
  await using _there = serve(there);
  const first = await there.start(search, { turns: 1 }, { id: "r" });
  await there.settle();
  const text = await first.snapshot();
  await using env = await s.testing.Env.open({ now: T0 });
  const held = env.hold("look");
  await using _worker = serve(env);
  const run = await env.start(search, { turns: 1 }, { id: "r" });
  await env.settle();
  // § one j7fdqke17.d@adrbs
  await assert.rejects(env.import(text), (e) => e instanceof s.NotAtRest && e.chain === "r");
  held.release();
  await env.settle();
  await run.cancel("done");
  await env.settle();
});

test(
  "lifetime caps a durable receive at its absolute deadline",
  withEnv(async (env) => {
    assert.throws(() => s.projection<number>("."), s.InvalidArgument);
    const stage = s.projection<number>("stage");
    const policy = s.Lifetime.standard;
    const review = s.workflow(
      "review",
      async (c, _: Record<string, never>) => {
        stage.publish(c, 42);
        try {
          return await policy.receive<string>(
            c,
            "answer",
            new Date((await c.now()).getTime() + 60000),
          );
        } catch (error) {
          if (error instanceof s.WaitTimeout) return "expired";
          throw error;
        }
      },
      { retention: policy.retention ?? undefined },
    );
    await using _worker = env.worker([review], { preset: "script" });
    const run = await env.start(review, {});
    await env.settle();
    const first = await run.changes();
    await env.advance(s.minutes(1));
    assert.equal(await run.result(), "expired");
    assert.equal(await stage.read(run), 42);
    const rest = await run.changes(first.cursor);
    const stream = run.watch(first.cursor);
    assert.deepEqual((await stream.next()).value, rest);
    await stream.return(undefined);
    const stop = new AbortController();
    const waiting = run.watch(rest.cursor, { signal: stop.signal }).next();
    stop.abort();
    assert.equal((await waiting).done, true);
  }),
);
