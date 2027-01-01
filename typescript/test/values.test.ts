// The cap on a value's JSON (D1): refused before it reaches the core or the store.
import assert from "node:assert/strict";
import { test } from "node:test";
import { inputObject } from "../src/child.ts";
import { createOn } from "../src/client.ts";
import {
  type Context,
  InvalidArgument,
  milliseconds,
  StepFailed,
  Substantial,
  ValueTooLarge,
  workflow,
} from "../src/mod.ts";
import { encodeMessage, jsonText, MAX_VALUE } from "../src/proto.ts";
import { MemoryStore } from "../src/stores/memory.ts";
import { blockedBy, LONG, Recording, script, token } from "./helpers.ts";

// Its JSON is the string and its two quotes: one byte over the cap.
const over = () => "x".repeat(MAX_VALUE - 1);
const at = () => "x".repeat(MAX_VALUE - 2);

const LIMIT = new RegExp(`is \\d+ bytes of JSON, over the limit of ${MAX_VALUE} bytes$`);

function tooLarge(e: unknown): boolean {
  return e instanceof ValueTooLarge && LIMIT.test(e.message);
}

test("a client refuses a value over the cap before any store operation", async () => {
  const recording = new Recording(new MemoryStore(`values-${token()}`));
  const sub = await createOn(recording);
  const echo = workflow("echo", async (_c: Context, input: { s: string }) => input.s.length);
  const [created, listed] = [recording.created.length, recording.listed.length];
  await assert.rejects(sub.start(echo, { s: over() }), tooLarge);
  const run = sub.run(echo, "r");
  await assert.rejects(run.send("note", over()), tooLarge);
  assert.equal(recording.created.length, created, "nothing was written");
  assert.equal(recording.listed.length, listed, "nothing was listed");
});

test("workflow values over the cap fail, the core never sees them", async () => {
  const sub = await Substantial.create(`memory://values-${token()}`);
  const big = workflow("big-step", async (c: Context) => {
    try {
      await c.step("big", () => over());
    } catch (e) {
      if (e instanceof StepFailed) return [e.cause.type, e.message];
      throw e;
    }
    return "accepted";
  });
  const largest = workflow("largest-step", async (c: Context) => {
    return (await c.step("largest", () => at())).length;
  });
  const result = workflow("big-result", async () => over());
  const published = workflow("big-publish", async (c: Context) => {
    try {
      c.publish("big", over());
    } catch (e) {
      if (tooLarge(e)) return "refused";
      throw e;
    }
    return "accepted";
  });
  const looping = workflow("big-state", async (c: Context) => {
    const s = { big: "" };
    for await (const _ of c.iterate(s)) {
      if (s.big !== "") return "continued";
      s.big = over();
    }
  });
  const served = [big, largest, result, published, looping];
  await using _ = script(sub, served, { continueAsNewAfter: 0 });
  const [cause, message] = (await (await sub.start(big)).result({ timeout: LONG })) as string[];
  assert.equal(cause, "ValueTooLarge");
  assert.match(String(message), /^step big failed after 1 attempt: the step's value is /);
  assert.match(String(message), LIMIT);
  assert.equal(await (await sub.start(largest)).result({ timeout: LONG }), MAX_VALUE - 2);
  // § h8wg39cct.e@c85yr
  const ended = await blockedBy(sub, result, await sub.start(result));
  assert.deepEqual([ended.type, ended.retryable], ["ValueTooLarge", false]);
  // § end h8wg39cct.e
  assert.equal(await (await sub.start(published)).result({ timeout: LONG }), "refused");
  const state = await blockedBy(sub, looping, await sub.start(looping));
  assert.equal(state.type, "ValueTooLarge");
});

// What JSON.stringify would write as another value: a Date through its toJSON, a Map as {},
// undefined dropped from an object or written null in an array, a hole of a sparse array as
// null, a NaN as null.
const NOT_JSON = () => [
  new Date(0),
  { at: new Date(0) },
  new Map([["a", 1]]),
  { x: undefined },
  [1, undefined],
  new Array(2),
  { list: Object.assign([], { 1: "b" }) },
  { x: Number.NaN },
  Object.defineProperty([0], "0", { value: Number.NaN, enumerable: false }),
  Object.defineProperty({}, "toJSON", { value: () => ({ x: Number.NaN }) }),
  Object.defineProperty([0], "0", {
    get() {
      throw Object.create(null);
    },
  }),
  JSON.rawJSON("1e999"),
  JSON.rawJSON('"\\ud800"'),
  { n: 2n ** 53n },
  "cut \ud83d",
  { "\ude00": 1 },
];

test("raw JSON represents a primitive, subject to the same checks", () => {
  const decoder = new TextDecoder();
  for (const text of ["1", "false", "null", '"a"']) {
    const x = JSON.rawJSON(text);
    assert.equal(jsonText({ x }), `{"x":${text}}`);
    assert.equal(decoder.decode(inputObject({ x })), `{"x":${text}}`);
    assert.throws(() => inputObject(x), InvalidArgument);
  }
  assert.equal(decoder.decode(inputObject({ x: JSON.rawJSON("1.0") })), '{"x":1}');
  for (const text of ["1e999", "9007199254740993", "1000000000000000000000", '"\\ud800"']) {
    const x = JSON.rawJSON(text);
    assert.throws(() => inputObject({ x }), InvalidArgument);
    assert.throws(() => encodeMessage(x), InvalidArgument);
  }
});

test("input validation never invokes a serialization hook, even in a diagnostic", () => {
  const cyclic: unknown[] = [];
  cyclic.push(cyclic);
  let calls = 0;
  const custom = Object.assign([], { toJSON: () => ++calls });
  for (const bad of [1n, cyclic, custom]) assert.throws(() => inputObject(bad), InvalidArgument);
  let text: string;
  try {
    Object.defineProperty(Object.prototype, "toJSON", { configurable: true, value: () => ++calls });
    text = new TextDecoder().decode(inputObject(undefined));
  } finally {
    Reflect.deleteProperty(Object.prototype, "toJSON");
  }
  assert.equal(text, "{}");
  assert.equal(calls, 0);
});

test("a raw string is well formed both as written and after parsing", () => {
  const decoder = new TextDecoder("utf-8", { fatal: true });
  for (const text of ['"\ud83d\\ude00"', '"\\ud83d\ude00"']) {
    const x = JSON.rawJSON(text);
    assert.throws(() => encodeMessage(x), InvalidArgument);
    assert.throws(() => inputObject({ x }), InvalidArgument);
  }
  for (const text of ['"😀"', '"\\ud83d\\ude00"']) {
    const x = JSON.rawJSON(text);
    assert.equal(JSON.parse(decoder.decode(encodeMessage(x))), "😀");
    assert.equal(decoder.decode(inputObject({ x })), '{"x":"😀"}');
  }
});

test("hidden properties cannot bypass the checks on JSON values", () => {
  for (const x of [
    Object.defineProperty({}, "hidden", { value: undefined }),
    Object.defineProperty([], "hidden", { value: Number.NaN }),
    { [Symbol()]: undefined },
  ]) {
    assert.throws(() => inputObject({ x }), InvalidArgument);
    assert.throws(() => encodeMessage(x), InvalidArgument);
  }
  const x = Object.defineProperty({ y: 2 }, "hidden", { value: 3 });
  assert.equal(jsonText(x), '{"y":2}');
  let calls = 0;
  Object.defineProperty(x, "toJSON", {
    get() {
      calls++;
      return () => ({});
    },
  });
  assert.throws(() => encodeMessage(x), InvalidArgument);
  assert.equal(calls, 0);
});

test("a hidden getter cannot rewrite an unchecked field or child", () => {
  for (const encode of [inputObject, encodeMessage, jsonText]) {
    const x = { list: new Array(1) };
    Object.defineProperty(x, "hidden", {
      get() {
        x.list.length = 0;
        return 0;
      },
    });
    assert.throws(() => encode(x), /hole/);
    assert.equal(x.list.length, 1);

    const y: { n?: number } = {};
    Object.defineProperty(y, "hidden", {
      get() {
        y.n = 7;
        return 0;
      },
    });
    y.n = Number.NaN;
    assert.throws(() => encode(y), /NaN/);
    assert.ok(Number.isNaN(y.n));
    y.n = 2;
    encode(y);
    assert.equal(y.n, 2);
  }
});

test("shrinking an array while reading it cannot hide a hole", () => {
  for (const encode of [inputObject, encodeMessage, jsonText]) {
    const list = new Array(1);
    Object.defineProperty(list, "toJSON", {
      get() {
        list.length = 0;
        return "text";
      },
    });
    assert.throws(() => encode({ list }), /hole/);
  }
  const sparse: number[] = [];
  Object.defineProperty(sparse, "1", {
    configurable: true,
    enumerable: true,
    get() {
      sparse.length = 0;
      return 42;
    },
  });
  assert.throws(() => inputObject({ sparse }), InvalidArgument);
});

test("a flat array below the cap is an input, a message and a step value", async () => {
  const sub = await Substantial.create(`memory://wide-${token()}`);
  const wide = workflow("wide", async (c: Context, input: { points: number[] }) => {
    const points = await c.receive<number[]>("data");
    return [input.points.length, points.length, (await c.step("copy", () => points)).length];
  });
  const count = 150_000;
  const points = new Array<number>(count).fill(0);
  const run = await sub.start(wide, { points });
  await run.send("data", points);
  await using _ = script(sub, [wide]);
  assert.deepEqual(await run.result({ timeout: LONG }), [count, count, count]);
});

test("the encoder writes only the values it checked, without running toJSON", async () => {
  const sub = await Substantial.create(`memory://strict-${token()}`);
  const echo = workflow("echo", async (_c: Context, input: { x: unknown }) => input.x);
  let calls = 0;
  const custom = Object.defineProperty({}, "toJSON", {
    value: () => {
      calls++;
      return null;
    },
  });
  await assert.rejects(sub.start(echo, { x: [custom] }), InvalidArgument);
  assert.equal(calls, 0);
  const hidden = Object.defineProperty([0], "0", { value: 4, enumerable: false });
  const once = {
    get n() {
      return calls++ === 0 ? 7 : Number.NaN;
    },
  };
  await using _ = script(sub, [echo]);
  const text = {
    get toJSON() {
      calls++;
      return "text";
    },
  };
  const run = await sub.start(echo, { x: [hidden, once, once, text] });
  assert.deepEqual(await run.result({ timeout: LONG }), [
    [4],
    { n: 7 },
    { n: 7 },
    { toJSON: "text" },
  ]);
  assert.equal(calls, 2);
});

test("a value JSON cannot hold is refused, never written as another", async () => {
  const sub = await Substantial.create(`memory://values-${token()}`);
  const holding = workflow("holding", async (c: Context, input: { i: number }) => {
    const bad = NOT_JSON()[input.i];
    assert.throws(() => c.publish("k", bad), InvalidArgument);
    const stepped = await c.step("value", () => bad).catch((e) => e);
    assert.ok(stepped instanceof StepFailed, String(stepped));
    assert.equal(stepped.cause.type, "Json");
    return bad;
  });
  const run = await sub.start(holding, { i: 0 });
  for (const bad of NOT_JSON()) {
    await assert.rejects(run.send("note", bad), (e) => e instanceof InvalidArgument);
  }
  await using _ = script(sub, [holding]);
  for (let i = 0; i < NOT_JSON().length; i++) {
    const error = await blockedBy(sub, holding, await sub.start(holding, { i }));
    assert.equal(error.type, "Json", error.message);
  }
});

// Python and Rust read 1e16, which JSON.stringify writes 10000000000000000, as an integer past
// 2^53 - 1, which they refuse to write again: their run would block on it.
test("a number written as an integer past 2^53 - 1 is refused in inputs and messages", async () => {
  const sub = await Substantial.create(`memory://values-${token()}`);
  const refused = (e: unknown) => e instanceof InvalidArgument && /past 2\^53 - 1/.test(e.message);
  const echo = workflow("large-echo", async (_c: Context, input: { x: number[] }) => input.x);
  const waiting = workflow("large-waiting", async (c: Context) => c.receive<number[]>("n"));
  const carrying = workflow("large-carrying", async (c: Context, input: { again: boolean }) => {
    const x = [1e16];
    assert.throws(() => c.start(echo, { x }), refused);
    assert.throws(() => c.send("other", "n", x), refused);
    c.publish("n", x);
    assert.deepEqual(await c.step("n", () => x), x);
    if (input.again) await c.continueAsNew({ x });
    return x;
  });
  const run = await sub.start(waiting);
  for (const x of [1e16, -1e16, 2 ** 53, 9.99e20]) {
    await assert.rejects(sub.start(echo, { x: [x] }), refused);
    await assert.rejects(run.send("n", [x]), refused);
    await assert.rejects(sub.start(waiting, {}, { message: { name: "n", value: [x] } }), refused);
  }
  await using _ = script(sub, [echo, waiting, carrying]);
  // The largest integer, and numbers written with an exponent.
  const held = [2 ** 53 - 1, 1e21, -1e300];
  assert.deepEqual(await (await sub.start(echo, { x: held })).result({ timeout: LONG }), held);
  await run.send("n", held);
  assert.deepEqual(await run.result({ timeout: LONG }), held);
  const kept = await sub.start(carrying, { again: false });
  assert.deepEqual(await kept.result({ timeout: LONG }), [1e16]);
  assert.deepEqual(await kept.read("n"), [1e16]);
  const error = await blockedBy(sub, carrying, await sub.start(carrying, { again: true }));
  assert.equal(error.type, "InvalidArgument", error.message);
});

test("a duration past the longest is refused", () => {
  // § b60bm4szk@wya1t
  const longest = 2 ** 53 - 1;
  assert.equal(milliseconds(longest).ms, longest);
  assert.throws(() => milliseconds(longest + 1), InvalidArgument);
  // § end b60bm4szk
});

/** Doubles of every magnitude, from random bits, then of the magnitudes code handles most; the
 * first is one that a hasty parser reads as its neighbor. JSON has no negative zero here. */
function doubles(): number[] {
  const found = [12.393315929284107, 5e-324, Number.MAX_VALUE];
  const view = new DataView(new ArrayBuffer(8));
  while (found.length < 20_000) {
    crypto.getRandomValues(new Uint8Array(view.buffer));
    const any = view.getFloat64(0);
    if (Number.isFinite(any) && any !== 0) found.push(any);
    found.push(Math.random() * 100);
  }
  return found;
}

test("a double comes back with the same bits", async () => {
  const given = doubles();
  // An input or a message holds none written as an integer past 2^53 - 1.
  const sent = given.filter((v) => Math.abs(v) < 2 ** 53 || Math.abs(v) >= 1e21);
  const same = (what: string, got: unknown) => {
    const expected = ["input", "child", "message"].includes(what) ? sent : given;
    assert.equal((got as number[]).length, expected.length, what);
    const changed = expected.filter((v, i) => !Object.is(v, (got as number[])[i]));
    assert.equal(changed.length, 0, `${what}: ${changed.length} doubles changed, ${changed[0]}`);
  };
  const kid = workflow("double-child", async (_c: Context, input: { x: number[] }) => input.x);
  const echo = workflow("doubles", async (c: Context, input: { x: number[] }) => {
    const message = await c.receive("doubles");
    c.publish("doubles", given);
    const step = await c.step("give", () => given);
    const child = await (await c.start(kid, { x: input.x })).result();
    return { input: input.x, message, step, child };
  });
  const sub = await Substantial.create(`memory://values-${token()}`);
  const run = await sub.start(echo, { x: sent });
  await run.send("doubles", sent);
  await using _ = script(sub, [echo, kid]);
  // § e1dc4dar4.b@6r5hg
  const result = await run.result({ timeout: LONG });
  for (const [what, got] of Object.entries(result as object)) same(what, got);
  same("published", await run.read("doubles"));
  // What the core reads and writes again itself.
  const shown = (await run.history()).flatMap((e) => {
    const value = (e.data as { value?: unknown }).value;
    return Array.isArray(value) ? [{ kind: e.kind, value }] : [];
  });
  assert.deepEqual(shown.map((e) => e.kind).sort(), ["message", "published", "step"]);
  for (const e of shown) same(e.kind, e.value);
});
