// Run from the repo root with the test stores up and the Python environment active.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { entity, InvalidArgument, Prices, StoreOp, Substantial } from "../../typescript/src/mod.ts";
import { s3Url } from "../../typescript/test/helpers.ts";

const url = await s3Url();
const env = { ...process.env, SUBSTANTIAL_ENTITY_TEST_URL: url };
const rows = [];
let events = [];
function finish(host, phase, expected) {
  const ops = events.map((e) => e.op).join(" ");
  if (expected) assert.equal(ops, expected);
  const attempts = (op) => events.reduce((n, e) => n + (e.op === op ? e.attempts : 0), 0);
  const get = attempts("get"),
    put = attempts("create") + attempts("cas");
  const nano = events.reduce((n, e) => n + Number(e.cost.nano), 0);
  assert.equal(nano, 400 * get + 5000 * put);
  rows.push({ host, phase, get, put, nano, ops });
  events = [];
}

function peer(host, command, args) {
  const stdout = execFileSync(command, args, { env, encoding: "utf8" });
  let phase;
  const start = rows.length;
  for (const line of stdout.split("\n")) {
    const [kind, name, attempts, nano] = line.split(" ");
    if (kind === "phase") {
      if (phase) finish(host, phase, phase === "write" ? "get cas" : "get");
      phase = name;
    } else if (phase && kind === "op")
      events.push({ op: name, attempts: Number(attempts), cost: { nano } });
  }
  assert.equal(rows.length - start, 3);
}

const def = entity("counter", {
  initial: () => ({ total: 0 }),
  commands: {
    add(state, n) {
      state.total += n;
      return state.total;
    },
  },
  queries: { total: (state) => state.total },
});
const options = {
  credentials: "env",
  prices: new Prices("aws-s3-standard-us-east-1-2026-11-09"),
  observe: (e) => {
    if (e instanceof StoreOp) events.push(e);
  },
};
const sub = await Substantial.create(url, options);
try {
  finish("TS", "namespace");
  const c = sub.entity(def, "shared");
  assert.equal(await c.total(), 0);
  finish("TS", "initial query", "get");
  assert.equal(await c.withId("ts").add(1), 1);
  finish("TS", "first command", "get create");
  peer("Rust", "cargo", [
    "test",
    "--locked",
    "-q",
    "-p",
    "substantial",
    "--test",
    "entities",
    "entity_s3",
    "--",
    "--ignored",
    "--nocapture",
  ]);
  peer("Python", "python", ["dev/cross/entity-cost.py"]);
  assert.equal(await c.total(), 7);
  finish("TS", "read", "get");
  assert.equal(await c.withId("python").add(4), 7);
  finish("TS", "replay", "get");
  await assert.rejects(c.withId("ts").add(8), InvalidArgument);
  finish("TS", "ID conflict", "get");
  assert.equal(await c.add(1), 8);
  finish("TS", "write", "get cas");
  for (let i = 4; i < 32; i++) await c.add(1);
  events = [];
  assert.equal(await c.add(1), 37);
  finish("TS", "first archive", "get create cas");
  assert.equal(await c.add(1), 38);
  finish("TS", "subsequent archive", "get get create cas");
  assert.equal(await c.withId("ts").add(1), 1);
  finish("TS", "archived replay", "get get");
  assert.equal(await c.total(), 38);
  finish("TS", "read after archive", "get");
  const a = sub.entity(def, "a"),
    b = sub.entity(def, "b");
  assert.deepEqual(await Promise.all([a.add(1), b.add(1)]), [1, 1]);
  finish("TS", "two distinct keys");
  const replies = await Promise.all([a.add(1), a.add(1)]);
  assert.deepEqual(replies.sort(), [2, 3]);
  finish("TS", "two commands on one key");
  console.log(JSON.stringify(rows, null, 2));
} finally {
  await sub.close();
}
