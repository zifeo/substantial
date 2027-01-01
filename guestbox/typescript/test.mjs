import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { Guest, Files } from "./dist/index.js";
import { scenario } from "./test-browser.mjs";
const read = (path) => readFileSync(new URL(path, import.meta.url));
const load = (name) => read("../engines/" + name + "/engine.wasm");
const wasm = read("dist/fs/guestbox_fs_bg.wasm");

test("Node workers enforce CPU, deadline and cancellation separately", async () => {
  const js = await Guest.compile("javascript", load("javascript"));
  const spin = "export default () => { console.log('started');while(true){} }";
  const stop = await js.runInWorker(spin, null, { computeMs: 60, timeoutMs: 3000 });
  assert.equal(stop.end?.Stopped?.bound, "Compute");
  assert.deepEqual(stop.printed, ["started"]);
  assert.equal(
    (await js.runInWorker(spin, null, { timeoutMs: 75 })).end?.Stopped?.bound,
    "Deadline",
  );
  await assert.rejects(js.runInWorker(spin, null, { computeMs: 0 }), RangeError);
  const abort = new AbortController();
  const pending = js.runInWorker(spin, null, { signal: abort.signal });
  setTimeout(() => abort.abort(), 50);
  await assert.rejects(pending, { name: "AbortError" });
  await assert.rejects(js.runInWorker(spin, null, { signal: abort.signal }), {
    name: "AbortError",
  });
  const ok = await js.runInWorker("export default () => 42", null, { computeMs: 500 });
  assert.equal(ok.end.Done, 42);
});

test("Node workers share the lazy tree between shell interpreters", async () => {
  const [shell, javascript, luau] = await Promise.all(
    ["shell", "javascript", "luau"].map((n) => Guest.compile(n, load(n))),
  );
  const reads = [];
  class Traced extends Blob {
    constructor(name, body) {
      super([body]);
      this.name = name;
    }
    async arrayBuffer() {
      reads.push(this.name);
      return super.arrayBuffer();
    }
  }
  const files = {
    "dir/code.js": new Traced("script", 'fs("write","out",argv[0])'),
    other: new Traced("other", "x"),
  };
  const t = await shell.runInWorker(
    `cd /workspace/dir && js code.js 42 && luau -e 'print(fs("read","out"))'`,
    null,
    { files, javascript, luau, outputs: ["out"], computeMs: 500, timeoutMs: 3000 },
  );
  assert.equal(t.end.Done.stdout, "42\n");
  assert.deepEqual(reads, ["script"]);
  assert.equal(new TextDecoder().decode(t.outputs.out), "42");
  const missing = await shell.runInWorker("js -e 'print(42)'");
  assert.equal(missing.end.Done.status, 127);
  await assert.rejects(shell.runInWorker("js", null, { files, javascript: luau }), /requires/);
});

test("a stalled host output read is separate from guest execution", async () => {
  const js = await Guest.compile("javascript", load("javascript"));
  class Stalled extends Blob {
    arrayBuffer() {
      return new Promise(() => {});
    }
  }
  await assert.rejects(
    js.runInWorker("export default () => 42", null, {
      files: { out: new Stalled(["value"]) },
      outputs: ["out"],
      timeoutMs: 500,
    }),
    /output collection timed out/,
  );
});

test("the browser SDK runs all four guests over one lazy tree", async () => {
  const result = await scenario(load, wasm);
  assert.deepEqual(result.opened, ["src/42", "blob"]);
});

test("engine and file bounds, reentry and private errors", async () => {
  const bytes = load("javascript");
  await assert.rejects(Guest.compile("javascript", bytes, { memory: 65536 }), RangeError);
  const js = await Guest.compile("javascript", bytes, { text: 32 });
  assert.equal(js.start("export default () => 'x'.repeat(100)").turn.end.Stopped.bound, "Text");
  await assert.rejects(Files.create({ "../x": 4 }, () => new Uint8Array(4), { wasm }));
  const files = await Files.create(
    { x: 5, y: 2 },
    (name) => {
      assert.equal(name, "y");
      assert.throws(() => files.read("x"), /busy/);
      throw new Error("private");
    },
    { wasm, maxFile: 3 },
  );
  assert.throws(() => files.read("x"));
  assert.throws(() => files.read("y"), /file operation refused/);
  assert.throws(() => files.write("z", "abcd"));
  files.close();
  const reader = await Files.create({}, () => new Uint8Array(), { wasm, readOnly: true });
  assert.deepEqual(reader.list(), []);
  assert.throws(() => reader.write("x", "a"), /read-only/);
  reader.close();
});

test("calls, failure, printing and kept globals", async () => {
  const js = await Guest.compile("javascript", load("javascript"));
  const run = js.start(
    "export default async (h,n) => { console.log('line'); return h.double(await h.ask(n)) }",
    42,
    { calls: ["ask"], functions: { double: (n) => 2 * n } },
  );
  assert.deepEqual(run.turn.printed, ["line"]);
  assert.deepEqual(run.turn.calls[0].args, [42]);
  assert.deepEqual(run.answer(run.turn.calls[0].id, 21).end, { Done: 42 });
  const next = run.again(13);
  assert.ok(run.fail(next.calls[0].id, "Denied", "closed").end.Failed);
  assert.throws(() => run.again());
});

test("the host separates text budgets, keeps output on stops and detects stuck promises", async () => {
  const js = await Guest.compile("javascript", load("javascript"), { text: 64 });
  const first = js.start("export default () => { console.log('a'.repeat(30)); return 0 }").turn;
  assert.deepEqual(first.printed, ["a".repeat(30)]);
  assert.deepEqual(first.end, { Done: 0 });
  const second = js.start(
    "export default () => { console.log('ok'); return 'x'.repeat(100) }",
  ).turn;
  assert.equal(second.end.Stopped.bound, "Text");
  assert.deepEqual(second.printed, ["ok"]);
  const bom = js.start("export default () => { console.log('\\ufeffok'); return 'x'.repeat(100) }");
  assert.deepEqual(bom.turn.printed, ["\ufeffok"]);
  bom.turn.end = { Done: null };
  assert.throws(() => bom.again());
  const failed = js.start("export default () => { throw Error('bad') }");
  failed.turn.end = { Done: null };
  assert.throws(() => failed.again());
  const repeated = js.start("export default (_, input) => input");
  assert.equal(repeated.again("x".repeat(100)).end.Stopped.bound, "Text");
  assert.throws(() => repeated.again());
  const large = js.start("export default () => console.log('x'.repeat(120))").turn;
  assert.deepEqual(large.printed, ["x".repeat(64)]);
  assert.equal(large.end.Stopped.bound, "Text");
  const stuck = js.start("export default () => new Promise(()=>{})").turn;
  assert.equal(stuck.end.Failed.error.kind, "Stuck");
});

test("a denied growth stops each interpreter with Memory", async () => {
  for (const [language, script] of [
    [
      "javascript",
      "export default () => { try { return new Uint8Array(33554432).length } catch { return 0 } }",
    ],
    ["python", "async def main(host,input):\n    return len(bytes(33554432))"],
    ["luau", "return function(host,input) return #string.rep('x',33554432) end"],
  ]) {
    const guest = await Guest.compile(language, load(language), { memory: 32 << 20 });
    const run = guest.start(script);
    assert.equal(run.turn.end.Stopped?.bound, "Memory", JSON.stringify(run.turn.end));
    assert.ok(run.memory <= 32 << 20);
    assert.throws(() => run.again());
  }
});
