// node --stack-size=3900 --test guests/python/test.mjs, with GUEST the path of the prepared module.
// Its host is the one of the Luau guest's tests.
import assert from "node:assert/strict";
import { test } from "node:test";
import { instance, load, Trap } from "../luau/drive.mjs";

const guest = load(process.env.GUEST);
const calls = ["double", "slow", "fails", "sleep"];
const named = { name: "flow.py", calls };

test("the check names the last binding of main, or the end if it never existed", () => {
  for (const [source, line] of [
    ["main = 1\n# main = 2\n", 1],
    ["async def main(host, input): pass\nmain = 1\nif False:\n    main = 2", 2],
    ["if True:\n    globals()['main'] = None\nx = 1", 2],
    ["main = 1\ndel main\nx = 1", 2],
    ["async def main(host, input): pass\nglobals().clear()\n# end", 2],
    ["main = 1\nglobals().clear()\nglobals().update({'main': 2})\n# end", 3],
    ["main = 1\nglobals().clear()\nglobals().update({'other': 2})\n# end", 2],
    ["exec('\\n\\nmain = 1')\n# end", 1],
    ["def change():\n    global main\n    main = 1\nchange()", 3],
    ["# main = 1\r\nx = 1\r", 3],
  ]) {
    const turn = instance(guest).start(source, null, { ...named, check: true });
    assert.equal(turn.end.Failed.error.line, line, source);
  }
});

test("a module changing main is reported at the import in the script", () => {
  const source = "\nimport own\n# end";
  const check = (own) => instance(guest).start(source, null, { ...named, modules: { own }, check: true }).end;
  assert.equal(check("import script\n\n\nscript.main = 1").Failed.error.line, 2);
  assert.deepEqual(check("import script\nasync def main(host, input): pass\nscript.main = main"), { Done: null });
});

const main = (body, top = "") => `import asyncio\n${top}\nasync def main(host, input):\n${body.replace(/^/gm, "    ")}`;

/** Runs a script to its end, its calls answered in turn. */
const ran = (body, { input = null, top, more, source, ...world } = {}) => {
  const s = instance(guest, world);
  const turns = [s.start(source ?? main(body, top), input, { ...named, ...more })];
  let left = [];
  while (!turns.at(-1).end) {
    const { calls: made = [], dropped = [] } = turns.at(-1);
    left = [...left, ...made].filter((call) => !dropped.includes(call.id));
    const { id, name, args } = left.shift();
    const answer = { double: () => s.answer(id, args[0] * 2), fails: () => s.fail(id, "Refused", "not today") }[name];
    turns.push(answer ? answer() : s.answer(id, null));
  }
  const all = (key) => turns.flatMap((turn) => turn[key] ?? []);
  return { ...turns.at(-1).end, calls: all("calls"), dropped: all("dropped"), printed: all("printed").join("\n") };
};
const done = (body, options) => {
  const end = ran(body, options);
  assert.ok("Done" in end, JSON.stringify(end));
  return end.Done;
};
const failed = (body, options) => ran(body, options).Failed;
const says = (body, message, options) => assert.match(JSON.stringify(failed(body, options)), message);

test("a call is taken by all that asyncio waits with", () => {
  assert.equal(done("return await host.double(2)"), 4);
  assert.equal(done("return await asyncio.create_task(host.double(2))"), 4);
  assert.deepEqual(done("return await asyncio.gather(host.double(2), host.double(3))"), [4, 6]);
  assert.equal(done("return await asyncio.wait_for(host.double(2), 5)"), 4);
  assert.equal(done("async with asyncio.TaskGroup() as g:\n    t = g.create_task(host.double(2))\nreturn t.result()"), 4);
  assert.equal(done("d, p = await asyncio.wait([host.double(1), host.slow()], return_when='FIRST_COMPLETED')\nreturn d.pop().result()"), 2);
});

test("a call given up is named in its turn", () => {
  const then = "\nreturn await host.double(1)";
  assert.deepEqual(ran(`t = asyncio.create_task(host.slow())\nawait asyncio.sleep(0)\nt.cancel()${then}`).dropped, [0]);
  assert.deepEqual(ran(`t = asyncio.create_task(host.slow())\nt.cancel()${then}`).dropped, [0]);
  assert.deepEqual(ran(`host.slow().cancel()${then}`).dropped, [0]);
  assert.deepEqual(ran("return await asyncio.wait_for(host.double(2), 5)").dropped, [1]);
});

test("a failure of the embedder is an error to catch, and names its call where it is not", () => {
  const caught = "try:\n    await host.fails()\nexcept Failure as e:\n    return [e.kind, str(e), e.details]";
  assert.deepEqual(done(caught, { top: "from guestbox import Failure" }), ["Refused", "not today", null]);
  const error = { kind: "Refused", message: "not today", line: 5 };
  assert.deepEqual(failed("await host.double(1)\nawait host.fails()"), { call: 1, error });
  assert.equal(failed("async with asyncio.TaskGroup() as g:\n    g.create_task(host.fails())").call, 0);
  assert.deepEqual(failed("await asyncio.Event().wait()").error.kind, "Stuck");
});

test("a value JSON cannot write is named", () => {
  for (const [value, name] of [["float('nan')", /nan/], ["{1}", /set/], ["object()", /object/], ["'\\ud800'", /surrogate/]]) {
    says(`return ${value}`, name);
    says(`await host.double([${value}])`, name);
  }
});

test("what a script says comes back", () => {
  assert.equal(ran("import sys\nprint('a', 1)\nprint('b', file=sys.stderr)").printed, "a 1\nb");
  assert.match(ran("import logging\nlogging.warning('w')").printed, /WARNING:root:w/);
  const lost = ran("async def bad(): raise ValueError('lost')\nasyncio.create_task(bad())\nreturn await host.double(1)");
  assert.equal(lost.Done, 2);
  assert.match(lost.printed, /Task exception was never retrieved[\s\S]*ValueError: lost/);
});

test("asyncio's timers are the embedder's call `sleep`", () => {
  const time = "l = asyncio.get_running_loop()\na = l.time()\nawait asyncio.sleep(3600)\nreturn l.time() - a";
  assert.equal(done(time), 3600);
  const late = "try:\n    async with asyncio.timeout(0.1):\n        await host.slow()\nexcept TimeoutError:\n    return 'late'";
  const { Done, calls: made, dropped } = ran(late, { clock: () => 1767225600123456789n });
  assert.deepEqual([Done, made[0].args, dropped], ["late", [0.1], [1]]);
  for (const wait of ["await asyncio.sleep(1)", "async with asyncio.timeout(1): pass"])
    says(wait, /`sleep`/, { more: { calls: [] } });
  says("import time\ntime.sleep(1)", /asyncio.sleep/);
});

test("the time and the chance are the embedder's, or an error that says which", () => {
  const world = (byte) => ({ clock: () => 1767225600500000000n, chance: (bytes) => bytes.fill(byte) });
  const times = ["time.time()", "time.monotonic()", "time.gmtime()", "time.process_time()", "datetime.datetime.now()", "datetime.date.today()",
    "sqlite3.connect(':memory:').execute('select current_timestamp').fetchall()"];
  for (const time of times) {
    says(`import time, datetime, sqlite3\nstr(${time})`, /the embedder gives no time/);
    done(`import time, datetime, sqlite3\nstr(${time})`, world(1));
  }
  const chances = ["random.random()", "random.Random().random()", "random.getstate()", "uuid.uuid4()", "os.urandom(4)", "secrets.token_hex()",
    "sqlite3.connect(':memory:').execute('select random()').fetchall()"];
  for (const chance of chances) {
    const body = `import random, uuid, os, secrets, sqlite3\nreturn str(${chance})`;
    says(body, /the embedder gives no chance/);
    assert.equal(done(body, world(1)), done(body, world(1)));
    assert.notEqual(done(body, world(1)), done(body, world(2)), chance);
  }
  assert.equal(done("import random\nrandom.seed(5)\nreturn random.random()"), 0.6229016948897019);
});

test("a set is walked in the order it was filled", () => {
  const top = "class A:\n    def __init__(self, n): self.n = n";
  const all = Array.from({ length: 60 }, (_, i) => i);
  assert.deepEqual(done("return [a.n for a in {A(i) for i in range(60)}]", { top }), all);
  const body = "async def f(i): return i\nd, _ = await asyncio.wait([asyncio.create_task(f(i)) for i in range(60)])\nreturn [t.result() for t in d]";
  assert.deepEqual(done(body), all);
  const moved = "o = [A(i) for i in range(6)]\ns = set(o)\ns.remove(o[1]); s.add(o[1]); s |= {A(6)}\nreturn [s.pop().n, *(a.n for a in s - {o[3]})]";
  assert.deepEqual(done(moved, { top }), [0, 2, 4, 5, 1, 6]);
});

test("depth ends in an error of Python, or in a trap", () => {
  const top = "import json, sys\nsys.setrecursionlimit(100000)\ndef nest(n):\n    x = []\n    for i in range(n): x = [x]\n    return x";
  assert.equal(done("return len(json.dumps(nest(3000)))", { top }), 6002);
  assert.equal(done("def f(n): return 0 if n == 0 else 1 + f(n - 1)\nreturn f(90000)", { top }), 90000);
  const deep = ["json.dumps(nest(100000))", "json.loads('[' * 100000)", "repr(nest(100000))", "return nest(100000)",
    "def f(): return sorted([1], key=lambda _: f())\nf()", "class B:\n    def __eq__(s, o): return [s] == [o]\nB() == B()"];
  for (const body of deep) says(body, /RecursionError/, { top });
  assert.throws(() => done("x = iter([1])\nfor i in range(100000): x = map(abs, x)\nlist(x)", { top }), Trap);
});

test("modules are imported from their texts", () => {
  const modules = { "a.__init__": "from .b import x", "a.b": "x = 1", "a.c.d": "from .. import x\ny = x + 1", one: "def f():\n    1 / 0" };
  assert.deepEqual(done("import a, a.c.d\nreturn [a.x, a.c.d.y, a.__file__]", { more: { modules } }), [1, 2, "a/__init__.py"]);
  assert.equal(failed("import one\none.f()", { more: { modules } }).error.line, 5);
  says("pass", /json/, { more: { modules: { json: "" } } });
});

test("the library is there, and what a script cannot have says so", () => {
  const body = `import decimal, gzip, io, sqlite3, sys, zipfile, zlib, zoneinfo, datetime
c = sqlite3.connect(':memory:')
z = datetime.datetime(2026, 7, 1, tzinfo=zoneinfo.ZoneInfo('Europe/Zurich'))
return [c.execute('select 1 + 1').fetchone()[0], zlib.decompress(zlib.compress(b'a')).decode(), zlib.crc32_combine(zlib.crc32(b'ab'), zlib.crc32(b'cd'), 2) == zlib.crc32(b'abcd'), '_decimal' in sys.modules, str(z.utcoffset())]`;
  assert.deepEqual(done(body), [2, "a", true, true, "2:00:00"]);
  for (const [name, why] of [["socket", /no network/], ["subprocess", /no other process/], ["ctypes", /no native code/], ["numpy", /No module named 'numpy'/]])
    says(`import ${name}`, why);
  says("import threading\nthreading.Thread(target=print).start()", /can't start new thread/);
  says("open('/etc/passwd')", /FileNotFoundError/);
  assert.deepEqual(done("import os\nreturn dict(os.environ)"), {});
});
