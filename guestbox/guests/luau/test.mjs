// node --test guests/luau/test.mjs, with GUEST the path of the module, prepared or as the build gives it.
import assert from "node:assert/strict";
import { test } from "node:test";
import { instance, Trap } from "../../typescript/src/runtime.mjs";
import { load } from "./drive.mjs";

const guest = load(process.env.GUEST);
const main = (body) => `return function(host, input)\n${body}\nend`;
const calls = ["fetch", "sleep"];
const open = (more) => instance(guest, more);
const run = (body, input, more) => open(more).start(main(body), input, { calls }).end;
const done = (body, input, more) => {
  const end = run(body, input, more);
  assert.ok(end && "Done" in end, JSON.stringify(end));
  return end.Done;
};
const failed = (body, input, more) => run(body, input, more).Failed;

test("a call suspends the script, and its answer goes on", () => {
  const s = open();
  const source = main("local a = host:fetch('u', { n = 1 }, nil, 2) print('got', a) return host:fetch(a)");
  const first = s.start(source, {}, { calls });
  assert.deepEqual(first, {
    calls: [{ id: 0, name: "fetch", args: ["u", { n: 1 }, null, 2], line: 2 }], dropped: [], printed: [], end: null,
  });
  assert.deepEqual(s.answer(0, "v"), {
    calls: [{ id: 1, name: "fetch", args: ["v"], line: 2 }], dropped: [], printed: ["got\tv"], end: null,
  });
  assert.deepEqual(s.answer(1, [1, null]).end, { Done: [1, null] });
});

test("values cross as the native runner has them", () => {
  const same = { a: 1, b: [1, null, 2.5], c: {}, d: [], e: "é\u0000\"\\\n😀", f: true, g: -7, h: 1e300, i: 0.1 };
  assert.deepEqual(done("return input", same), same);
  // § one qtna1qrs3.b@7weey
  assert.equal(done("return input.missing == nil and input.x == nil and input.l[1] == null", { x: null, l: [null] }), true);
  // § one qtna1qrs3.a@hvn4f
  assert.deepEqual(done("return { object(), {}, { b = 1, a = 2 } }"), [{}, [], { a: 2, b: 1 }]);
  assert.equal(done("return 2^53 - 1"), 2 ** 53 - 1);
  assert.equal(done("return -0.0"), 0);
  const text = open().start(main("return { z = 1, B = 2, a = 2^53, e = 1e21, ['é'] = 0 }"));
  assert.equal(JSON.stringify(text.end.Done), '{"B":2,"a":9007199254740992,"e":1e+21,"z":1,"é":0}');
});

test("a value JSON cannot hold is named, and where", () => {
  const says = (value) => failed(`return ${value}`).error.message;
  assert.equal(says("{ a = { print } }"), "the script returns a function, which is not JSON at a[1]");
  // § one qtna1qrs3@bmj5h
  assert.equal(says("{ 1, x = 2 }"), "the script returns a table with both named fields and items");
  assert.equal(says("{ [1] = 1, [3] = 3 }"), "the script returns a list without its item 2");
  assert.equal(says("0/0"), "the script returns the number NaN");
  assert.equal(says("'\\xff'"), "the script returns a string that is not UTF-8");
  assert.equal(says("{ [true] = 1 }"), "the script returns a key that is a boolean, which is not JSON");
  assert.match(failed("local t = {} t.t = t return t").error.message, /holds itself/);
  assert.equal(done("local ok, e = pcall(host.fetch, host, 1, print) return { ok, e.kind, e.message }")[2],
    "fetch: argument 2 is a function, which is not JSON");
});

test("an error of the script has its message and its line", () => {
  assert.deepEqual(failed("local x\nerror('boom')"), { call: null, error: { kind: "LuauError", message: "boom", line: 3 } });
  assert.deepEqual(failed("local x\nreturn x.y").error, { kind: "LuauError", message: "attempt to index nil with 'y'", line: 3 });
  assert.deepEqual(failed("\nfail('Odd', 'm')").error, { kind: "Odd", message: "m", line: 3 });
  assert.deepEqual(failed("\nerror({ kind = 'K', message = 'm' })").error, { kind: "K", message: "m", line: 3 });
  assert.deepEqual(failed("\nstring.format('%d', {})").error.line, 3);
  assert.deepEqual(open().start("return function(\n)) end").end.Failed.error.line, 2);
  assert.equal(open().start("return function(\n)) end").end.Failed.error.kind, "SyntaxError");
  assert.match(open().start("return 1").end.Failed.error.message, /returns a number, not its entry/);
});

test("a check names the return that supplied no entry, or the end of the source", () => {
  const check = (text) => open().start(text, null, { check: true }).end;
  const number = "local function answer() return 1 end\nif answer() == 1 then\n  return answer()\nend\nreturn function() end";
  assert.equal(check(number).Failed.error.line, 3);
  assert.equal(check("local x = 1\nreturn\n-- no entry").Failed.error.line, 2);
  assert.equal(check("local x = 1\n-- no entry").Failed.error.line, 2);
  assert.equal(check("").Failed.error.line, 1);
  assert.deepEqual(check("return function() end" + ", 1".repeat(253)), { Done: null });
  assert.deepEqual(check("local function f() return function() error('called') end end\nreturn f()"), { Done: null });
});

test("the failure of a call is caught with its kind, or ends the script with its call", () => {
  const s = open();
  s.start(main("local ok, e = pcall(function() return host:fetch(1) end)\nif e.kind ~= 'Timeout' then return end\nreturn host:fetch(e.message)"), null, { calls });
  assert.deepEqual(s.fail(0, "Timeout", "late").calls, [{ id: 1, name: "fetch", args: ["late"], line: 4 }]);
  assert.deepEqual(s.fail(1, "Gone", "no").end, { Failed: { call: 1, error: { kind: "Gone", message: "no", line: 4 } } });
});

test("all runs functions side by side and keeps their order", () => {
  const s = open();
  const body = `return host:all({
    function() return host:fetch('a') end,
    function() host:all({ function() host:fetch('b') end, function() host:fetch('c') end }) end,
    function() return 3 end,
    function() return host:fetch('d') end })`;
  assert.deepEqual(s.start(main(body), null, { calls }).calls.map((c) => c.args[0]), ["a", "b", "c", "d"]);
  for (const id of [3, 1, 2]) assert.equal(s.answer(id, id).end, null);
  assert.deepEqual(s.answer(0, 0).end, { Done: [0, null, 3, 3] });
  assert.deepEqual(done("return host:all({})"), []);
});

test("race stops the losers at once and names their calls", () => {
  const s = open();
  const lost = "function() host:all({ function() host:sleep(1) end, function() host:sleep(2) end }) print('never') end";
  s.start(main(`local v = host:race({ ${lost}, function() return host:fetch('x') end })\nhost:sleep(v)`), null, { calls });
  assert.deepEqual(s.answer(2, 9), { calls: [{ id: 3, name: "sleep", args: [9], line: 3 }], dropped: [0, 1], printed: [], end: null });
  assert.deepEqual(s.answer(0, null), { calls: [], dropped: [], printed: [], end: null });
  assert.deepEqual(s.answer(3, null).end, { Done: null });
});

test("a branch that fails ends its group, at its own line", () => {
  const s = open();
  s.start(main("host:all({\n function() host:sleep(1) end,\n function() host:fetch(1) error('bad') end })"), null, { calls });
  const end = s.answer(1, 0);
  assert.deepEqual(end.dropped, [0]);
  assert.deepEqual(end.end.Failed.error, { kind: "LuauError", message: "bad", line: 4 });
  const t = open();
  t.start(main("host:all({\n function() host:fetch(1) end })"), null, { calls });
  assert.deepEqual(t.fail(0, "K", "m").end.Failed, { call: 0, error: { kind: "K", message: "m", line: 3 } });
});

test("a call waits inside of the script's own coroutines", () => {
  const s = open();
  const body = `local gen = coroutine.wrap(function(a) for i = 1, 2 do a = coroutine.yield(host:fetch(a)) end return 'end' end)
    return { gen(1), gen(2), gen(3) }`;
  assert.deepEqual(s.start(main(body), null, { calls }).calls[0].args, [1]);
  assert.deepEqual(s.answer(0, "x").calls[0].args, [2]);
  assert.deepEqual(s.answer(1, "y").end, { Done: ["x", "y", "end"] });
  assert.match(failed("coroutine.yield()").error.message, /outside a coroutine/);
  assert.match(failed("table.sort({2,1}, function() host:fetch() end)").error.message, /comparator/);
  const nested = open().start(main("table.sort({2,1}, coroutine.wrap(function() host:fetch() end))"), null, { calls });
  assert.deepEqual([nested.dropped, nested.end.Failed.error.line], [[0], 2]);
});

test("a coroutine that waits in one branch is out of another's reach", () => {
  const s = open();
  const body = `local co = coroutine.create(function() return host:fetch(1) end)
    return host:all({ function() return { coroutine.resume(co) } end,
      function() return { coroutine.status(co), (coroutine.resume(co)), (pcall(coroutine.close, co)) } end })`;
  s.start(main(body), null, { calls });
  assert.deepEqual(s.answer(0, "v").end.Done, [[true, "v"], ["normal", false, false]]);
});

test("a mistake of the host is said as the guest traps", () => {
  const s = open();
  s.start(main("host:fetch()"), null, { calls });
  assert.throws(() => s.answer(3, 1), /answers a call that was not made/);
  assert.throws(() => open().raw("{"), /not JSON/);
});

test("what nests or recurses without end ends by an error of Luau or a trap", () => {
  const deep = (open, close, n) => open.repeat(n) + "1" + close.repeat(n);
  const sources = [
    main("local function f() return f() + 1 end f()"),
    main("local function f() return (string.gsub('abc', '.', f)) end f()"),
    main("local m = {} m.__add = function(a, b) return a + b end local t = setmetatable({}, m) return t + t"),
    main("local x = {} for i = 1, 1e5 do x = { x } end return x"),
    main("return string.find(string.rep('a', 1e6), string.rep('a?', 3e5) .. 'b')"),
    `return ${deep("(", ")", 1e5)}`,
    `return ${deep("{", "}", 1e5)}`,
    `return ${deep("function() return ", " end", 1e4)}`,
    `return ${deep("f(", ")", 990)}`,
  ];
  for (const source of sources) {
    try {
      assert.ok(open().start(source).end.Failed, source.slice(0, 80));
    } catch (e) {
      assert.ok(e instanceof Trap, `${source.slice(0, 80)}: ${e.stack}`);
    }
  }
});

test("the time and the chance are the embedder's, or refused", () => {
  const given = { clock: () => 1_700_000_000_500_000_000n, chance: (to) => to.fill(7) };
  assert.deepEqual(done("return { os.time(), os.clock(), os.date('!%Y', 0), os.time({ year = 1970, month = 1, day = 2, hour = 0 }) }", null, given),
    [1_700_000_000, 1_700_000_000.5, "1970", 86400]);
  assert.equal(done("return math.random()", null, given), done("return math.random()", null, given));
  for (const f of ["os.time()", "os.clock()", "os.date()"]) assert.match(failed(f).error.message, /gives no time$/);
  assert.match(failed("math.random()").error.message, /gives no chance$/);
  assert.equal(failed("\nmath.random()").error.line, 3);
  assert.equal(typeof done("math.randomseed(3) return math.random(1, 6)"), "number");
});

// § one p1qc187cw@df5kx
test("a walk has the order of the keys, and refuses keys without one", () => {
  const walk = "local s = '' for k in %s do s ..= tostring(k) .. ' ' end return s";
  const table = "{ 5, 6, b = 1, a = 2, [true] = 3, [0.5] = 4 }";
  for (const values of [table, `pairs(${table})`, `next, ${table}`])
    assert.equal(done(walk.replace("%s", values)), "0.5 1 2 a b true ");
  assert.equal(done(`local t, s, k = ${table}, '' k = next(t) while k ~= nil do s ..= tostring(k) k = next(t, k) end return s`), "0.512abtrue");
  assert.equal(done("local n = 0 for i, v in ipairs({ 1, 2, nil, 4 }) do n += v end return n"), 3);
  for (const values of ["{ [{}] = 1 }", "pairs({ [print] = 1 })"])
    assert.match(failed(walk.replace("%s", values)).error.message, /no order of their own/);
  assert.match(failed("return next({ [{}] = 1 })").error.message, /no order of their own/);
  // § one c6z2qbtq0.a@5qakm
  assert.match(open().start(main("setmetatable({}, { __mode = 'k' })")).end.Failed.error.message, /weak references/);
  // § one c6z2qbtq0@k64wn
  assert.equal(done("return `{ {} } {print} {null}` .. tostring({})"), "table function nulltable");
});

test("require gives the modules, each run once", () => {
  const modules = { util: "n = (n or 0) + 1 return { n = n, twice = function(x) return x * 2 end }", bad: "\nreturn (", loop: "return require('loop')" };
  const start = (body) => open().start(main(body), null, { modules }).end;
  assert.deepEqual(start("return { require('util').twice(4), require('util').n, require('util') == require('util') }").Done, [8, 1, true]);
  assert.match(start("require('bad')").Failed.error.message, /^bad:2: /);
  assert.match(start("require('loop')").Failed.error.message, /requires itself/);
  assert.match(start("require('none')").Failed.error.message, /no module "none", only \["bad", "loop", "util"\]/);
});

test("a function of the embedder answers at once", () => {
  const functions = { hash: (a, b) => ({ sum: a + b }), odd: () => { throw new RangeError("far"); } };
  assert.equal(done("return host:hash(1, 2).sum", null, { functions }), 3);
  assert.deepEqual(done("local ok, e = pcall(function() host:odd() end) return { ok, e.kind, tostring(e) }", null, { functions }),
    [false, "RangeError", "RangeError: far"]);
});

test("nothing of the machine is in reach", () => {
  assert.equal(done("return tostring(_G) .. tostring(getfenv) .. tostring(loadstring) .. tostring(collectgarbage) .. tostring(io)"), "nilnilnilnilnil");
  assert.match(failed("string.x = 1").error.message, /readonly/);
  assert.deepEqual(done("function helper() return 1 end return helper()"), 1);
});

test("the embedder's prelude gives what the script gets", () => {
  const prelude = `function twice(x) return x * 2 end
    return function(host)
      local c = table.clone(host)
      function c.get(self, url) return host:fetch(url, twice(4)) end
      return c
    end`;
  assert.deepEqual(open({ prelude }).start(main("return c or host:get('u') + twice(1)"), null, { calls }).calls[0].args, ["u", 8]);
  assert.throws(() => open({ prelude: "\nreturn 1 +" }), /prelude:2: /);
});

test("the embedder's prelude acts as the script rests, beside it, and ends it", () => {
  const prelude = `return function(host, tools)
      local heard, told = {}, nil
      tools.beside(function() while true do table.insert(heard, host:next()) end end)
      tools.at_rest(function() if told and told(heard) then tools.fail({ kind = 'Told', message = 'enough' }) end end)
      _G.watch = function(f) told = f end
      return { heard = heard, wait = function() return host:wait() end }
    end`;
  const s = open({ prelude });
  const names = { calls: ["next", "wait"] };
  const first = s.start(main("watch(function(heard) return #heard == 2 end)\nreturn _G == nil and pcall(c or host.wait)"), null, names);
  assert.deepEqual(first.calls.map((c) => c.name), ["wait", "next"]);
  assert.equal(s.answer(1, "a").end, null);
  assert.deepEqual(s.answer(2, "b").end.Failed.error, { kind: "Told", message: "enough", line: null });
  const t = open({ prelude });
  t.start(main("return host.wait()"), null, names);
  assert.deepEqual(t.answer(0, 3).end, { Done: 3 });
});
