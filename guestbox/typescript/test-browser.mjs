// The same scenario runs in Node and a browser module worker.
import { Guest, Files } from "./dist/index.js";

async function image(name) {
  const url = new URL("../engines/" + name + "/engine.wasm", import.meta.url);
  return new Uint8Array(await (await fetch(url)).arrayBuffer());
}

export async function scenario(load = image, wasm) {
  const [shell, python, js, lua] = await Promise.all(
    ["shell", "python", "javascript", "luau"].map(async (name) =>
      Guest.compile(name, await load(name)),
    ),
  );
  const seen = [];
  const manifest = Object.fromEntries(Array.from({ length: 5000 }, (_, i) => ["src/" + i, 4]));
  manifest.blob = 2;
  const files = await Files.create(
    manifest,
    (name) => {
      seen.push(name);
      if (name === "blob") return new Uint8Array([0, 255]);
      return new TextEncoder().encode("abc\n");
    },
    { wasm },
  );
  const check = (value, msg) => {
    if (!value) throw new Error(JSON.stringify(msg));
  };
  check(files.list("src").length === 5000 && !seen.length, seen);
  const session = shell.start(
    `cd /workspace
if [ -z "$seen" ]; then
    seen=yes
    rg abc src/42
    echo hello > out
else
    python3 -c 'print(open("out").read().strip()); print(open("blob","rb").read().hex())'
fi`,
    null,
    { files, python },
  );
  check(session.turn.end?.Done?.stdout === "abc\n", session.turn);
  check(seen.join() === "src/42", seen);
  const second = session.again();
  check(second.end?.Done?.stdout === "hello\n00ff\n", second);
  const third = js.start(
    "export default h => { h.fs('write','out','new'); return h.fs('read','src/42') }",
    null,
    { files },
  );
  check(third.turn.end?.Done === "abc\n", third.turn);
  const fourth = lua.start('return function(h) return h:fs("read", "out") end', null, { files });
  check(fourth.turn.end?.Done === "new", fourth.turn);
  const commands = shell.start(
    `cd /workspace && js -e 'fs("write","tmp",argv[0]);print(stdin)' yes &&
     luau -e 'print(fs("read","tmp"))' > via &&
     python3 -c 'print(open("via").read().strip())'`,
    null,
    { files, python, javascript: js, luau: lua },
  );
  check(commands.turn.end?.Done?.stdout?.endsWith("yes\n"), commands.turn);
  check(seen.join() === "src/42,blob", seen);
  files.write("out", new Uint8Array([255, 2]));
  check(files.read("out").join() === "255,2", "binary");
  files.close();
  return { opened: seen, files: Object.keys(manifest).length, shell: session.memory };
}

export async function checkWorker() {
  const js = await Guest.compile("javascript", await image("javascript"));
  const result = await js.runInWorker("export default (h,n) => n*2", 21, { timeoutMs: 5000 });
  if (result.end?.Done !== 42) throw new Error(JSON.stringify(result));
  const shell = await Guest.compile("shell", await image("shell"));
  const python = await Guest.compile("python", await image("python"));
  const luau = await Guest.compile("luau", await image("luau"));
  const task = await shell.runInWorker(
    `cd /workspace && js -e 'fs("write","work",fs("read","data"))' &&
    python3 -c 'print(sum(map(int,open("work").read().split())))' > total &&
    luau -e 'print(tonumber(fs("read","total")))'`,
    null,
    {
      files: { data: new Blob(["19 23"]) },
      python,
      javascript: js,
      luau,
      outputs: ["total"],
      timeoutMs: 5000,
    },
  );
  if (new TextDecoder().decode(task.outputs.total) !== "42\n" || task.end?.Done?.stdout !== "42\n")
    throw new Error(JSON.stringify(task));
  await js.runInWorker("export default () => 1", null, { computeMs: 10 }).then(
    () => {
      throw new Error("browser accepted CPU budget");
    },
    (error) => {
      if (!error.message.includes("CPU measurement")) throw error;
    },
  );
  const abort = new AbortController();
  const pending = js.runInWorker("export default () => { while(true){} }", null, {
    signal: abort.signal,
  });
  setTimeout(() => abort.abort(), 50);
  await pending.then(
    () => {
      throw new Error("worker ignored abort");
    },
    (error) => {
      if (error.name !== "AbortError") throw error;
    },
  );
  const stop = await js.runInWorker("export default () => { while(true){} }", null, {
    timeoutMs: 200,
  });
  if (stop.end?.Stopped?.bound !== "Deadline") throw new Error("worker not stopped");
  return stop.end;
}

if (typeof self !== "undefined" && typeof document === "undefined") {
  scenario().then(
    (result) => self.postMessage(result),
    (error) => self.postMessage({ error: String(error) }),
  );
}
