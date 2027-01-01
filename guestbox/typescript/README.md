# Guestbox for TypeScript

This experimental SDK runs the same prepared Shell, CPython, QuickJS and Luau images using native WebAssembly. The browser supplies WebAssembly. A separate Rust module supplies the [working copy](../fs/README.md) and instruments denied memory growth. No Wasmtime build is shipped to the browser.

Build the [engine images](../guests/README.md) first. With the Rust target `wasm32-unknown-unknown`, `wasm-bindgen-cli 0.2.131` and the development dependencies installed (TypeScript and Node type declarations), run `npm run build` and `npm test` here. Serve the parent `guestbox` directory over HTTP with the WASM MIME type and open `/typescript/test.html` to exercise the worker. Use trusted matching engine images. Keep all files under `dist` together.

```ts
import { Guest } from "./dist/index.js";

async function image(name: "shell" | "python") {
  const response = await fetch(`../engines/${name}/engine.wasm`);
  if (!response.ok) throw new Error(name);
  return Guest.compile(name, new Uint8Array(await response.arrayBuffer()));
}

const [shell, python] = await Promise.all([image("shell"), image("python")]);
const turn = await shell.runInWorker(
  `cd /workspace && python3 -c 'print(sum(map(int,open("numbers").read().split())))' > total`,
  null,
  { python, files: { numbers: new Blob(["19 23"]) }, outputs: ["total"], timeoutMs: 5000 },
);
console.log(turn.end, new TextDecoder().decode(turn.outputs.total));
```

`runInWorker` starts a new module worker per invocation. It indexes the supplied Blobs and reads them synchronously on demand in that worker. It returns only the requested file bodies on success. An output request also counts as a read. `readOnly: true` forbids writes.

For a kept session, use a dedicated worker or Node. The host must supervise that worker and terminate it on expiry. With `shell` and `python` already compiled in that worker, use

```ts
import { Files } from "./dist/index.js";

const files = await Files.create({ numbers: 5 }, () => new TextEncoder().encode("19 23"));
try {
  const session = shell.start(
    `cd /workspace && python3 -c 'print(open("numbers").read())'`,
    null, { files, python },
  );
  console.log(session.turn.end, session.again().end, session.memory);
} finally {
  files.close();
}
```

Use `calls` for operations that suspend, `answer(id, value)` or `fail(id, kind, message)` to resume, and `functions` for bounded synchronous callbacks. `again(input)` requires a successful end. The supervised helper supports closed jobs with files. A custom worker owns the interaction loop for calls and successive turns.

## Shell commands

Pass any combination of `javascript`, `luau` and `python` with a working copy. For `start`, supply a `Files` instance. For `runInWorker`, supply a record of Blobs, including an empty record when no inputs are needed. See the [command reference](../fs/README.md#interpreter-commands) for arguments, stdin and files. A missing command has status 127.

```ts
// Each variable holds the corresponding Guest.compile result.
const controller = new AbortController();
const result = await shell.runInWorker(
  `cd /workspace &&
   js -e 'fs("write","value","40")' &&
   luau -e 'print(tonumber(fs("read","value")) + 2)' > answer &&
   python3 -c 'print(open("answer").read().strip())'`,
  null,
  { files: {}, javascript, luau, python, timeoutMs: 5000, signal: controller.signal },
);
console.log(result.end); // Done with status 0 and stdout "42\n"
```

## Sessions and limits

| Option on `runInWorker` | Node | Browser |
| --- | --- | --- |
| `timeoutMs` | Wall deadline, defaults to 1000 ms | Same |
| `signal` | Terminate on abort and reject with the signal's reason | Same |
| `computeMs` | Optional CPU budget in milliseconds with [worker.cpuUsage](https://nodejs.org/api/worker_threads.html#workercpuusageprev) | Rejected explicitly |

A deadline includes worker startup and waiting. It returns `Stopped.bound === "Deadline"`. A CPU stop returns `"Compute"`. On Node a dedicated supervisor thread measures the execution thread's user and system CPU after worker startup, including setup of the working copy and nested guests. It samples every 5 ms and checks again before accepting the result. It excludes CPU on other threads, including servicing file reads in the application. Sampling and scheduling delays can cause overshoot. A stop terminates the worker and discards its working copy. Only output already received by the supervisor can be reported.

After a successful turn, collecting requested files has a separate window of `timeoutMs`. A stalled read rejects with `output collection timed out`. Use an abort signal to cancel both phases together.

The SDK limits each engine's linear memory and emitted text. Host allocations, files, compiled modules and nested guests have separate costs. Synchronous `start` has no time preemption of its own. Keep it off the main thread for untrusted input. Use the native host for per-turn CPU accounting. Worker execution is a one-shot API. Keep a dedicated supervised session when you need interactive calls or `again`.
