import type { Guest, WorkerOptions, WorkerTurn } from "./index.js";

const threads = "node:worker_threads";
type NodeWorker = import("node:worker_threads").Worker;
type Read = { path: string; buffer: SharedArrayBuffer };
type Reply =
  WorkerTurn | { completed: true } | Read | { error: string } | { chunk: string } | { ready: true };

// Node has no FileReaderSync. Only the child blocks, and only on a cache miss.
async function read(blobs: Record<string, Blob>, { path, buffer }: Read) {
  // § bxfh6cg5v@03v6f
  const status = new Int32Array(buffer, 0, 1);
  try {
    const bytes = new Uint8Array(await blobs[path].arrayBuffer());
    if (bytes.length !== buffer.byteLength - 4) throw new Error("wrong length");
    new Uint8Array(buffer, 4).set(bytes);
    Atomics.store(status, 0, 1);
  } catch {
    Atomics.store(status, 0, -1);
  } finally {
    Atomics.notify(status, 0);
  }
}

function checkBudget(ms: number | undefined, worker?: typeof import("node:worker_threads").Worker) {
  // § bcpsx7j6g@yfejw
  if (ms === undefined) return;
  if (!Number.isSafeInteger(ms) || ms <= 0 || ms > 2147483647)
    throw new RangeError("invalid CPU budget");
  if (typeof worker?.prototype.cpuUsage !== "function")
    throw new Error("CPU measurement requires Node worker.cpuUsage()");
}

export async function supervise(
  engine: Guest,
  source: string,
  input: unknown,
  options: WorkerOptions,
): Promise<WorkerTurn> {
  const {
    timeoutMs = 1000,
    computeMs,
    signal,
    files,
    outputs = [],
    python,
    javascript,
    luau,
    maxFile,
    maxTotal,
    readOnly,
  } = options;
  signal?.throwIfAborted();
  if (!Number.isSafeInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > 2147483647)
    throw new RangeError("invalid deadline");
  const node: typeof import("node:worker_threads") | undefined =
    typeof process !== "undefined" && process.versions?.node ? await import(threads) : undefined;
  signal?.throwIfAborted();
  checkBudget(computeMs, node?.Worker);
  const blobs = files && Object.fromEntries(Object.entries(files));
  // § one bxfh6cg5v@x56td
  const manifest =
    blobs && Object.fromEntries(Object.entries(blobs).map(([name, blob]) => [name, blob.size]));
  const job = {
    engine,
    source,
    input,
    outputs,
    python,
    javascript,
    luau,
    maxFile,
    maxTotal,
    readOnly,
    manifest,
    blobs: node ? undefined : blobs,
  };
  if (!node) return execute(job, timeoutMs, signal);
  // Keep the sampling timer independent of the application's event loop.
  const supervisor = new node.Worker(new URL("./node.js", import.meta.url), {
    execArgv: [],
    workerData: { job, timeoutMs, computeMs, started: performance.now() },
  });
  let abort: (() => void) | undefined;
  try {
    return await new Promise<WorkerTurn>((resolve, reject) => {
      abort = () => reject(signal?.reason);
      signal?.addEventListener("abort", abort, { once: true });
      supervisor.on("error", reject);
      supervisor.on("messageerror", reject);
      supervisor.on("exit", (code) => reject(new Error("supervisor exited " + code)));
      supervisor.on("message", (data: WorkerTurn | Read | { error: string }) => {
        if ("path" in data) void read(blobs!, data);
        else if ("error" in data) reject(new Error(data.error));
        else resolve(data);
      });
    });
  } finally {
    if (abort) signal?.removeEventListener("abort", abort);
    await supervisor.terminate();
  }
}

export async function execute(
  job: unknown,
  timeoutMs: number,
  signal?: AbortSignal,
  node?: { worker: NodeWorker; computeMs?: number; started: number; read: (request: Read) => void },
): Promise<WorkerTurn> {
  const computeMs = node?.computeMs;
  const native = node?.worker;
  let browser: Worker | undefined;
  let deadline: ReturnType<typeof setTimeout> | undefined;
  let poll: ReturnType<typeof setTimeout> | undefined;
  let abort: (() => void) | undefined;
  let closed = false;
  try {
    if (!native) {
      browser = new Worker(new URL("./worker.js", import.meta.url), { type: "module" });
    }
    return await new Promise<WorkerTurn>((resolve, reject) => {
      let printed = "";
      let baseline: NodeJS.CpuUsage | undefined;
      let collecting = false;
      // § y7tw4rvkk@67sjj
      const stop = (bound: "Compute" | "Deadline") => {
        resolve({
          end: { Stopped: { bound, line: null } },
          calls: [],
          dropped: [],
          outputs: {},
          printed: printed === "" ? [] : printed.replace(/\n$/, "").split("\n"),
        });
      };
      async function exceeded() {
        // § bcpsx7j6g.a@d3em8
        if (!native || !baseline || computeMs === undefined) return false;
        const { user, system } = await native.cpuUsage(baseline);
        return user + system >= computeMs * 1000;
      }
      async function sample() {
        if ((await exceeded()) && !collecting) stop("Compute");
        else if (!closed && !collecting) poll = setTimeout(() => sample().catch(reject), 5);
      }
      async function receive(data: Reply) {
        if (closed) return;
        if ("chunk" in data) {
          printed += data.chunk;
          return;
        }
        if ("path" in data) {
          node!.read(data);
          return;
        }
        if ("ready" in data && native) {
          // § one bcpsx7j6g.a@pxjh8
          if (computeMs !== undefined) baseline = await native.cpuUsage();
          if (closed) return;
          native.postMessage(job);
          if (baseline) poll = setTimeout(() => sample().catch(reject), 5);
          return;
        }
        if ("error" in data) throw new Error(data.error);
        if ("completed" in data || "end" in data) {
          if (!collecting && (await exceeded())) return stop("Compute");
          if ("end" in data) return resolve(data);
          if (closed) return;
          collecting = true;
          clearTimeout(poll);
          clearTimeout(deadline);
          deadline = setTimeout(() => reject(new Error("output collection timed out")), timeoutMs);
          if (native) native.postMessage("collect");
          else browser!.postMessage("collect");
        }
      }
      const message = (reply: Reply) => {
        void receive(reply).catch(reject);
      };
      abort = () => reject(signal?.reason);
      signal?.addEventListener("abort", abort, { once: true });
      const left = node ? timeoutMs - (performance.now() - node.started) : timeoutMs;
      if (left <= 0) return stop("Deadline");
      deadline = setTimeout(() => stop("Deadline"), left);
      // § end
      if (native) {
        native.on("message", message);
        native.on("error", reject);
        native.on("messageerror", reject);
        native.on("exit", (code) => {
          if (!closed) reject(new Error("worker exited " + code));
        });
      } else if (browser) {
        browser.onmessage = (event) => message(event.data);
        browser.onerror = (event) => reject(new Error(event.message));
        browser.onmessageerror = () => reject(new Error("worker message failed"));
        browser.postMessage(job);
      }
    });
  } finally {
    // § bcpsx7j6g.b@jpjn8
    closed = true;
    clearTimeout(deadline);
    clearTimeout(poll);
    if (abort) signal?.removeEventListener("abort", abort);
    browser?.terminate();
    if (native) await native.terminate();
  }
}
