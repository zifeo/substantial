// This thread supervises a single job and never runs guest code.
import { parentPort, workerData, Worker } from "node:worker_threads";
import { execute } from "./supervise.js";

const port = parentPort;
if (!port) throw new Error("expected a worker");
const { job, timeoutMs, computeMs, started } = workerData;
const worker = new Worker(new URL("./worker.js", import.meta.url), { execArgv: [] });
try {
  const result = await execute(job, timeoutMs, undefined, {
    worker, computeMs, started, read: (request) => port.postMessage(request),
  });
  port.postMessage(result);
} catch (error) {
  port.postMessage({ error: String(error) });
}
