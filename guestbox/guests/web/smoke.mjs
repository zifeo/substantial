// Run as a module worker with guestbox/ served over HTTP. Trusted fixtures only.
import { instance } from "../../typescript/src/runtime.mjs";

const samples = [
  ["python", "async def main(host, input):\n    return sum(int(x) for x in host.fs('read', 'data').split())"],
  ["shell", "printf 'hello\\n' | rg hello"],
];
for (const [engine, source] of samples) {
  const url = new URL(`../../engines/${engine}/engine.wasm`, import.meta.url);
  const bytes = await (await fetch(url)).arrayBuffer();
  const started = performance.now();
  const module = await WebAssembly.compile(bytes);
  const compiled = performance.now();
  const fs = (op, path) => {
    if (op !== "read" || path !== "data") throw new Error("denied");
    return "19 23";
  };
  const guest = instance({ module, prepared: true }, { functions: engine === "python" ? { fs } : {} });
  const ready = performance.now();
  const result = guest.start(source, null, { name: engine });
  const value = result.end?.Done;
  if (engine === "python" ? value !== 42 : value?.status !== 0 || value.stdout !== "hello\n") {
    throw new Error(JSON.stringify(result));
  }
  postMessage({ engine, bytes: bytes.byteLength, compile: compiled - started,
    instantiate: ready - compiled, run: performance.now() - ready, memory: guest.memory().buffer.byteLength, value });
}
