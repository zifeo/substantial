// The engine tests use the same native WebAssembly host as the SDK.
import { readFileSync } from "node:fs";
export { instance, Trap } from "../../typescript/src/runtime.mjs";

export function load(path) {
  const module = new WebAssembly.Module(readFileSync(path));
  return { module, prepared: !WebAssembly.Module.exports(module).some((e) => e.name === "wizer-initialize") };
}
