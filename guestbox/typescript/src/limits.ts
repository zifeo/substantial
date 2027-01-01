import init, { limit_memory } from "../dist/fs/guestbox_fs.js";

let initializing: Promise<unknown> | undefined;

async function load(wasm?: Uint8Array<ArrayBuffer>) {
  if (!wasm && import.meta.url.startsWith("file:")) {
    const builtin = "node:fs/promises";
    const { readFile } = await import(builtin);
    wasm = await readFile(new URL("./fs/guestbox_fs_bg.wasm", import.meta.url));
  }
  return init(wasm ? { module_or_path: wasm } : undefined);
}

export function initialize(wasm?: Uint8Array<ArrayBuffer>) {
  return (initializing ??= load(wasm).catch((error) => {
    initializing = undefined;
    throw error;
  }));
}

export async function limitMemory(wasm: Uint8Array, cap: number): Promise<Uint8Array<ArrayBuffer>> {
  if (!Number.isSafeInteger(cap) || cap < 65536 || cap > 2 ** 32)
    throw new RangeError("invalid memory bound");
  await initialize();
  try {
    return limit_memory(wasm, Math.floor(cap / 65536)) as Uint8Array<ArrayBuffer>;
  } catch (error) {
    throw new RangeError(String(error));
  }
}
