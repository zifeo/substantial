// A host of the guest for its tests, on Node's own WebAssembly: `open` a script, then `answer` its calls.
import { readFileSync } from "node:fs";

const REFUSED = 58;
const utf8 = new TextEncoder();
const text = new TextDecoder();

export class Trap extends Error {}

export function load(path) {
  const module = new WebAssembly.Module(readFileSync(path));
  return { module, prepared: !WebAssembly.Module.exports(module).some((e) => e.name === "wizer-initialize") };
}

/**
 * An instance: `clock` gives nanoseconds and `chance` fills bytes, both refused where absent; `prelude`
 * is the embedder's, which only a guest not yet prepared reads.
 */
export function instance({ module, prepared }, { clock, chance, functions = {}, prelude } = {}) {
  let exports;
  let read = 0;
  let printed = "";
  const source = prelude === undefined ? null : utf8.encode(prelude);
  const view = () => new DataView(exports.memory.buffer);
  const bytes = (at, n) => new Uint8Array(exports.memory.buffer, at, n);
  const word = (at, value) => (view().setUint32(at, value, true), 0);
  const known = {
    clock_time_get: (_, __, at) => (clock ? (view().setBigUint64(at, clock(), true), 0) : REFUSED),
    random_get: (at, n) => (chance ? (chance(bytes(at, n)), 0) : REFUSED),
    environ_sizes_get: (n, size) => word(n, 0) || word(size, 0),
    environ_get: () => 0,
    proc_exit: () => {
      throw new Error("the guest exits");
    },
    // The one file of an embedder: the folder is 3, the prelude 4.
    fd_prestat_get: (fd, at) => (source && fd === 3 ? word(at, 0) || word(at + 4, "/embedder".length) : 8),
    fd_prestat_dir_name: (_, at, n) => (bytes(at, n).set(utf8.encode("/embedder")), 0),
    fd_fdstat_get: (fd, at) => {
      if (!source || fd < 3 || fd > 4) return 8;
      bytes(at, 24).fill(0);
      view().setUint8(at, fd === 3 ? 3 : 4);
      view().setBigUint64(at + 8, 0xffffffffn, true);
      view().setBigUint64(at + 16, 0xffffffffn, true);
      return 0;
    },
    path_open: (_, __, ___, ____, _____, ______, _______, ________, at) => (source ? word(at, 4) : 44),
    fd_close: () => 0,
    fd_write: (to, at, n, wrote) => {
      let sum = 0;
      for (let i = 0; i < n; i++) {
        const [from, size] = [view().getUint32(at + i * 8, true), view().getUint32(at + i * 8 + 4, true)];
        if (to === 1) printed += text.decode(bytes(from, size));
        sum += size;
      }
      return word(wrote, sum);
    },
    fd_read: (_, at, n, given) => {
      let sum = 0;
      for (let i = 0; i < n; i++) {
        const [to, room] = [view().getUint32(at + i * 8, true), view().getUint32(at + i * 8 + 4, true)];
        const part = source.subarray(read, read + room);
        bytes(to, part.length).set(part);
        read += part.length;
        sum += part.length;
      }
      return word(given, sum);
    },
  };
  const wasi = {};
  for (const { module: from, name } of WebAssembly.Module.imports(module))
    if (from === "wasi_snapshot_preview1") wasi[name] = known[name] ?? (() => REFUSED);
  const put = (value) => {
    const given = utf8.encode(typeof value === "string" ? value : JSON.stringify(value));
    const at = exports.guest_alloc(given.length);
    bytes(at, given.length).set(given);
    return [at, given.length];
  };
  const take = (packed) => [Number(BigInt.asUintN(64, packed) >> 32n), Number(packed & 0xffffffffn)];
  const asked = (at, n) => {
    const { name, args } = JSON.parse(text.decode(bytes(at, n)));
    let result;
    try {
      result = { Ok: functions[name](...args) ?? null };
    } catch (e) {
      result = { Err: { kind: e.name, message: e.message } };
    }
    const [to, length] = put(result);
    return (BigInt(to) << 32n) | BigInt(length);
  };
  exports = new WebAssembly.Instance(module, { wasi_snapshot_preview1: wasi, guestbox: { function: asked } }).exports;
  const guarded = (f) => {
    try {
      return f();
    } catch (e) {
      const [at, n] = take(exports.guest_panic());
      throw new Trap(`${text.decode(bytes(at, n))} (${e.message})`);
    }
  };
  if (!prepared) guarded(() => exports["wizer-initialize"]());
  const turn = (name, value) =>
    guarded(() => {
      const [at, n] = put(value);
      const [to, length] = take(exports[name](at, n));
      exports.guest_free(at, n);
      const gave = JSON.parse(text.decode(bytes(to, length)));
      exports.guest_free(to, length);
      gave.printed = printed === "" ? [] : printed.replace(/\n$/, "").split("\n");
      printed = "";
      return gave;
    });
  return {
    start: (source, input = null, more = {}) =>
      turn("guest_start", { name: "flow.luau", source, input, functions: Object.keys(functions), ...more }),
    raw: (value) => turn("guest_start", value),
    answer: (id, value) => turn("guest_answer", { id, result: { Ok: value } }),
    fail: (id, kind, message) => turn("guest_answer", { id, result: { Err: { kind, message } } }),
    memory: () => exports.memory,
  };
}
