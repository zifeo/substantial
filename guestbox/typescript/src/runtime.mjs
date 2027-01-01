const REFUSED = 58;
const utf8 = new TextEncoder();
const text = new TextDecoder();

export class Trap extends Error {}
export class TextLimit extends Error {}
export class MemoryLimit extends Error {}

/**
 * An instance: `clock` gives nanoseconds and `chance` fills bytes, both refused where absent; `prelude`
 * is the embedder's.
 */
export function instance(
  { module, prepared },
  { clock, chance, functions = {}, prelude, textLimit = Infinity, onPrint } = {},
) {
  let exports;
  let printed = "";
  const output = new TextDecoder("utf-8", { ignoreBOM: true });
  const lines = () => {
    printed += output.decode();
    const result = printed === "" ? [] : printed.replace(/\n$/, "").split("\n");
    printed = "";
    return result;
  };
  let remaining = textLimit;
  const charge = (n) => {
    remaining -= n;
    if (remaining < 0) throw new TextLimit();
  };
  const view = () => new DataView(exports.memory.buffer);
  const bytes = (at, n) => new Uint8Array(exports.memory.buffer, at, n);
  const word = (at, value) => (view().setUint32(at, value, true), 0);
  const known = {
    // § vmfvkxbj3.a@s0fda
    clock_time_get: (_, __, at) => (clock ? (view().setBigUint64(at, clock(), true), 0) : REFUSED),
    random_get: (at, n) => (chance ? (chance(bytes(at, n)), 0) : REFUSED),
    // § end
    environ_sizes_get: (n, size) => word(n, 0) || word(size, 0),
    environ_get: () => 0,
    proc_exit: () => {
      throw new Error("the guest exits");
    },
    fd_prestat_get: () => 8,
    fd_close: () => 0,
    fd_write: (to, at, n, wrote) => {
      let sum = 0;
      for (let i = 0; i < n; i++) {
        const [from, size] = [
          view().getUint32(at + i * 8, true),
          view().getUint32(at + i * 8 + 4, true),
        ];
        if (to === 1) {
          // § zdv5x0p53.b@rrm67
          const chunk = output.decode(bytes(from, Math.min(size, remaining)), { stream: true });
          printed += chunk;
          onPrint?.(chunk);
          charge(size);
        }
        sum += size;
      }
      return word(wrote, sum);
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
  const take = (packed) => [
    Number(BigInt.asUintN(64, packed) >> 32n),
    Number(packed & 0xffffffffn),
  ];
  const asked = (at, n) => {
    charge(n);
    const { name, args } = JSON.parse(text.decode(bytes(at, n)));
    let result;
    try {
      if (!Object.hasOwn(functions, name)) throw new Error("unknown function");
      const value = functions[name](...args);
      if (typeof value?.then === "function")
        throw new TypeError("a host function must answer synchronously");
      result = { Ok: value ?? null };
    } catch (e) {
      result = { Err: { kind: e.name, message: e.message } };
    }
    const [to, length] = put(result);
    return (BigInt(to) << 32n) | BigInt(length);
  };
  exports = new WebAssembly.Instance(module, {
    wasi_snapshot_preview1: wasi,
    guestbox: { function: asked },
  }).exports;
  const guarded = (f) => {
    try {
      return f();
    } catch (e) {
      // § one y7tw4rvkk@3v36c
      if (exports.guestbox_growth?.value === -1) throw new MemoryLimit();
      if (e instanceof TextLimit) throw e;
      const [at, n] = take(exports.guest_panic());
      throw new Trap(`${text.decode(bytes(at, n))} (${e.message})`);
    }
  };
  if (!prepared) guarded(() => exports["wizer-initialize"]());
  if (prelude !== undefined) guarded(() => exports.guest_prelude(...put(prelude)));
  const turn = (name, value) =>
    guarded(() => {
      remaining = textLimit;
      const [at, n] = put(value);
      const [to, length] = take(exports[name](at, n));
      exports.guest_free(at, n);
      // § one t9rrpf9ak.a@3180a
      if (length > textLimit) throw new TextLimit();
      const gave = JSON.parse(text.decode(bytes(to, length)));
      exports.guest_free(to, length);
      gave.printed = lines();
      return gave;
    });
  return {
    lines,
    start: (source, input = null, more = {}) =>
      turn("guest_start", {
        name: "flow.luau",
        source,
        input,
        functions: Object.keys(functions),
        ...more,
      }),
    again: (input) => turn("guest_again", { input }),
    raw: (value) => turn("guest_start", value),
    answer: (id, value) => turn("guest_answer", { id, result: { Ok: value } }),
    fail: (id, kind, message) => turn("guest_answer", { id, result: { Err: { kind, message } } }),
    types: (value) => turn("guest_types", value),
    memory: () => exports.memory,
  };
}
