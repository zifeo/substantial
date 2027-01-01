((wallClock, chance, embedderFunction, printed, web) => {
  "use strict";
  const parse = JSON.parse, write = JSON.stringify, NativeDate = Date, isSafeInteger = Number.isSafeInteger;
  // A script may replace any method it finds: what is kept here is reached by none.
  const waiting = Object.create(null), rests = [];
  let next = 0, calls = "", dropped = "", end = null, sleeps = false, checks = false;
  let file = "script", input, given, entry = (host) => host, main;
  const joined = (list, item) => (list === "" ? item : `${list},${item}`);

  const { getPrototypeOf, prototype: PLAIN } = Object, LIST = Array.prototype, Bytes = Uint8Array, Buffer = ArrayBuffer;
  const base64 = Function.prototype.call.bind(Bytes.prototype.toBase64);
  // What JSON would write as an empty object, or as one of its places.
  const unwritten = [Map, Set, WeakMap, WeakSet, Promise, Error, RegExp, getPrototypeOf(Bytes), DataView, ...web.unwritten];
  // § one zdv5x0p53.a@cs6n6
  const crosses = (what) =>
    function (key, value) {
      const wrong = (kind) => {
        throw new TypeError(`${what} holds ${kind}${key === "" ? "" : ` at ${write(key)}`}, which JSON cannot write`);
      };
      switch (typeof value) {
        case "number":
          return Number.isFinite(value) ? value : wrong(String(value));
        case "string":
          return value.isWellFormed() ? value : wrong("half a surrogate pair");
        case "bigint": case "symbol": case "function":
          return wrong(`a ${typeof value}`);
        case "object": {
          const kind = value && getPrototypeOf(value);
          if (kind === null || kind === PLAIN || kind === LIST) return value;
          if (value instanceof Bytes) return { base64: base64(value) };
          if (value instanceof Buffer) return { base64: base64(new Bytes(value)) };
          for (let i = 0; i < unwritten.length; i++)
            if (value instanceof unwritten[i]) return wrong(`a ${value.constructor.name}`);
        }
      }
      return value;
    };
  // Most values are one text or one number, which a replacer would make several times slower.
  const toText = (value, what) => {
    const type = typeof value;
    if (type === "boolean" || isSafeInteger(value) || (type === "string" && value.isWellFormed())) return write(value);
    return write(value, crosses(what())) ?? "null";
  };
  const all = (name, args) => {
    let text = "";
    for (let i = 0; i < args.length; i++)
      text += `${i === 0 ? "" : ","}${toText(args[i], () => `argument ${i + 1} of ${name}`)}`;
    return `[${text}]`;
  };

  // § one vzwgkqdvr.a@725md
  class Failure extends Error {
    #call = null;
    constructor({ kind, message, details }, call = null) {
      super(message);
      this.name = this.kind = kind;
      if (details !== undefined) this.details = details;
      this.#call = call;
    }
    static callOf(e) {
      return #call in e ? e.#call : null;
    }
  }

  const { callOf } = Failure;
  delete Failure.callOf;

  // The id of a call and its promise.
  const make = (name, args) => {
    const id = next, text = all(name, args);
    next += 1;
    calls = joined(calls, `{"id":${id},"name":${write(name)},"args":${text},"line":${lineOf(new Error())}}`);
    return [id, new Promise((resolve, reject) => { waiting[id] = { resolve, reject }; })];
  };
  const call = (name) => (...args) => {
    try {
      return make(name, args)[1];
    } catch (e) {
      return Promise.reject(e);
    }
  };
  const at_once = (name) => (...args) => {
    const answer = parse(embedderFunction(`{"name":${write(name)},"args":${all(name, args)}}`));
    if ("Ok" in answer) return answer.Ok;
    throw new Failure(answer.Err);
  };

  // § vmfvkxbj3@6x2an
  Math.random = chance;
  const GivenDate = function (...args) {
    if (new.target === undefined) return new NativeDate(wallClock()).toString();
    return Reflect.construct(NativeDate, args.length === 0 ? [wallClock()] : args, new.target);
  };
  for (const [name, value] of Object.entries({ length: 7, name: "Date" }))
    Object.defineProperty(GivenDate, name, { value, configurable: true });
  GivenDate.prototype = NativeDate.prototype;
  Object.defineProperty(NativeDate.prototype, "constructor", { value: GivenDate, writable: true, configurable: true });
  for (const [name, value] of Object.entries({ now: wallClock, parse: NativeDate.parse, UTC: NativeDate.UTC }))
    Object.defineProperty(GivenDate, name, { value, writable: true, configurable: true });

  // § end vmfvkxbj3
  const shown = (value) => {
    if (typeof value === "string") return value;
    if (value instanceof Error) return value.stack ? `${value}\n${value.stack}`.trimEnd() : String(value);
    try {
      return (typeof value === "object" && value !== null && write(value)) || String(value);
    } catch {
      return String(value);
    }
  };
  const print = (...values) => printed(`${values.map(shown).join(" ")}\n`.toWellFormed());
  const variables = {};
  const globals = {
    ...web.globals,
    Date: GivenDate,
    Failure,
    console: Object.fromEntries(["log", "info", "warn", "error", "debug"].map((name) => [name, print])),
    queueMicrotask: (f) => void Promise.resolve().then(f),
    fetch: web.fetching(null),
    process: { env: variables },
    // A timer is a call the embedder answers, or a script would wait for a clock that never moves.
    setTimeout(f, ms = 0, ...args) {
      // § one vmfvkxbj3.b@sjcza
      if (!sleeps) throw new TypeError("setTimeout needs the call `sleep`, which the embedder does not give");
      const [id, slept] = make("sleep", [ms / 1000]);
      slept.then(() => f(...args));
      return id + 1;
    },
    // § qa8xwrndm@q4kc4
    clearTimeout(timer) {
      if (!waiting[timer - 1]) return;
      delete waiting[timer - 1];
      dropped = joined(dropped, timer - 1);
    },
  };
  const define = (name, value) => Object.defineProperty(globalThis, name, { value, writable: true, configurable: true });
  for (const [name, value] of Object.entries(globals)) define(name, value);
  // It gives a script the functions of its stack, those of this prelude among them.
  delete Error.prepareStackTrace;
  // One script runs in an instance: nothing shares memory with it, and a wait on it would hold the program.
  for (const name of ["SharedArrayBuffer", "Atomics"]) delete globalThis[name];

  const lineOf = (e) => {
    const stack = String(e?.stack ?? "");
    const from = stack.indexOf(`${file}:`);
    const line = from < 0 ? NaN : parseInt(stack.slice(from + file.length + 1), 10);
    return Number.isNaN(line) ? null : line;
  };
  // § one vzwgkqdvr@13e21
  const failAt = (e, line) => {
    if (end !== null) return;
    const isError = e instanceof Error;
    const kind = isError ? String(e.name) : "Error", message = isError ? String(e.message) : shown(e);
    const id = isError ? callOf(e) : null;
    end = `{"Failed":{"call":${id},"error":${write({ kind, message, line: line ?? lineOf(e) })}}}`;
  };
  // A callback may be passed extra arguments unrelated to the error.
  // § one vzwgkqdvr@akfmw
  const fail = (e) => failAt(e);
  const enter = async (ready) => {
    try {
      await ready?.();
      if (checks) return void (end ??= '{"Done":null}');
      const value = await main(given, input);
      end ??= `{"Done":${toText(value, () => "the script's value")}}`;
    } catch (e) {
      fail(e);
    }
  };
  return {
    embed(module) {
      if (typeof module.default !== "function") throw new TypeError("the prelude exports no default function");
      entry = module.default;
    },
    start(text) {
      const start = parse(text);
      const host = {};
      for (const name of start.calls) host[name] = call(name);
      for (const name of start.functions) host[name] = at_once(name);
      sleeps = start.calls.includes("sleep");
      if (start.calls.includes("http")) define("fetch", web.fetching(host.http));
      Object.assign(variables, start.variables);
      file = start.name;
      input = start.input;
      checks = start.check === true;
      // Before the script, whose first line may already have replaced what the embedder's prelude uses.
      try {
        given = entry(Object.freeze(host), { atRest: (f) => { rests[rests.length] = f; }, fail });
      } catch (e) {
        fail(e);
      }
      return { name: file, source: start.source, modules: start.modules ?? {}, check: checks };
    },
    run(evaluated, module, entryLine) {
      enter(async () => {
        await evaluated;
        main = module.default;
        // § one cyfygr4fc@pk6pe, vzwgkqdvr@pt2wy
        if (typeof main !== "function") {
          const missing = new TypeError("the script exports no default function");
          if (!checks) throw missing;
          failAt(missing, entryLine);
        }
      });
    },
    // § one aqwp37e26@4qv00
    again(text) {
      for (const id in waiting) delete waiting[id];
      end = null;
      input = parse(text).input;
      enter();
    },
    fail,
    // The error of the module `name`, whose line is none of the script's.
    fail_in(name, e) {
      file = name;
      const line = lineOf(e), at = line === null ? "" : `:${line}`;
      file = null;
      fail(Object.assign(new SyntaxError(`${name}${at}: ${e.message}`), { stack: "" }));
    },
    answer(text) {
      const { id, result } = parse(text);
      const waits = waiting[id];
      if (!waits) return;
      delete waiting[id];
      if ("Ok" in result) return waits.resolve(result.Ok);
      // § one vzwgkqdvr.b@j00tr
      waits.reject(new Failure(result.Err, id));
    },
    // Whether something an embedder's prelude does as the script rests lets it go on.
    rest() {
      let again = false;
      for (let i = 0; i < rests.length; i++) again = rests[i]() === true || again;
      return again;
    },
    take() {
      const turn = `{"calls":[${calls}],"dropped":[${dropped}],"end":${end}}`;
      calls = dropped = "";
      return turn;
    },
  };
})
