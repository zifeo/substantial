import { instance, MemoryLimit, TextLimit, Trap } from "./runtime.mjs";
import { limitMemory } from "./limits.js";
import { Files } from "./files.js";
import { supervise } from "./supervise.js";
export { Files };
export type { Entry, FileOptions } from "./files.js";

export type Language = "shell" | "python" | "javascript" | "luau";
export type HostFunction = (...args: any[]) => unknown;
export interface Options {
  onPrint?: (chunk: string) => void;
  files?: Files;
  python?: Guest;
  javascript?: Guest;
  luau?: Guest;
  calls?: string[];
  functions?: Record<string, HostFunction>;
  variables?: Record<string, string>;
  modules?: Record<string, string>;
  name?: string;
}
export interface Limits {
  memory?: number;
  text?: number;
}
export interface WorkerOptions {
  timeoutMs?: number;
  /** Worker-thread CPU time. Only available in Node with worker.cpuUsage(). */
  computeMs?: number;
  signal?: AbortSignal;
  files?: Record<string, Blob>;
  python?: Guest;
  javascript?: Guest;
  luau?: Guest;
  outputs?: string[];
  maxFile?: number;
  maxTotal?: number;
  readOnly?: boolean;
}
export interface WorkerTurn extends Turn {
  outputs: Record<string, Uint8Array>;
}
export interface Turn {
  calls: { id: number; name: string; args: unknown[]; line?: number | null }[];
  dropped: number[];
  printed: string[];
  end:
    | null
    | { Done: unknown }
    | {
        Failed: {
          call: number | null;
          error: { kind: string; message: string; line: number | null };
        };
      }
    | { Stopped: { bound: "Text" | "Engine" | "Deadline" | "Compute" | "Memory"; line: null } };
}

function empty(end: Turn["end"]): Turn {
  return { end, calls: [], dropped: [], printed: [] };
}

export class Running {
  readonly #session: ReturnType<typeof instance>;
  readonly #waiting = new Set<number>();
  readonly #failed = new Set<number>();
  readonly #allowed: Set<string>;
  #turn: Turn = empty(null);
  #canRepeat = false;
  get turn(): Turn {
    return this.#turn;
  }
  get memory(): number {
    return this.#session.memory().buffer.byteLength;
  }

  constructor(
    module: WebAssembly.Module,
    textLimit: number,
    source: string,
    input: unknown,
    functions: Record<string, HostFunction>,
    script: Pick<Options, "name" | "calls" | "modules" | "variables">,
    onPrint?: (chunk: string) => void,
  ) {
    this.#allowed = new Set(script.calls);
    this.#session = instance({ module, prepared: true }, { textLimit, functions, onPrint });
    this.#advance(() => this.#session.start(source, input, script));
  }

  #advance(next: () => Turn): Turn {
    // § one aqwp37e26.b@marvn
    this.#canRepeat = false;
    try {
      const raw = next();
      const turn = { ...empty(null), ...raw };
      if (turn.end && "Failed" in turn.end) {
        const failure = turn.end.Failed;
        if (failure.call == null || !this.#failed.has(failure.call)) failure.call = null;
        failure.error.line ??= null;
      }
      for (const call of turn.calls) {
        if (!this.#allowed.has(call.name) || this.#waiting.has(call.id)) throw new Trap("bad call");
        this.#waiting.add(call.id);
      }
      for (const id of turn.dropped) this.#waiting.delete(id);
      if (turn.end) this.#waiting.clear();
      else if (!this.#waiting.size) {
        // § qxt22jdjp.d@51qe9
        turn.end = {
          Failed: {
            call: null,
            error: {
              kind: "Stuck",
              message: "the script waits for nothing that will come",
              line: null,
            },
          },
        };
      }
      // § one aqwp37e26.b@3r1rx
      this.#canRepeat = turn.end !== null && "Done" in turn.end;
      return (this.#turn = turn);
    } catch (e) {
      this.#waiting.clear();
      // § one y7tw4rvkk@nr8q8
      const bound =
        e instanceof TextLimit ? "Text" : e instanceof MemoryLimit ? "Memory" : "Engine";
      // § one zdv5x0p53.b@nvtxk
      return (this.#turn = {
        ...empty({ Stopped: { bound, line: null } }),
        printed: this.#session.lines(),
      });
    }
  }

  answer(id: number, value: unknown = null): Turn {
    if (!this.#waiting.delete(id)) return empty(this.turn.end);
    return this.#advance(() => this.#session.answer(id, value));
  }

  fail(id: number, kind: string, message: string): Turn {
    if (!this.#waiting.delete(id)) return empty(this.turn.end);
    this.#failed.add(id);
    return this.#advance(() => this.#session.fail(id, kind, message));
  }

  again(input: unknown = null): Turn {
    // § one aqwp37e26.b@5yr85
    if (!this.#canRepeat) throw new Error("the script has not ended successfully");
    this.#failed.clear();
    return this.#advance(() => this.#session.again(input));
  }
}

/** Load trusted prepared engine images only. Isolate untrusted scripts in a worker. */
export class Guest {
  /** @internal The worker receives only modules already compiled by this SDK. */
  constructor(
    readonly language: Language,
    private module: WebAssembly.Module,
    private text: number,
  ) {}

  static async compile(language: Language, bytes: Uint8Array, limits: Limits = {}): Promise<Guest> {
    const { memory = 64 << 20, text = 1 << 20 } = limits;
    if (!Number.isSafeInteger(text) || text < 1) throw new RangeError("invalid text limit");
    return new Guest(language, await WebAssembly.compile(await limitMemory(bytes, memory)), text);
  }

  start(source: string, input: unknown = null, options: Options = {}): Running {
    if (typeof document !== "undefined")
      throw new Error("use runInWorker on the browser main thread");
    const { name = "script", calls = [], modules = {}, variables = {}, files, python } = options;
    const functions = Object.assign(Object.create(null), options.functions) as Record<
      string,
      HostFunction
    >;
    const add = (key: string, fn: HostFunction) => {
      if (Object.hasOwn(functions, key) || calls.includes(key))
        throw new Error("duplicate capability");
      functions[key] = fn;
    };
    if (calls.some((key) => Object.hasOwn(functions, key))) throw new Error("duplicate capability");
    // § bxfh6cg5v@2p9n7
    if (files)
      add(this.language === "shell" ? "guestbox.fs" : "fs", (op, path, value) =>
        files.request(op, path, value),
      );
    for (const [command, language, guest] of [
      ["python3", "python", python],
      ["js", "javascript", options.javascript],
      ["luau", "luau", options.luau],
    ] as const) {
      if (!guest) continue;
      if (!files || this.language !== "shell" || guest.language !== language)
        throw new Error(command + " requires a shell, a " + language + " engine and files");
      if (calls.includes(command) || Object.hasOwn(functions, command))
        throw new Error("duplicate capability");
      add("guestbox." + command, (...args) => {
        const [code, input] = files.command(command, args);
        const name = command === "python3" ? "python3.py" : "shell." + command;
        const { end, printed } = guest.start(code, input, { files, name }).turn;
        const stdout = printed.length ? printed.join("\n") + "\n" : "";
        if (end && "Done" in end) return command === "python3" ? end.Done : { status: 0, stdout };
        if (end && "Failed" in end) {
          const { kind, message } = end.Failed.error;
          return { status: 1, stdout, stderr: kind + ": " + message + "\n" };
        }
        throw new Error(command + " stopped");
      });
    }
    // § end
    return new Running(
      this.module,
      this.text,
      source,
      input,
      functions,
      { name, calls, modules, variables },
      options.onPrint,
    );
  }

  /** A fresh supervised worker. File blobs are read on demand. */
  runInWorker(
    source: string,
    input: unknown = null,
    options: WorkerOptions = {},
  ): Promise<WorkerTurn> {
    return supervise(this, source, input, options);
  }
}
