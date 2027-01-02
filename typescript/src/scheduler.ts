// The TypeScript scheduler of I-24: what the code and the replay driver share for one replay. The
// code's calls go to the run machine in the order the code makes them; the driver resolves their
// promises one `Next` at a time and lets the microtask queue drain before it asks for the next.
import { AsyncLocalStorage } from "node:async_hooks";
import { create, type MessageInitShape } from "@bufbuild/protobuf";
import type { Clock } from "./clock.ts";
import type { Duration } from "./durations.ts";
import {
  BudgetExceeded,
  Cancelled,
  CoreError,
  Failed,
  type Failure,
  failureOf,
  HistoryTooLarge,
  InvalidArgument,
  makeFailure,
  messageOf,
  NonDeterminism,
  ProtocolError,
  REPLAY_HINT,
  RunEnded,
  RunFailed,
  RunNotFound,
  runFailedCause,
  StepFailed,
  typeName,
  ValueTooLarge,
  WaitTimeout,
  wrappedFailure,
} from "./errors.ts";
import type { RunMachine } from "./machines.ts";
import { decodeValue, failureFrom, type layout, run, time } from "./proto.ts";

export type Decode = (value: layout.Value | undefined) => unknown;
export type StepBody = () => unknown;
/** An undo, given the value of the step it undoes, as the body of its step. */
export type UndoBody = (value: unknown) => StepBody;
/** A bound handler of messages; it throws `Failed` when it cannot take one. */
export type Handler = (message: run.Message) => void;
type Predicate = () => unknown;
type Answer = Exclude<run.Called["called"], { case: undefined }>;
type Answers = { [A in Answer as A["case"]]: A["value"] };

/** A step call pending: what its attempts run, its name and step key, and its attempts in all. */
export interface PendingStep {
  readonly body: StepBody;
  readonly name: string;
  readonly key: string;
  readonly maxAttempts: number;
  /** Its heartbeat timeout in ms, none unless set. */
  readonly heartbeatMs: number | undefined;
}

export interface StepSpec {
  readonly body: StepBody;
  readonly heartbeatMs?: number | undefined;
  readonly undo?: {
    readonly body: UndoBody;
    readonly retry: run.RetryPolicy | undefined;
    readonly timeoutMs: bigint;
    readonly heartbeatMs: number | undefined;
  };
}

const TOO_LARGE = "the run passed a limit of its history";

/** The replay whose code is running, for declared steps; unset in step attempts. */
export const current: AsyncLocalStorage<Shared> = new AsyncLocalStorage<Shared>();

// Calls carrying the code's own names or values: `INVALID` for them is the code's argument.
const NAMED = new Set([
  "step",
  "receive",
  "bind",
  "start",
  "child",
  "childResult",
  "chainResult",
  "send",
  "cancel",
  "publish",
  "iterate",
  "patched",
]);

interface Slot {
  readonly resolve: (value: unknown) => void;
  readonly reject: (error: unknown) => void;
  readonly decode: Decode;
}

export function makeCall(call: MessageInitShape<typeof run.CallSchema>["call"]): run.Call {
  return create(run.CallSchema, { call });
}

export function handled<T>(promise: Promise<T>): Promise<T> {
  // A call the code never awaits must not crash the process when it is rejected, as on a cancel.
  promise.catch(() => {});
  return promise;
}

function settle(decode: Decode, value: layout.Value | undefined): Promise<unknown> {
  // § vjy5p3exq@k102f
  try {
    return Promise.resolve(decode(value));
  } catch (e) {
    return Promise.reject(e);
  }
}

function runNotFound(f: layout.Failure): Error {
  const d = f.details?.kind.case === "json" ? decodeValue(f.details) : undefined;
  const fields = (d ?? {}) as Record<string, unknown>;
  const { run } = fields;
  if (typeof run !== "string" || Object.keys(fields).length !== 1)
    return new ProtocolError(`RunNotFound with details ${JSON.stringify(d)}`);
  return new RunNotFound(run);
}

function runFailed(f: layout.Failure): Error {
  const d = f.details?.kind.case === "json" ? decodeValue(f.details) : undefined;
  const { run, status, error, reason } = (d ?? {}) as Record<string, unknown>;
  if (typeof run !== "string") return new ProtocolError(`RunFailed of ${JSON.stringify(d)}`);
  if (status === "failed" && typeof error === "object" && error !== null) {
    const { type, message, retryable, details } = error as Record<string, unknown>;
    try {
      const failure = makeFailure(type as string, message as string, retryable as boolean, details);
      return new RunFailed(run, status, failure, runFailedCause(failure.type, failure.details));
    } catch (e) {
      return e as Error;
    }
  }
  if (status === "cancelled" && typeof reason === "string") {
    const failure = { type: "Cancelled", message: reason, retryable: false };
    return new RunFailed(run, status, failure, undefined);
  }
  return new ProtocolError(`RunFailed with details ${JSON.stringify(d)}`);
}

/** Its details hold the limit and what was used as decimal strings. */
function budgetExceeded(f: layout.Failure): Error {
  const d = f.details?.kind.case === "json" ? decodeValue(f.details) : undefined;
  const { meter, limit, used } = (d ?? {}) as Record<string, unknown>;
  const decimal = (x: unknown): x is string => typeof x === "string" && /^[0-9]+$/.test(x);
  if (typeof meter !== "string" || !decimal(limit) || !decimal(used)) {
    return new ProtocolError(`BudgetExceeded with details ${JSON.stringify(d)}`);
  }
  return new BudgetExceeded(meter, BigInt(limit), BigInt(used));
}

/** The details of each `StepFailed` the core resolved a step with, which the run's end carries
 * as they are: a retry reads the failed step from them. */
export const stepFailures: WeakMap<StepFailed, layout.Value> = new WeakMap();

function stepFailed(f: layout.Failure, failure: Failure): Error {
  const d = failure.details;
  let cause: Failure | undefined;
  try {
    cause = wrappedFailure(d);
  } catch (e) {
    return e as Error;
  }
  if (cause === undefined) return new ProtocolError(`StepFailed with details ${JSON.stringify(d)}`);
  const e = new StepFailed(failure, cause);
  if (f.details !== undefined) stepFailures.set(e, f.details);
  return e;
}

/** The error a call resolved with a failure throws in the code. */
export function errorFromFailure(f: layout.Failure): Error {
  if (f.type === "RunFailed") return runFailed(f);
  let failure: Failure;
  try {
    failure = failureFrom(f);
  } catch (e) {
    return e as Error;
  }
  switch (f.type) {
    case "StepFailed":
      return stepFailed(f, failure);
    case "RunNotFound":
      return runNotFound(f);
    case "RunEnded":
      return new RunEnded(f.message);
    case "WaitTimeout":
      return new WaitTimeout(f.message);
    case "BudgetExceeded":
      return budgetExceeded(f);
    default:
      return new Failed(failure);
  }
}

/** The messages of one name delivered so far and the receives of it made, for a `receive` with
 * a timeout. */
export interface Receives {
  delivered: number;
  taken: number;
  bound: boolean;
  // Receives pending without and with a timeout: never both at once.
  plain: number;
  timed: number;
}

/** What the code and the replay driver share for one replay. */
export class Shared {
  readonly machine: RunMachine;
  readonly clock: Clock;
  readonly run: string;
  readonly start: layout.Start;
  /** The timeout of a step without its own: its workflow's, else its worker's. */
  readonly stepTimeout: Duration;
  /** The heartbeat timeout of a step without its own: its workflow's, none unless set. */
  readonly heartbeatTimeout: Duration | undefined;
  /** Whether the code went past the recorded history, so that its logs are written (I-14). */
  live: boolean;
  readonly slots: Map<bigint, Slot> = new Map();
  /** The steps pending, with their name, step key and attempts in all. */
  readonly steps: Map<bigint, PendingStep> = new Map();
  /** The undos of every step call of the replay, by call, for a rollback. */
  readonly undos: Map<bigint, NonNullable<StepSpec["undo"]>> = new Map();
  /** The children whose chain ended. */
  readonly ended: Set<string> = new Set();
  readonly handlers: Map<string, Handler[]> = new Map();
  readonly receives: Map<string, Receives> = new Map();
  waits: [bigint, Predicate][] = [];
  /** A core error met by a call of the code: the replay cannot go on. */
  fatal: string | undefined;
  /** A call the history does not answer: the core recorded the run's failure, so the code is
   * abandoned and every later call fails the same way. */
  diverged: string | undefined;
  /** The core ended the run past a limit of its history: the code is abandoned and every later
   * call raises `HistoryTooLarge`. */
  tooLarge = false;
  /** A failure outside the code's reach, a handler's or a predicate's: the run blocks with it. */
  codeFailure: Failure | undefined;
  /** The run's end is recorded: nothing of the code runs again, as it cannot be stopped. */
  abandoned = false;
  closed = false;

  constructor(
    machine: RunMachine,
    clock: Clock,
    data: run.RunInput,
    start: layout.Start,
    stepTimeout: Duration,
    heartbeatTimeout: Duration | undefined,
  ) {
    this.machine = machine;
    this.clock = clock;
    this.run = data.run;
    this.start = start;
    this.stepTimeout = stepTimeout;
    this.heartbeatTimeout = heartbeatTimeout;
    this.live = data.history.length === 0;
  }

  protocol(message: string): ProtocolError {
    this.fatal ??= message;
    return new ProtocolError(message);
  }

  /** Makes a call of the code. `INVALID` or `VALUE_TOO_LARGE` for a call carrying the code's own
   * names or values is the code's argument and goes back to it; `INVALID` for any other call
   * blocks the run with it, as trying again gives the same; any other core error is fatal to the
   * replay. */
  call(call: run.Call): run.Called {
    if (this.closed) throw new ProtocolError("a call of the code after its replay ended");
    if (this.diverged !== undefined) throw new NonDeterminism(this.diverged);
    // § one vkpvtd54g.a@j62g6
    if (this.tooLarge) throw new HistoryTooLarge(TOO_LARGE);
    let called: run.Called;
    try {
      called = this.machine.call(call, time(this.clock.now()));
    } catch (e) {
      if (e instanceof NonDeterminism) {
        this.diverged = `${e.message}; ${REPLAY_HINT}`;
        this.abandoned = true;
        this.waits = [];
        throw new NonDeterminism(this.diverged);
      }
      // Only a history limit passed live ends the run while its code still runs: the core
      // recorded the end, which the next `next` commits.
      // § vkpvtd54g.a@fpfnh
      if (e instanceof CoreError && e.kind === "ENDED") {
        this.tooLarge = true;
        this.abandoned = true;
        this.waits = [];
        throw new HistoryTooLarge(TOO_LARGE);
      }
      const named = NAMED.has(call.call.case ?? "");
      if (e instanceof CoreError && e.kind === "INVALID") {
        if (!named) this.codeFailure ??= failureOf(new InvalidArgument(e.detail));
        throw new InvalidArgument(e.detail);
      }
      if (e instanceof ValueTooLarge && named) throw e;
      this.fatal ??= e instanceof Error ? e.message : String(e);
      throw e;
    }
    this.live = called.live;
    if (called.called.case === "failed") throw errorFromFailure(called.called.value);
    return called;
  }

  /** Makes a call answered at once with `expected`, and returns its answer. */
  expect<K extends keyof Answers>(call: run.Call, expected: K): Answers[K] {
    const answer = this.call(call).called;
    if (answer.case !== expected) {
      throw this.protocol(`${call.call.case} answered ${answer.case}, not ${expected}`);
    }
    return answer.value as Answers[K];
  }

  /** Makes a call and returns the promise of its value: settled at once, or by a later
   * `resolve`. A pending wait is satisfied once `predicate` holds. */
  future<T>(call: run.Call, decode: Decode, spec?: StepSpec, predicate?: Predicate): Promise<T> {
    return this.#answered(this.call(call), call, decode, spec, predicate);
  }

  /** Calls a poll; `undefined` where the history was recorded before polls were. Once `signal`
   * aborts, as for the branch of a race that lost, it tries no more and is rejected with the reason
   * of the signal. */
  poll<T>(
    call: run.Call,
    decode: Decode,
    spec: StepSpec,
    signal?: AbortSignal,
  ): Promise<T> | undefined {
    const called = this.call(call);
    if (called.called.case === "done") return undefined;
    const answer = this.#answered<T>(called, call, decode, spec);
    const id = called.called.value;
    if (signal === undefined || typeof id !== "bigint") return answer;
    return new Promise<T>((resolve, reject) => {
      // § one t8rxbacfw.c@saa64
      const giveUp = () => {
        if (!this.closed) {
          try {
            this.machine.call(makeCall({ case: "forget", value: id }), time(this.clock.now()));
          } catch (e) {
            // Of a run that diverged or ended meanwhile, nothing is tried anymore.
            if (!(e instanceof CoreError || e instanceof NonDeterminism)) throw e;
          }
        }
        reject(signal.reason);
      };
      signal.addEventListener("abort", giveUp, { once: true });
      const settled = () => signal.removeEventListener("abort", giveUp);
      answer.then(
        (value) => {
          settled();
          resolve(value);
        },
        (error) => {
          settled();
          reject(error);
        },
      );
    });
  }

  #answered<T>(
    called: run.Called,
    call: run.Call,
    decode: Decode,
    spec?: StepSpec,
    predicate?: Predicate,
  ): Promise<T> {
    const answer = called.called;
    if (spec !== undefined) {
      if (called.occurrence === undefined) {
        throw this.protocol("step call answered without its occurrence");
      }
      if (answer.case === "pending" && call.call.case === "step") {
        const name = call.call.value.name;
        // A retry keeps the keys of the failed run it resumes, for its half-done effects.
        // § one b1cj6wtk9.a@3rys0
        const key = `${this.start.line ?? this.run}/${name}/${called.occurrence}`;
        // A step without a retry policy has one attempt (I-6).
        const maxAttempts = call.call.value.options?.retry?.maxAttempts ?? 1;
        const heartbeatMs = spec.heartbeatMs;
        this.steps.set(answer.value, { body: spec.body, name, key, maxAttempts, heartbeatMs });
        if (spec.undo !== undefined) this.undos.set(answer.value, spec.undo);
      }
    }
    switch (answer.case) {
      case "pending": {
        const id = answer.value;
        if (predicate !== undefined) this.waits.push([id, predicate]);
        return handled(
          new Promise<T>((resolve, reject) => {
            this.slots.set(id, { resolve: resolve as (v: unknown) => void, reject, decode });
          }),
        );
      }
      case "value":
        return handled(settle(decode, answer.value) as Promise<T>);
      case "done":
        return Promise.resolve(undefined as T);
      // A child the core knows, whose handle `decode` makes of its chain alone.
      case "run":
        return handled(settle(decode, undefined) as Promise<T>);
      default:
        throw this.protocol(`unexpected answer ${answer.case} to ${call.call.case}`);
    }
  }

  receivesOf(name: string): Receives {
    let counts = this.receives.get(name);
    if (counts === undefined) {
      counts = { delivered: 0, taken: 0, bound: false, plain: 0, timed: 0 };
      this.receives.set(name, counts);
    }
    return counts;
  }

  failCode(failure: Failure): void {
    this.codeFailure ??= failure;
  }

  /** Tells the core that the code stopped on a bug: nothing of it runs any more. */
  stop(failure: Failure): void {
    this.waits = [];
    this.call(makeCall({ case: "block", value: failure }));
  }

  /** Binds `handler` to `names`: the messages consumed so far first, then each new one. With
   * `counts`, they stay unread: a compression carries those no `receive` took. */
  bind(names: string[], handler: Handler, counts = false): void {
    const past = this.expect(makeCall({ case: "bind", value: { names, counts } }), "messages");
    // § aeby9bgqd@1gjvc
    try {
      for (const m of past.messages) handler(m);
    } catch (e) {
      if (e instanceof Failed) this.failCode(e.failure);
      throw e;
    }
    for (const name of names) {
      const bound = this.handlers.get(name);
      if (bound === undefined) this.handlers.set(name, [handler]);
      else bound.push(handler);
    }
  }

  /** Hands a message to the handlers of its name, in the order they were bound. */
  deliver(message: run.Message): void {
    if (this.abandoned) return;
    for (const handler of [...(this.handlers.get(message.name) ?? [])]) {
      try {
        handler(message);
      } catch (e) {
        if (!(e instanceof Failed)) throw e;
        this.failCode(e.failure);
        return;
      }
    }
  }

  /** Tells the run machine of every wait whose predicate now holds. */
  evaluateWaits(): void {
    // § k3zma9hjs.a@tw3y6
    if (this.abandoned) return;
    const pending: [bigint, Predicate][] = [];
    for (const [call, predicate] of this.waits) {
      let held: boolean;
      try {
        held = Boolean(predicate());
      } catch (e) {
        const message = `a waitUntil predicate: ${messageOf(e)}`;
        this.failCode({ type: typeName(e), message, retryable: false });
        return;
      }
      if (held) this.machine.satisfied(call);
      else pending.push([call, predicate]);
    }
    this.waits = pending;
  }

  resolve(r: run.Next_Resolve): void {
    const slot = this.slots.get(r.call);
    if (slot === undefined) throw new ProtocolError(`resolve of unknown call ${r.call}`);
    this.slots.delete(r.call);
    this.steps.delete(r.call);
    this.waits = this.waits.filter(([call]) => call !== r.call);
    if (this.abandoned) return;
    const resolution = r.resolution?.resolution;
    switch (resolution?.case) {
      case "value":
        settle(slot.decode, resolution.value).then(slot.resolve, slot.reject);
        return;
      case "error":
        slot.reject(errorFromFailure(resolution.value));
        return;
      case "cancelled":
        slot.reject(new Cancelled(resolution.value));
        return;
      default:
        throw new ProtocolError(`empty resolution of call ${r.call}`);
    }
  }

  stepEnded(call: bigint, attempt: number, outcome: run.Outcome, charges: layout.Amount[]): void {
    this.machine.stepEnded(call, attempt, outcome, charges, time(this.clock.now()));
  }

  arrived(messages: run.InboxMessage[], cost: layout.Cost): void {
    this.machine.arrived(messages, cost);
  }

  interrupted(messages: run.InboxMessage[]): void {
    this.machine.interrupted(messages);
  }

  next(): run.Next {
    const next = this.machine.next(time(this.clock.now()));
    this.live = next.live;
    return next;
  }
}
