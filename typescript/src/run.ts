// A handle on a chain (I-17): `send`, `result`, `status`, `read`, `history`, `retry` and `cancel`
// act on its last run.

import { create } from "@bufbuild/protobuf";
import type { Context } from "./context.ts";
import { type Changes, changesOf, type HistoryEvent, historyEvent, notAtRest } from "./copies.ts";
import { type Budget, budgetProto } from "./cost.ts";
import { Duration, delay, MAX_TIMER_MS } from "./durations.ts";
import {
  type Failure,
  InvalidArgument,
  onlyOptions,
  ProtocolError,
  RunBlocked,
  RunEnded,
  RunFailed,
  RunNotFound,
  runFailedCause,
  StoreError,
  WaitTimeout,
} from "./errors.ts";
import { checkKey, checkSentName } from "./names.ts";
import { ObserverRaised } from "./observe.ts";
import { outcomeOf, type Read, type runPlan } from "./plan.ts";
import { decodeValue, encodeMessage, failureFrom, jsonValue, layout, plan } from "./proto.ts";
import { abandonedOn } from "./stores/attempts.ts";
import { type Changed, listingChanged } from "./stores/s3.ts";
import { type Store, StoreFailure } from "./stores/store.ts";
import type { AnyWorkflow } from "./workflow.ts";

/** One typed publication shared by a workflow and its readers. */
export function projection<T>(key: string) {
  // § px8dv58y7.a@4gnt9
  checkKey("published key", key);
  return Object.freeze({
    publish(context: Context, value: T): void {
      context.publish(key, value);
    },
    read<O>(run: Run<O>): Promise<T | undefined> {
      return run.read<T>(key);
    },
  });
}

export type RunStatus =
  "pending" | "running" | "suspended" | "blocked" | "completed" | "failed" | "cancelled";

const ENDS = new Map<layout.Status, RunStatus>([
  [layout.Status.COMPLETED, "completed"],
  [layout.Status.FAILED, "failed"],
  [layout.Status.CANCELLED, "cancelled"],
]);

const STATUSES: (RunStatus | undefined)[] = [
  undefined,
  "pending",
  "running",
  "suspended",
  "completed",
  "failed",
  "cancelled",
  undefined,
  "blocked",
];

/** What a handle needs of its namespace. */
export interface Namespace {
  readonly store: Store;
  /** `read` answers the plan's get of its key; `signal` stops the plan before its next store
   * step. */
  plan(input: plan.PlanInput, read?: Read, signal?: AbortSignal): ReturnType<typeof runPlan>;
  /** Wakes the workers of this process serving `workflow`. */
  wake(workflow: string): void;
  /** Rejected with the error of the next worker of the namespace that dies. */
  died(): Promise<never>;
  /** Told the ends the workers of the namespace write. */
  readonly ends: Ends;
  now(): layout.Time;
  ulid(ms: number): string;
}

/** The waits for the end of a run, by the head they wait on. */
export class Ends {
  readonly #waits = new Map<string, Set<() => void>>();

  /** Calls `wake` at each end written at `key`, until the function returned is called. */
  watch(key: string, wake: () => void): () => void {
    const waits = this.#waits.get(key) ?? new Set();
    this.#waits.set(key, waits.add(wake));
    return () => {
      waits.delete(wake);
      if (waits.size === 0) this.#waits.delete(key);
    };
  }

  tell(key: string): void {
    for (const wake of this.#waits.get(key) ?? []) wake();
  }
}

/** Aborts `controller` with `reason()` once `deadline` of `performance.now()` passed, past the
 * longest timer; the function returned disarms it. */
function abortAt(controller: AbortController, deadline: number, reason: () => Error): () => void {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const arm = () => {
    const left = deadline - performance.now();
    timer = setTimeout(
      () => (performance.now() >= deadline ? controller.abort(reason()) : arm()),
      Math.min(Math.max(0, left), MAX_TIMER_MS),
    );
  };
  arm();
  return () => clearTimeout(timer);
}

/** `listingChanged` until `signal`, its failure the caller's `StoreError`. */
async function changed(
  store: Store,
  key: string,
  etag: string | undefined,
  ending: boolean,
  signal: AbortSignal,
): Promise<Changed> {
  try {
    return await listingChanged(store, key, etag, ending, signal);
  } catch (e) {
    if (e instanceof ObserverRaised) throw e.error;
    throw e instanceof StoreFailure ? new StoreError(e.message) : e;
  }
}

export interface SendOptions {
  /** Delivered once per id; a ULID when none is given. */
  readonly id?: string;
}

export interface RetryOptions {
  /** The retry's budget; the ended run's when not given. */
  readonly budget?: Budget;
  /** A reset: how many events of the last run's `history()` the new run replays, from the
   * first, for a run ended completed, failed or cancelled. */
  readonly keep?: number;
}

export interface ResultOptions {
  /** `WaitTimeout` once it passes first. */
  readonly timeout?: Duration;
  /** The longest wait between two polls, whose interval doubles up to it, 30 s when not given;
   * a store whose listings wait does not poll. */
  readonly maxInterval?: Duration;
  /** `RunBlocked` once the run is blocked by an error of its code, at once if it is already;
   * without it, the wait goes on until a fix is deployed. */
  readonly raiseOnBlock?: boolean;
}

/** `raiseOnBlock`, checked; false when not given. */
export function raisesOnBlock(raiseOnBlock: unknown): boolean {
  if (raiseOnBlock !== undefined && typeof raiseOnBlock !== "boolean") {
    throw new InvalidArgument(`raiseOnBlock is a boolean, not ${raiseOnBlock}`);
  }
  return raiseOnBlock === true;
}

/** How long before its timeout, at most, a `result` reads whether the run is blocked. */
const LAST_LOOK_MS = 500;

/** The longest wait between two polls of `result`, in ms. */
export function maxIntervalMs(maxInterval: unknown): number {
  // § one y025f8qen@dnewz
  if (maxInterval === undefined) return 30_000;
  if (!(maxInterval instanceof Duration) || maxInterval.ms <= 0) {
    throw new InvalidArgument(`maxInterval is a positive Duration, not ${maxInterval}`);
  }
  return maxInterval.ms;
}

function text(value: unknown, what: string): string {
  if (typeof value !== "string") throw new InvalidArgument(`${what} is a string, not ${value}`);
  return value;
}

/** A send's outcome to `chain`: the workers serving its run woken when it was accepted, else its
 * error thrown. */
export function sentOutcome(
  outcome: plan.Sent,
  chain: string,
  wake: (workflow: string) => void,
): void {
  const sent = outcome.sent;
  switch (sent.case) {
    case "accepted":
      wake(sent.value.workflow);
      return;
    case "refused": {
      const how = ENDS.get(sent.value.status);
      if (how === undefined) throw new ProtocolError(`send refused by a run ${sent.value.status}`);
      throw new RunEnded(`run ${sent.value.run} has ended, ${how}`);
    }
    case "noChain":
      throw new RunNotFound(chain);
    case "failed":
      throw new StoreError(sent.value.message);
    default:
      throw new ProtocolError("empty send outcome");
  }
}

/** The chain's end, or its last run while it has none. */
export type Ended =
  { done: false; run: string; resultKey: string } | { done: true; value: unknown };

let endedOf: (run: Run, last: string | undefined) => Promise<Ended>;

/** The chain's end, or its last run while it has none, read once. */
export function ended(run: Run, last?: string): Promise<Ended> {
  return endedOf(run, last);
}

let raiseBlockOf: (run: Run) => Promise<void>;
let timedOutOf: (run: Run, timeout: Duration) => Promise<WaitTimeout>;

/** Throws `RunBlocked` if the run is blocked, read once. */
export function raiseIfBlocked(run: Run): Promise<void> {
  return raiseBlockOf(run);
}

/** The `WaitTimeout` of a run that did not end within `timeout`, naming what blocks it, read once. */
export function timedOut(run: Run, timeout: Duration): Promise<WaitTimeout> {
  return timedOutOf(run, timeout);
}

/** A handle on a chain: `run.chain`; its actions reach the chain's last run. */
export class Run<O = unknown> {
  readonly workflow: AnyWorkflow;
  readonly chain: string;
  readonly #ns: Namespace;

  constructor(ns: Namespace, workflow: AnyWorkflow, chain: string) {
    this.#ns = ns;
    this.workflow = workflow;
    this.chain = chain;
  }

  static {
    endedOf = (run, last) => run.#ended(last);
    raiseBlockOf = async (run) => run.#raiseBlocked(await run.#state());
    timedOutOf = async (run, timeout) => run.#timedOut(timeout, await run.#blocked());
  }

  toString(): string {
    return `run ${this.chain} of ${this.workflow.name}`;
  }

  #notFound(): RunNotFound {
    // § one hnjtggsx7.a@w6mcx
    return new RunNotFound(this.chain);
  }

  /** Sends a message, delivered once per `id`. */
  async send(name: string, value?: unknown, options: SendOptions = {}): Promise<void> {
    onlyOptions(options, ["id"], "send");
    const at = this.#ns.now();
    const chain = checkKey("run id", this.chain);
    const id = options.id === undefined ? undefined : checkKey("message id", options.id);
    // § wtwx1e769@wmd31
    const ord = this.#ns.ulid(Number(at.ms));
    const send = {
      prefix: "",
      chain,
      name: checkSentName(name),
      // § one h8wg39cct.a@k3d95
      value: jsonValue(encodeMessage(value)),
      // § one wtwx1e769.a@0hx4r
      id: id ?? ord,
      now: at,
      ord,
    };
    // § end wtwx1e769
    await this.#sent(create(plan.PlanInputSchema, { plan: { case: "send", value: send } }));
  }

  /** Cancels the run: it throws `Cancelled` at every call it is blocked on. */
  async cancel(reason: string): Promise<void> {
    const at = this.#ns.now();
    const chain = checkKey("run id", this.chain);
    const why = text(reason, "a reason");
    // § wtwx1e769.c@6wndt
    const ord = this.#ns.ulid(Number(at.ms));
    const cancel = {
      prefix: "",
      chain,
      reason: why,
      id: ord,
      now: at,
      ord,
    };
    // § end wtwx1e769.c
    await this.#sent(create(plan.PlanInputSchema, { plan: { case: "cancel", value: cancel } }));
  }

  async #sent(input: plan.PlanInput): Promise<void> {
    const sent = outcomeOf("send", await this.#ns.plan(input), "sent");
    sentOutcome(sent, this.chain, (workflow) => this.#ns.wake(workflow));
  }

  /** The chain's state as `status` reads it, one get of its head. */
  async #state(signal?: AbortSignal): Promise<plan.RunState_Of> {
    const value = {
      prefix: "",
      chain: checkKey("run id", this.chain),
      now: this.#ns.now(),
    };
    const input = create(plan.PlanInputSchema, { plan: { case: "status", value } });
    const state = outcomeOf(
      "status",
      await this.#ns.plan(input, undefined, signal),
      "status",
    ).state;
    if (state.case === "noChain") throw this.#notFound();
    if (state.case === "failed") throw new StoreError(state.value.message);
    if (state.case !== "status") throw new ProtocolError("an empty run state");
    return state.value;
  }

  /** Throws `RunBlocked` if a bug of its code blocks the run that `state` reads. */
  #raiseBlocked({ run, blocked }: { run: string; blocked?: layout.Blocked | undefined }): void {
    if (blocked === undefined) return;
    // § hzew2nw4v.a@amjj0
    if (blocked.error === undefined || blocked.retryAt === undefined) {
      throw new ProtocolError(`run ${run} blocked without its error`);
    }
    throw new RunBlocked(run, failureFrom(blocked.error), new Date(Number(blocked.retryAt.ms)));
  }

  async #blocked(signal?: AbortSignal): Promise<Failure | undefined> {
    const error = (await this.#state(signal)).blocked?.error;
    return error === undefined ? undefined : failureFrom(error);
  }

  #timedOut(timeout: Duration | undefined, blocked: Failure | undefined): WaitTimeout {
    // § hzew2nw4v.b@8ftw4
    return new WaitTimeout(`run ${this.chain} did not end within ${timeout}`, blocked);
  }

  async status(): Promise<RunStatus> {
    const status = STATUSES[(await this.#state()).status];
    if (status === undefined) throw new ProtocolError("unspecified run status");
    return status;
  }

  /** The id of the worker whose lease on the chain's head is live, running or lingering, else
   * `undefined`: where a deployment that routes each chain's wakeups to one process forwards
   * one. */
  async holder(): Promise<string | undefined> {
    return (await this.#state()).holder;
  }

  /** The last value published under `key` by any run of the chain, `undefined` if none. */
  async read<T = unknown>(key: string): Promise<T | undefined> {
    // § one px8dv58y7.a@86xa9
    const value = {
      prefix: "",
      chain: checkKey("run id", this.chain),
      key: checkKey("published key", key),
    };
    const input = create(plan.PlanInputSchema, { plan: { case: "read", value } });
    const read = outcomeOf("read", await this.#ns.plan(input), "read").read;
    if (read.case === "none") return undefined;
    if (read.case === "failed") throw new StoreError(read.value.message);
    if (read.case !== "value") throw new ProtocolError("empty read outcome");
    return decodeValue(read.value) as T;
  }

  /** The events of the chain's last run as its replay reads them, a retry's including those of
   * the failed run it resumes. */
  async history(): Promise<HistoryEvent[]> {
    const value = { prefix: "", chain: checkKey("run id", this.chain) };
    const input = create(plan.PlanInputSchema, { plan: { case: "history", value } });
    const history = outcomeOf("history", await this.#ns.plan(input), "history").history;
    if (history.case === "noChain") throw this.#notFound();
    if (history.case === "failed") throw new StoreError(history.value.message);
    if (history.case !== "events") throw new ProtocolError("empty history outcome");
    return history.value.events.map(historyEvent);
  }

  /** Follow nonempty change pages through retries and resets, until the caller stops. */
  async *watch(
    cursor?: string,
    options: { interval?: Duration; signal?: AbortSignal } = {},
  ): AsyncGenerator<Changes> {
    // § cbry7zn19@n94dz
    const { interval, signal } = options;
    const ms = interval === undefined ? 1000 : interval.ms;
    if (!Number.isSafeInteger(ms) || ms < 1 || ms > MAX_TIMER_MS)
      throw new InvalidArgument("invalid watch interval");
    while (!signal?.aborted) {
      const page = await this.changes(cursor);
      if (signal?.aborted) return;
      cursor = page.cursor;
      if (page.items.length || page.gap) {
        yield page;
        continue;
      }
      const timer = delay(ms);
      signal?.addEventListener("abort", timer.cancel, { once: true });
      await timer.promise;
      signal?.removeEventListener("abort", timer.cancel);
    }
  }

  /** The events the chain recorded since `cursor`, the `cursor` of an earlier call, or since its
   * first run without one, through its compressions, retries and resets. One read, and one more for
   * each run the chain left since. `InvalidArgument` for a cursor of another chain. */
  async changes(cursor?: string): Promise<Changes> {
    if (cursor !== undefined && typeof cursor !== "string") {
      throw new InvalidArgument(`a cursor is a string, not ${cursor}`);
    }
    const value = {
      prefix: "",
      chain: checkKey("run id", this.chain),
      ...(cursor === undefined ? {} : { since: cursor }),
    };
    const input = create(plan.PlanInputSchema, { plan: { case: "changes", value } });
    const changes = outcomeOf("changes", await this.#ns.plan(input), "changes").changes;
    if (changes.case === "noChain") throw this.#notFound();
    if (changes.case === "notOfChain") throw new InvalidArgument(changes.value);
    if (changes.case === "failed") throw new StoreError(changes.value.message);
    if (changes.case !== "since") throw new ProtocolError("empty changes outcome");
    return changesOf(changes.value);
  }

  /** The chain as one JSON text, which `Substantial.import` takes: the start and the events of its
   * last run, its published values, its unread messages, and the same of each child it still waits
   * on. It holds no lease and no queue, and is kept as it is: an import refuses a text that
   * changed. For the chain and for each of these children, a read of the head and a listing of its
   * messages, and a read of each message found there.
   *
   * `NotAtRest` while a worker runs the chain or one of these children: `Worker.settle` first. */
  async snapshot(): Promise<string> {
    const value = { prefix: "", chain: checkKey("run id", this.chain), now: this.#ns.now() };
    const input = create(plan.PlanInputSchema, { plan: { case: "snapshot", value } });
    const taken = outcomeOf("snapshot", await this.#ns.plan(input), "snapshot").snapshot;
    if (taken.case === "noChain") throw this.#notFound();
    if (taken.case === "notAtRest") throw notAtRest(taken.value);
    if (taken.case === "failed") throw new StoreError(taken.value.message);
    if (taken.case !== "taken") throw new ProtocolError("empty snapshot outcome");
    return taken.value;
  }

  /** Retries the chain's last run, which failed: a new run replays its history without the
   * failure, so its successful steps keep their values and the failed step runs again. It keeps
   * the failed run's budget and its cost so far, unless `budget` gives another; a second retry of
   * the same failed run with another budget is `InvalidArgument`. */
  async retry(options: RetryOptions = {}): Promise<void> {
    onlyOptions(options, ["budget", "keep"], "retry");
    const { keep } = options;
    if (keep !== undefined && !(Number.isSafeInteger(keep) && keep >= 0)) {
      throw new InvalidArgument(`keep is a non-negative integer, not ${keep}`);
    }
    const value = {
      prefix: "",
      chain: checkKey("run id", this.chain),
      now: this.#ns.now(),
      ...(options.budget === undefined ? {} : { budget: budgetProto(options.budget) }),
      ...(keep === undefined ? {} : { keep: BigInt(keep) }),
    };
    const input = create(plan.PlanInputSchema, { plan: { case: "retry", value } });
    const retried = outcomeOf("retry", await this.#ns.plan(input), "retried").retried;
    switch (retried.case) {
      case "created":
      case "existing":
        this.#ns.wake(retried.value.workflow);
        return;
      case "notRetryable":
        throw new InvalidArgument(retried.value.message);
      case "noChain":
        throw this.#notFound();
      case "failed":
        throw new StoreError(retried.value.message);
      default:
        throw new ProtocolError("empty retry outcome");
    }
  }

  /** The value the chain ended with, waited for through its continuations; throws `RunFailed`
   * if it failed or was cancelled, and the error of a worker of this namespace that dies
   * meanwhile. A run blocked by an error of its code has not ended: the wait goes on until a fix is
   * deployed, or with `raiseOnBlock` throws `RunBlocked`. Polls double their interval up to
   * `maxInterval`. */
  async result(options: ResultOptions = {}): Promise<O> {
    onlyOptions(options, ["timeout", "maxInterval", "raiseOnBlock"], "result");
    const { timeout } = options;
    if (timeout !== undefined && !(timeout instanceof Duration)) {
      throw new InvalidArgument(`timeout is a Duration, not ${timeout}`);
    }
    const cap = maxIntervalMs(options.maxInterval);
    const raises = raisesOnBlock(options.raiseOnBlock);
    const deadline = timeout === undefined ? undefined : performance.now() + timeout.ms;
    let blocked: Failure | undefined;
    const timedOut = () => this.#timedOut(timeout, blocked);
    // Cuts the whole wait at the deadline: the read or listing in flight is abandoned, and no
    // other starts.
    // § hnjtggsx7@1004c
    const cut = new AbortController();
    const expired = new Promise<never>((_, reject) => {
      cut.signal.addEventListener("abort", () => reject(cut.signal.reason), { once: true });
    });
    expired.catch(() => {});
    const disarm = deadline === undefined ? () => {} : abortAt(cut, deadline, timedOut);
    // What blocks the run just before the deadline, which cuts this read as any other.
    const look =
      timeout === undefined
        ? undefined
        : delay(timeout.ms - Math.min(LAST_LOOK_MS, timeout.ms / 2));
    const looked = (look?.promise ?? new Promise<void>(() => {})).then(async () => {
      if (cut.signal.aborted) return;
      try {
        blocked = await abandonedOn(cut.signal, () => this.#blocked(cut.signal));
      } catch (e) {
        if (!(cut.signal.aborted || e instanceof StoreError || e instanceof RunNotFound)) throw e;
      }
    });
    // An error of the observer fails the wait, as at any other read.
    const failed = new Promise<never>((_, reject) => {
      looked.catch(reject);
    });
    try {
      return await Promise.race([
        abandonedOn(cut.signal, () =>
          this.#wait(cap, raises, deadline, timedOut, cut.signal, expired),
        ),
        expired,
        failed,
      ]);
    } finally {
      look?.cancel();
      disarm();
      cut.abort();
    }
    // § end hnjtggsx7
  }

  async #wait(
    cap: number,
    raises: boolean,
    deadline: number | undefined,
    timedOut: () => WaitTimeout,
    signal: AbortSignal,
    expired: Promise<never>,
  ): Promise<O> {
    const died = this.#ns.died();
    // § y025f8qen@weeq4
    let wait = Math.min(10, cap);
    // § end y025f8qen
    let last: string | undefined;
    let etag: string | undefined;
    let head: Read | undefined;
    let ended: Exclude<Ended, { done: true }> | undefined;
    /** A wait that ends on the same etag saw no write of the head: no read. */
    let same = false;
    /** Whether a worker of this namespace wrote the end since the last read. */
    let written = false;
    let wake = () => {};
    let unwatch: (() => void) | undefined;
    try {
      for (;;) {
        // § y025f8qen@23aqd
        if (!same || ended === undefined) {
          // § y025f8qen.b@ztcw8
          const read = await this.#ended(last, head, signal);
          head = undefined;
          if (read.done) return read.value as O;
          // § end y025f8qen.b
          ended = read;
          last = ended.run;
          // § one y025f8qen.j@0n271
          if (raises) this.#raiseBlocked(ended);
        }
        same = false;
        const { resultKey } = ended;
        // An end written since the read above is seen by the next one, which the first wait is too
        // short to hold back.
        unwatch ??= this.#ns.ends.watch(resultKey, () => {
          written = true;
          wake();
        });
        const left =
          deadline === undefined ? Number.POSITIVE_INFINITY : deadline - performance.now();
        if (left <= 0) throw timedOut();
        const { store } = this.#ns;
        // § y025f8qen.h@srq3n
        const pause = delay(store.capabilities.wait ? left : Math.min(wait, left));
        // Ends the waiting listings once the race is settled, as Python cancels them.
        const settled = new AbortController();
        const told = new Promise<void>((resolve) => {
          wake = resolve;
          if (written) resolve();
        });
        const ends: Promise<unknown>[] = [pause.promise, died, expired, told];
        if (store.capabilities.wait) {
          // The first listing waits for nothing: it takes the etag the next one waits on, and the
          // read after it sees any commit that landed before it.
          const over = AbortSignal.any([settled.signal, signal]);
          const listed = changed(store, resultKey, etag, !raises, over);
          ends.push(
            listed.then((next) => {
              same = next.etag === etag;
              etag = next.etag;
              // § y025f8qen.f@spaev
              // A head from a listing that saw no change could reach a read the deadline forces.
              head = same || next.value === undefined ? undefined : [resultKey, next.value];
            }),
          );
        } else wait = Math.min(wait * 2, cap);
        // § end y025f8qen.h
        try {
          await Promise.race(ends);
        } finally {
          pause.cancel();
          settled.abort();
        }
        if (written) {
          // § y025f8qen.i@b14y6
          written = false;
          same = false;
          // The listing may have answered with the head before the end.
          head = undefined;
        }
      }
    } finally {
      unwatch?.();
    }
  }

  /** The chain's end, or its last run while it has none: `last` is the run the poll before
   * answered, whose `result` alone the core then gets. `read` is a key's value already read,
   * which answers the plan's get of that key. */
  async #ended(last: string | undefined, read?: Read, signal?: AbortSignal): Promise<Ended> {
    const value = {
      prefix: "",
      chain: checkKey("run id", this.chain),
      run: last,
    };
    const input = create(plan.PlanInputSchema, { plan: { case: "result", value } });
    const result = outcomeOf("result", await this.#ns.plan(input, read, signal), "result").result;
    switch (result.case) {
      case "notEnded":
        return { done: false, ...result.value };
      // § one hnjtggsx7.a@et9gz
      case "noChain":
        throw this.#notFound();
      case "failed":
        throw new StoreError(result.value.message);
      case "ended":
        break;
      default:
        throw new ProtocolError("empty result outcome");
    }
    const { run, result: r } = result.value;
    if (r === undefined) throw new ProtocolError(`ended ${run} without its result`);
    if (r.status === layout.Status.COMPLETED) return { done: true, value: decodeValue(r.value) };
    if (r.status === layout.Status.FAILED && r.error !== undefined) {
      const error = failureFrom(r.error);
      throw new RunFailed(run, "failed", error, runFailedCause(error.type, error.details));
    }
    if (r.status === layout.Status.CANCELLED) {
      const failure = { type: "Cancelled", message: r.reason, retryable: false };
      throw new RunFailed(run, "cancelled", failure, undefined);
    }
    throw new ProtocolError(`result of ${run} with status ${r.status}`);
  }
}
