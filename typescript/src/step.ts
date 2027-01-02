// Steps (I-6): the declared step, the step call, its attempts, and the step key.
import { AsyncLocalStorage } from "node:async_hooks";
import { create } from "@bufbuild/protobuf";
import { type Clock, late } from "./clock.ts";
import { MAX } from "./cost.ts";
import { Duration } from "./durations.ts";
import { Abandoned, InvalidArgument, messageOf, NotInWorkflow, typeName } from "./errors.ts";
import { checkStepName } from "./names.ts";
import { capped, decodeValue, jsonText, jsonValue, layout, run } from "./proto.ts";
import {
  current,
  type Decode,
  makeCall,
  type Shared,
  type StepBody,
  type StepSpec,
} from "./scheduler.ts";
import { Permanent, type Retry, retryPolicy } from "./workflow.ts";

/** The attempt running: its key, its signal, and what it charged so far, in call order. */
const attempts = new AsyncLocalStorage<{
  key: string;
  signal: AbortSignal;
  charges: layout.Amount[];
  beat: () => void;
}>();
/** The saga the steps called here belong to, set by `c.saga`. */
export const sagaScope: AsyncLocalStorage<bigint> = new AsyncLocalStorage<bigint>();

/** `<run>/<step>/<occurrence>`, the same for every attempt and replay of the step running. */
export function stepKey(): string {
  const running = attempts.getStore();
  if (running === undefined) throw new NotInWorkflow("stepKey is called inside a step");
  return running.key;
}

/** The signal of the attempt running, aborted once it is abandoned: a cancel resolved its call,
 * its timeout passed, its worker died, or its worker shut down past its grace. JavaScript cannot
 * stop a body: pass it to `fetch`, timers and SDK calls, else the body runs to its end, its
 * outcome dropped. */
export function stepSignal(): AbortSignal {
  const running = attempts.getStore();
  if (running === undefined) throw new NotInWorkflow("stepSignal is called inside a step");
  return running.signal;
}

/** Tells the worker that the step attempt running is alive: a step with a `heartbeatTimeout`
 * fails its attempt with a retryable `StepTimeout` once that long passed without one. Throws
 * `Abandoned` once the worker abandoned the attempt, as `stepSignal()` is aborted, so that a body
 * that cannot pass the signal on unwinds at its next heartbeat. */
export function heartbeat(): void {
  // § vvp37rp40.a@t4j6v
  const running = attempts.getStore();
  if (running === undefined) throw new NotInWorkflow("heartbeat is called inside a step");
  if (running.signal.aborted) {
    // § vvp37rp40.c@qkxjr
    throw new Abandoned();
  }
  running.beat();
}

/** Adds `nano` nano-units of `currency` to the charges of the step attempt running, recorded with
 * its outcome and counted in the run's cost; a currency outside ISO 4217 fails the step at once
 * with `InvalidArgument`, once the attempt ended. `nano` is a bigint from 0n to 2n ** 63n - 1n. */
export function charge(currency: string, nano: bigint): void {
  const running = attempts.getStore();
  if (running === undefined) throw new NotInWorkflow("charge is called inside a step");
  if (typeof currency !== "string") {
    throw new InvalidArgument(`a currency is a string, not ${String(currency)}`);
  }
  // § one cvnf47vy8.a@s3r0k
  if (typeof nano !== "bigint" || nano < 0n || nano > MAX) {
    const shown = typeof nano === "bigint" ? `${nano}n` : String(nano);
    throw new InvalidArgument(`a charge is a bigint from 0n to ${MAX}n, not ${shown}`);
  }
  // § one cvnf47vy8@d2tn9
  running.charges.push(create(layout.AmountSchema, { currency, nano }));
}

interface CommonOptions<T> {
  /** None means one attempt. */
  readonly retry?: Retry;
  /** Per attempt, the step's undo's too; the attempt fails with a retryable `StepTimeout`. It
   * wins over the workflow's `stepTimeout` and the worker's, larger or smaller. */
  readonly timeout?: Duration;
  /** The longest an attempt may go without `s.heartbeat()`, the step's undo's too, over the
   * workflow's `heartbeatTimeout`: an attempt silent for longer fails with a retryable
   * `StepTimeout`. None unless set. */
  readonly heartbeatTimeout?: Duration;
  /** Turns the recorded JSON into the value the code sees, the first time too. */
  readonly decode?: (value: unknown) => T | PromiseLike<T>;
}

export interface StepOptions<T> extends CommonOptions<T> {
  /** Takes the step's value; a rollback runs it. */
  readonly undo?: (value: NoInfer<T>) => unknown;
}

export interface DeclaredStepOptions<A extends unknown[], T> extends CommonOptions<T> {
  /** Takes the step's value then its arguments; a rollback runs it. */
  readonly undo?: (value: NoInfer<T>, ...args: { [I in keyof A]: NoInfer<A[I]> }) => unknown;
}

const KNOWN = new Set(["retry", "timeout", "heartbeatTimeout", "decode", "undo"]);

/** Checks the options of a step, declared or inline. */
export function checkOptions(options: DeclaredStepOptions<unknown[], unknown>): void {
  if (typeof options !== "object" || options === null) {
    throw new InvalidArgument("step options are an object");
  }
  for (const key of Object.keys(options)) {
    if (!KNOWN.has(key)) {
      throw new InvalidArgument(`unknown step option ${key}`);
    }
  }
  const { retry, timeout, heartbeatTimeout, decode, undo } = options;
  if (retry !== undefined) retryPolicy(retry);
  if (timeout !== undefined && !(timeout instanceof Duration)) {
    throw new InvalidArgument("timeout is a Duration");
  }
  if (
    heartbeatTimeout !== undefined &&
    !(heartbeatTimeout instanceof Duration && heartbeatTimeout.ms > 0)
  ) {
    throw new InvalidArgument("heartbeatTimeout is a positive Duration");
  }
  if (decode !== undefined && typeof decode !== "function") {
    throw new InvalidArgument("decode is a function");
  }
  if (undo !== undefined && typeof undo !== "function")
    throw new InvalidArgument("undo is a function");
}

/** The call of the step `name`, how its value is read, and what its attempts run. */
function stepCall(
  shared: Shared,
  name: string,
  fn: (...args: unknown[]) => unknown,
  args: unknown[],
  options: DeclaredStepOptions<unknown[], unknown>,
  poll?: { everyMs: bigint; timeoutMs: bigint },
): [run.Call, Decode, StepSpec] {
  if (typeof name !== "string") throw new InvalidArgument(`a step name is a string, not ${name}`);
  if (typeof fn !== "function") throw new InvalidArgument(`a step runs a function, not ${fn}`);
  const { retry, timeout, heartbeatTimeout, decode, undo } = options;
  const policy = retry === undefined ? undefined : retryPolicy(retry);
  const saga = sagaScope.getStore();
  // § one aym52h8ch@mbtv6
  const timeoutMs = BigInt((timeout ?? shared.stepTimeout).ms);
  const stepOptions = create(run.StepOptionsSchema, {
    undo: undo !== undefined,
    timeoutMs,
    ...(saga === undefined ? {} : { saga }),
    ...(policy === undefined ? {} : { retry: policy }),
    ...(poll === undefined ? {} : { poll }),
  });
  const call = makeCall({ case: "step", value: { name, options: stepOptions } });
  // § vjy5p3exq@7kjjy
  const fromJson = (json: unknown) => (decode === undefined ? json : decode(json));
  const decoded = (value: Parameters<typeof decodeValue>[0]) => fromJson(decodeValue(value));
  // § end vjy5p3exq
  const body: StepBody = () => fn(...args);
  // § vvp37rp40@yr7jt
  const heartbeatMs = (heartbeatTimeout ?? shared.heartbeatTimeout)?.ms;
  // § end vvp37rp40
  const undoSpec =
    undo === undefined
      ? undefined
      : {
          // § one a5c1mfs8d@2ppm3, vjy5p3exq@j6qma
          body: (value: unknown) => async () => undo(await fromJson(value), ...args),
          // § a5c1mfs8d.a@hg0pd
          retry: policy,
          timeoutMs,
          // § one vvp37rp40.b@906yh
          heartbeatMs,
        };
  return [call, decoded, { body, heartbeatMs, ...(undoSpec ? { undo: undoSpec } : {}) }];
}

/** Calls the step `name`: its occurrence is taken now, and its value comes from its attempts or
 * from the history. */
export function callStep<T>(
  shared: Shared,
  name: string,
  fn: (...args: unknown[]) => unknown,
  args: unknown[],
  options: DeclaredStepOptions<unknown[], unknown>,
): Promise<T> {
  // § one wv67rmrjm@pc3s0, vjy5p3exq@na5vd
  return shared.future<T>(...stepCall(shared, name, fn, args, options));
}

/** Calls the step `name`, tried until it gives a value; `undefined`, nothing called, where the
 * history was recorded by a release whose polls were steps and sleeps. */
export function callPoll(
  shared: Shared,
  name: string,
  fn: () => unknown,
  retry: Retry | undefined,
  every: Duration,
  timeout: Duration,
  signal?: AbortSignal,
): Promise<unknown> | undefined {
  const poll = { everyMs: BigInt(every.ms), timeoutMs: BigInt(timeout.ms) };
  return shared.poll(...stepCall(shared, name, fn, [], retry ? { retry } : {}, poll), signal);
}

/** A declared step: calling it inside a workflow returns the promise of its value. */
export function step<A extends unknown[], R, T = Awaited<R>>(
  name: string,
  fn: (...args: A) => R,
  options: DeclaredStepOptions<A, T> = {},
): (...args: A) => Promise<NoInfer<T>> {
  checkStepName(name);
  if (typeof fn !== "function") throw new InvalidArgument(`a step runs a function, not ${fn}`);
  checkOptions(options as DeclaredStepOptions<unknown[], unknown>);
  const opts = options as DeclaredStepOptions<unknown[], unknown>;
  const declared = (...args: A): Promise<T> => {
    const shared = current.getStore();
    if (shared === undefined) throw new NotInWorkflow(`step ${name} is called outside a workflow`);
    return callStep<T>(shared, name, fn as (...args: unknown[]) => unknown, args, opts);
  };
  Object.defineProperty(declared, "name", { value: name });
  return declared;
}

function failure(type: string, message: string, retryable: boolean): run.Outcome {
  return create(run.OutcomeSchema, {
    outcome: { case: "error", value: { type, message, retryable } },
  });
}

/** How an attempt ended: its outcome, what it charged, and whether it was abandoned as its
 * replay ended, its outcome then never recorded. */
export interface Attempted {
  readonly outcome: run.Outcome;
  readonly charges: layout.Amount[];
  readonly abandoned: boolean;
}

/** Runs one attempt of a step with its step key, to its outcome and its charges; a `Permanent`
 * error is not retryable. */
export async function attempt(
  clock: Clock,
  name: string,
  body: StepBody,
  key: string,
  timeoutMs: number | undefined,
  abandoned: AbortSignal,
  heartbeatMs?: number,
): Promise<Attempted> {
  const charges: layout.Amount[] = [];
  const heartbeat =
    heartbeatMs === undefined ? undefined : { timeoutMs: heartbeatMs, last: clock.elapsed() };
  // § one vvp37rp40.a@jbv18
  const beat = () => {
    if (heartbeat === undefined) return;
    const now = clock.elapsed();
    if (late(now, undefined, heartbeat)) throw new Abandoned();
    heartbeat.last = now;
  };
  const outcome = await clock.attempt(
    name,
    key,
    (signal) => outcomeOf(body, { key, signal, charges, beat }),
    timeoutMs,
    abandoned,
    heartbeat,
  );
  // A copy: an attempt left running charges on, past its end.
  // § cvnf47vy8@wc36h
  const charged = [...charges];
  if (outcome === "silent") {
    // § vvp37rp40@dadg6
    const silent = failure("StepTimeout", `no heartbeat within ${heartbeatMs} ms`, true);
    return { outcome: silent, charges: charged, abandoned: false };
  }
  // § v4n6ja42e@khfty
  if (outcome !== undefined) return { outcome, charges: charged, abandoned: false };
  // § one aym52h8ch@c311g, epxcjcz4s@dmmwk
  return {
    outcome: failure("StepTimeout", `attempt past ${timeoutMs} ms`, true),
    charges: charged,
    abandoned: abandoned.aborted,
  };
  // § end v4n6ja42e
}

async function outcomeOf(
  body: StepBody,
  running: { key: string; signal: AbortSignal; charges: layout.Amount[]; beat: () => void },
): Promise<run.Outcome> {
  // § epxcjcz4s@k94xx
  let value: unknown;
  try {
    value = await current.exit(() => attempts.run(running, async () => await body()));
  } catch (e) {
    // § epxcjcz4s.a@nyeyk
    return failure(typeName(e), messageOf(e), !(e instanceof Permanent));
  }
  // § end epxcjcz4s
  // § vjy5p3exq@dwc2n
  let text: string;
  try {
    text = jsonText(value);
  } catch (e) {
    // § one epxcjcz4s@rbrrq
    return failure("Json", messageOf(e), false);
  }
  // § end vjy5p3exq
  let json: Uint8Array;
  try {
    json = capped(new TextEncoder().encode(text), "the step's value");
  } catch (e) {
    // § one h8wg39cct.b@jd9sc, epxcjcz4s@gf807
    return failure(typeName(e), messageOf(e), false);
  }
  // § one vjy5p3exq@nfygj
  return create(run.OutcomeSchema, { outcome: { case: "value", value: jsonValue(json) } });
}
