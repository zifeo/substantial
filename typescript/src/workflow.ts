// Workflows (I-5), the retry policy and permanent errors of steps (I-6).
import { create } from "@bufbuild/protobuf";
import type { Context } from "./context.ts";
import { type Budget, budgetProto } from "./cost.ts";
import { Duration } from "./durations.ts";
import { ConfigError, InvalidArgument, onlyOptions } from "./errors.ts";
import { checkKey } from "./names.ts";
import { run } from "./proto.ts";
import { checkRetention } from "./settings.ts";

const U32 = 2 ** 32;

/** Exponential backoff for a step: every field is required (I-6). */
export interface Retry {
  readonly maxAttempts: number;
  readonly initial: Duration;
  readonly max: Duration;
  readonly multiplier: number;
  /** From the start of the first attempt: no attempt starts past it, and each runs at most until
   * it; none when not given. */
  readonly deadline?: Duration;
}

/** The policy of a step's `retry`, checked. */
export function retryPolicy(retry: Retry): run.RetryPolicy {
  onlyOptions(retry, ["maxAttempts", "initial", "max", "multiplier", "deadline"], "retry");
  const { maxAttempts, initial, max, multiplier, deadline } = retry;
  // § s0a5x1qed.a@3tcp1
  if (deadline !== undefined && !(deadline instanceof Duration && deadline.ms > 0)) {
    throw new InvalidArgument(`a retry's deadline is a positive Duration, not ${deadline}`);
  }
  if (!Number.isInteger(maxAttempts) || maxAttempts <= 0 || maxAttempts >= U32) {
    throw new InvalidArgument(`maxAttempts must be a positive integer: ${maxAttempts}`);
  }
  if (!(initial instanceof Duration) || !(max instanceof Duration)) {
    throw new InvalidArgument("initial and max are Durations");
  }
  if (max.ms < initial.ms) {
    throw new InvalidArgument(`invalid backoff from ${initial} to ${max}`);
  }
  if (typeof multiplier !== "number" || !Number.isFinite(multiplier) || multiplier < 1) {
    throw new InvalidArgument(`multiplier must be a number of at least 1: ${multiplier}`);
  }
  return create(run.RetryPolicySchema, {
    maxAttempts,
    initialMs: BigInt(initial.ms),
    maxMs: BigInt(max.ms),
    multiplier,
    ...(deadline === undefined ? {} : { deadlineMs: BigInt(deadline.ms) }),
  });
}

/** An error that fails a step at once, attempts left or not. */
export class Permanent extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
  }
}

export interface WorkflowOptions {
  /** The timeout of each attempt of its steps without their own, over the worker's. */
  readonly stepTimeout?: Duration;
  /** The longest an attempt of its steps without their own may go without `s.heartbeat()`;
   * none unless set. */
  readonly heartbeatTimeout?: Duration;
  /** How many whole days its runs are kept after they end, over the worker's `retention`; under 1
   * or over 36,500 is a `ConfigError` when a worker starts with it. */
  readonly retention?: number;
  /** How long its runs linger after each suspension, their code paused in the worker, over the
   * worker's `linger`; zero for none. */
  readonly linger?: Duration;
  /** The budget of its runs started without one of their own (I-28). */
  readonly budget?: Budget;
}

export type WorkflowFn<I, O> = (c: Context, input: I) => O | PromiseLike<O>;

/** A workflow: a name and a function of a context and a JSON object. */
export class Workflow<I = Record<string, never>, O = unknown> {
  readonly name: string;
  readonly stepTimeout: Duration | undefined;
  readonly heartbeatTimeout: Duration | undefined;
  readonly retention: number | undefined;
  readonly linger: Duration | undefined;
  readonly budget: Budget | undefined;
  readonly fn: WorkflowFn<I, O>;

  constructor(name: string, fn: WorkflowFn<I, O>, options: WorkflowOptions = {}) {
    checkKey("workflow name", name);
    if (typeof fn !== "function") throw new InvalidArgument(`a workflow is a function, not ${fn}`);
    const known = ["stepTimeout", "heartbeatTimeout", "retention", "linger", "budget"];
    onlyOptions(options, known, "workflow");
    const { stepTimeout, heartbeatTimeout, retention, linger, budget } = options;
    if (stepTimeout !== undefined && !(stepTimeout instanceof Duration && stepTimeout.ms > 0)) {
      throw new InvalidArgument(
        `a workflow's stepTimeout is a positive Duration, not ${stepTimeout}`,
      );
    }
    if (
      heartbeatTimeout !== undefined &&
      !(heartbeatTimeout instanceof Duration && heartbeatTimeout.ms > 0)
    ) {
      throw new InvalidArgument(
        `a workflow's heartbeatTimeout is a positive Duration, not ${heartbeatTimeout}`,
      );
    }
    if (retention !== undefined && typeof retention !== "number") {
      throw new InvalidArgument(`a workflow's retention is whole days, not ${String(retention)}`);
    }
    // § one q6qn4p3r6@s25xk
    if (linger !== undefined && !(linger instanceof Duration)) {
      throw new ConfigError(`a workflow's linger is a Duration, not ${String(linger)}`);
    }
    if (budget !== undefined) budgetProto(budget);
    this.name = name;
    this.stepTimeout = stepTimeout;
    this.heartbeatTimeout = heartbeatTimeout;
    this.retention = retention;
    this.linger = linger;
    this.budget = budget === undefined ? undefined : Object.freeze({ ...budget });
    this.fn = fn;
  }

  toString(): string {
    return `workflow ${this.name}`;
  }
}

/** `workflow("name", fn, { stepTimeout, heartbeatTimeout, retention, linger, budget })`: the name is given, as
 * bundlers rename functions. */
export function workflow<I = Record<string, never>, O = unknown>(
  name: string,
  fn: WorkflowFn<I, O>,
  options?: WorkflowOptions,
): Workflow<I, O> {
  return new Workflow(name, fn, options);
}

// biome-ignore lint/suspicious/noExplicitAny: a worker serves workflows of any input and result.
export type AnyWorkflow = Workflow<any, any>;

/** The workflows a worker serves, by name. */
export class Workflows {
  readonly #byName = new Map<string, AnyWorkflow>();

  constructor(workflows: Iterable<AnyWorkflow>) {
    if (workflows === null || typeof workflows !== "object" || !(Symbol.iterator in workflows)) {
      throw new ConfigError("a worker serves a list of workflows");
    }
    for (const w of workflows) {
      if (!(w instanceof Workflow)) throw new ConfigError(`a worker serves workflows, not ${w}`);
      checkKey("workflow name", w.name);
      // § e4japq2nk@1pxnv
      const key = w.name;
      if (this.#byName.has(key)) throw new ConfigError(`${w} given twice`);
      this.#byName.set(key, w);
      // § end e4japq2nk
      const what = `the retention of workflow ${JSON.stringify(w.name)}`;
      if (w.retention !== undefined) checkRetention(w.retention, what);
    }
    if (this.#byName.size === 0) throw new ConfigError("a worker needs at least one workflow");
  }

  // § e4japq2nk@ppjek
  get(name: string): AnyWorkflow | undefined {
    return this.#byName.get(name);
  }
  // § end e4japq2nk

  served() {
    return [...this.#byName.values()]
      .sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0))
      .map(({ name, retention, linger }) => ({ name, retention, linger }));
  }
}
