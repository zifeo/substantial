/**
 * Embeddable durable orchestration for TypeScript on Node.js and Deno.
 *
 * The protocol runs in a core compiled to WebAssembly, loaded once per process; each worker and
 * client instantiates it. Workflow code runs on the caller's event loop, its calls answered by
 * the host one at a time, and the host waits for the microtask queue to drain between two.
 *
 * @module
 */

export {
  type ChainResultOptions,
  Child,
  type ChildOptions,
  type MessageOptions,
} from "./child.ts";
export {
  type Message,
  type OpenOptions,
  type RunInfo,
  type ScheduleOptions,
  type StartOptions,
  Substantial,
} from "./client.ts";
export type {
  Context,
  ContinueOptions,
  LoopOptions,
  PollOptions,
  ReceiveOptions,
  WaitOptions,
} from "./context.ts";
export type {
  Changes,
  Gap,
  Held,
  HistoryEvent,
  Imported,
  Rewound,
  Settled,
} from "./copies.ts";
export {
  Amount,
  type Budget,
  Cost,
  Meters,
  type PriceFields,
  Prices,
} from "./cost.ts";
export { Duration, days, hours, milliseconds, minutes, seconds } from "./durations.ts";
export {
  type Entity,
  EntityClosed,
  type EntityRef,
  entity,
  entityRequestId,
  Lifetime,
  RequestExpired,
  RevisionConflict,
} from "./entity.ts";
export {
  Abandoned,
  type Apart,
  type ApartEvent,
  BudgetExceeded,
  Cancelled,
  ConfigError,
  ContinuedAsNew,
  Control,
  type EndedStatus,
  Fail,
  Failed,
  type Failure,
  HistoryTooLarge,
  ImportRefused,
  InvalidArgument,
  isControl,
  LayoutError,
  NonDeterminism,
  NotAtRest,
  NotCompressible,
  NotInWorkflow,
  RolledBack,
  RunBlocked,
  RunEnded,
  RunExists,
  RunFailed,
  RunNotFound,
  StepFailed,
  StoreError,
  SubstantialError,
  UndoFailed,
  ValueTooLarge,
  WaitTimeout,
} from "./errors.ts";
export type { Log } from "./log.ts";
export type { HandleOptions } from "./messages.ts";
export {
  Attempt,
  Blocked,
  NearLimit,
  type Observed,
  Replay,
  Scan,
  Skewed,
  StoreOp,
} from "./observe.ts";
export {
  projection,
  type ResultOptions,
  type RetryOptions,
  Run,
  type RunStatus,
  type SendOptions,
} from "./run.ts";
export { Cron } from "./schedule.ts";
export type { Preset, WorkerOptions } from "./settings.ts";
export {
  charge,
  type DeclaredStepOptions,
  heartbeat,
  type StepOptions,
  step,
  stepKey,
  stepSignal,
} from "./step.ts";
export {
  Credentials,
  type CredentialsInit,
  type CredentialsProvider,
  Password,
  type PasswordInit,
  type PasswordProvider,
  type ProvidedCredentials,
  type ProvidedPassword,
} from "./stores/credentials.ts";
export * as testing from "./testing/mod.ts";
export { type DrainOptions, Worker } from "./worker.ts";
export {
  Permanent,
  type Retry,
  Workflow,
  type WorkflowFn,
  type WorkflowOptions,
  workflow,
} from "./workflow.ts";
