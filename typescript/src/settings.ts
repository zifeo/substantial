// Worker settings (I-18): a preset names every setting, the only defaults there are.
import { Duration, days, milliseconds, minutes, seconds } from "./durations.ts";
import { ConfigError } from "./errors.ts";
import { EXPIRY_MAX_DAYS } from "./stores/store.ts";

const KIB = 1024;
const MIB = 1024 * KIB;
const U32 = 0xffff_ffff;
export const PRESETS = ["script", "service"] as const;
export type Preset = (typeof PRESETS)[number];

/** The longest retention, 100 years of days, the longest expiry a store write carries. */
// § one pnctq6tx8@ar11j
export const RETENTION_MAX_DAYS = EXPIRY_MAX_DAYS;

/** Refuses a retention, how many whole days an ended run is kept (I-16), under 1 or over
 * 36,500. */
export function checkRetention(retention: unknown, what: string): void {
  // § pnctq6tx8@e6s8c
  if (
    typeof retention !== "number" ||
    !Number.isInteger(retention) ||
    retention < 1 ||
    retention > RETENTION_MAX_DAYS
  ) {
    throw new ConfigError(
      `${what} must be whole days from 1 to ${RETENTION_MAX_DAYS}, not ${String(retention)}`,
    );
  }
}

/** Adapter retries of transient failures: `attempts` in all, backoff doubling from `initial`
 * to `max`. */
export interface StoreRetry {
  readonly attempts: number;
  readonly initial: Duration;
  readonly max: Duration;
}

/** The compression threshold: whichever of the two the history passes first. */
interface ContinueAsNewAfter {
  readonly segments: number;
  readonly bytes: number;
}

/** Every setting of a worker; only those of `WorkerOptions` are public (D8). */
export interface Settings {
  readonly concurrency: number;
  readonly commitEvery: Duration;
  readonly shutdownGrace: Duration;
  readonly claimTtl: Duration;
  readonly claimSkew: Duration;
  readonly maxIdle: Duration;
  readonly wait: Duration;
  readonly duePage: number;
  readonly duePages: number;
  readonly continueAsNewAfter: ContinueAsNewAfter;
  readonly dedupWindow: Duration;
  readonly stepTimeout: Duration;
  /** Whole days. */
  readonly retention: number;
  readonly blockedInitial: Duration;
  readonly blockedMax: Duration;
  readonly blockedMultiplier: number;
  readonly maxHistoryBytes: number;
  readonly maxHistoryEvents: number;
  readonly maxReplayInbox: number;
  readonly maxSeen: number;
  readonly historyWarnPercent: number;
  /** For the workflows that set none. */
  readonly linger: Duration;
  readonly lingering: number;
}

/** A preset and the settings it overrides; `continueAsNewAfter: 0` compresses at every
 * boundary. */
export interface WorkerOptions {
  readonly preset: Preset;
  readonly concurrency?: number;
  readonly maxIdle?: Duration;
  readonly shutdownGrace?: Duration;
  readonly claimTtl?: Duration;
  /** The timeout of each step attempt, unless its step or its workflow gives one. */
  readonly stepTimeout?: Duration;
  /** Whichever of the two the history passes first. */
  readonly continueAsNewAfter?: { readonly segments: number; readonly bytes: number } | 0;
  /** How many whole days an ended run is kept, unless its workflow gives one: from 1 to 36,500. */
  readonly retention?: number;
  /** How long a run lingers after each suspension, its code paused in the worker, unless its
   * workflow gives one; zero for none. */
  readonly linger?: Duration;
  /** The runs lingering at once at most, the one lingering longest let go first. */
  readonly lingering?: number;
}

// § one yqsf3z1qs@vvwj7
const PUBLIC = [
  "concurrency",
  "maxIdle",
  "shutdownGrace",
  "claimTtl",
  "continueAsNewAfter",
  "stepTimeout",
  "retention",
  "linger",
  "lingering",
];

/** Every setting, overrides of the hidden ones included: for tests only. */
export type InternalOptions = { readonly preset: Preset } & {
  readonly [K in keyof Settings]?: K extends "continueAsNewAfter"
    ? ContinueAsNewAfter | 0
    : Settings[K];
};

/** The adapters' retries of transient failures (I-26). */
// § one zemxe46k3@c47yz
export const STORE_RETRY: StoreRetry = Object.freeze({
  attempts: 5,
  initial: milliseconds(100),
  max: seconds(5),
});

/** Every setting of `preset`; `waitingStore` is whether the store's listings can wait. */
export function presetSettings(preset: Preset, waitingStore: boolean): Settings {
  if (!PRESETS.includes(preset)) {
    throw new ConfigError(`unknown preset ${JSON.stringify(preset)}, expected one of ${PRESETS}`);
  }
  const service = preset === "service";
  return {
    concurrency: service ? 16 : 1,
    // § one ry26kkc7v.a@jq4h0
    commitEvery: milliseconds(0),
    shutdownGrace: seconds(service ? 25 : 5),
    claimTtl: seconds(30),
    // § one ry26kkc7v.b@b4c07
    claimSkew: seconds(5),
    maxIdle: !service ? seconds(1) : waitingStore ? minutes(5) : seconds(30),
    wait: seconds(20),
    // § one ry26kkc7v.e@nm5g8
    duePage: 1000,
    duePages: 10,
    continueAsNewAfter: { segments: 1000, bytes: 8 * MIB },
    // § one ry26kkc7v.c@vq3da
    dedupWindow: days(7),
    stepTimeout: minutes(5),
    retention: 30,
    // § ksmvx2mfk@txmtm
    blockedInitial: seconds(service ? 10 : 1),
    blockedMax: minutes(service ? 10 : 1),
    blockedMultiplier: 2,
    // § end ksmvx2mfk
    // § one ry26kkc7v.f@keq0d
    maxHistoryBytes: 128 * MIB,
    // § one ry26kkc7v.g@1hwv7
    maxHistoryEvents: 100_000,
    // § one ry26kkc7v.h@rcvgw
    maxReplayInbox: 10_000,
    // § one ry26kkc7v.i@mstb3
    maxSeen: 100_000,
    // § one ry26kkc7v.j@zc1jv
    historyWarnPercent: 80,
    linger: milliseconds(0),
    lingering: 1000,
  };
}

const LIMITS = ["maxHistoryBytes", "maxHistoryEvents", "maxReplayInbox", "maxSeen"];
const INTS = ["concurrency", "duePage", "duePages", "historyWarnPercent", "lingering", ...LIMITS];
const POSITIVE = [
  "concurrency",
  "duePage",
  "duePages",
  "claimTtl",
  "maxIdle",
  "stepTimeout",
  "blockedInitial",
  ...LIMITS,
];
const DURATIONS = [
  "blockedInitial",
  "blockedMax",
  "commitEvery",
  "shutdownGrace",
  "claimTtl",
  "claimSkew",
  "maxIdle",
  "wait",
  "dedupWindow",
  "stepTimeout",
  "linger",
];

function isCount(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value >= 0;
}

function exactly(value: unknown, keys: string[], what: string): Record<string, unknown> {
  if (typeof value !== "object" || value === null) {
    throw new ConfigError(`${what} must be an object of ${keys.join(", ")}`);
  }
  const given = Object.keys(value).sort();
  if (given.join() !== [...keys].sort().join()) {
    throw new ConfigError(`${what} takes exactly ${keys.join(", ")}, not ${given.join(", ")}`);
  }
  return value as Record<string, unknown>;
}

function validate(s: Record<string, unknown>): Settings {
  // § q6qn4p3r6@4vy7v
  for (const name of INTS) {
    if (!isCount(s[name])) {
      throw new ConfigError(`${name} must be a non-negative integer, not ${String(s[name])}`);
    }
  }
  for (const name of DURATIONS) {
    if (!(s[name] instanceof Duration)) {
      throw new ConfigError(`${name} must be a Duration, not ${String(s[name])}`);
    }
  }
  // § end q6qn4p3r6
  for (const name of POSITIVE) {
    const value = s[name];
    if ((value instanceof Duration ? value.ms : value) === 0) {
      throw new ConfigError(`${name} must be positive`);
    }
  }
  for (const name of ["concurrency", "duePage", "duePages", "lingering"]) {
    if ((s[name] as number) > U32) throw new ConfigError(`${name} is too large`);
  }
  if ((s.blockedMax as Duration).ms < (s.blockedInitial as Duration).ms) {
    throw new ConfigError(`blockedMax ${s.blockedMax} is under blockedInitial ${s.blockedInitial}`);
  }
  const multiplier = s.blockedMultiplier;
  if (typeof multiplier !== "number" || !Number.isFinite(multiplier) || multiplier < 1) {
    throw new ConfigError(`blockedMultiplier is a number of at least 1, not ${String(multiplier)}`);
  }
  const percent = s.historyWarnPercent as number;
  if (percent < 1 || percent > 100) {
    throw new ConfigError(`historyWarnPercent is from 1 to 100, not ${percent}`);
  }
  if ((s.duePage as number) > 1000) {
    throw new ConfigError(`duePage must be at most 1000, an S3 page: ${s.duePage}`);
  }
  const wait = (s.wait as Duration).ms;
  if (wait < 1000 || wait > 20_000 || wait % 1000 !== 0) {
    throw new ConfigError(`wait must be whole seconds from 1 to 20, not ${s.wait}`);
  }
  const c = exactly(s.continueAsNewAfter, ["segments", "bytes"], "continueAsNewAfter");
  if (!isCount(c.segments) || !isCount(c.bytes)) {
    throw new ConfigError("continueAsNewAfter segments and bytes must be non-negative integers");
  }
  checkRetention(s.retention, "retention");
  return s as unknown as Settings;
}

/** The settings of a worker: its preset's, with the overrides given; an unknown name or an
 * invalid value is refused. Only the public settings are known unless `internal`. */
export function resolveSettings(
  options: InternalOptions,
  waitingStore: boolean,
  internal: boolean,
): Settings {
  // § yqsf3z1qs.a@byka7
  if (typeof options !== "object" || options === null || !("preset" in options)) {
    throw new ConfigError("a worker needs a preset, script or service");
  }
  const { preset, ...overrides } = options;
  const base = presetSettings(preset, waitingStore) as unknown as Record<string, unknown>;
  // § yqsf3z1qs.b@dz9zh
  const unknown = Object.keys(overrides).filter(
    (name) => !(name in base) || !(internal || PUBLIC.includes(name)),
  );
  if (unknown.length > 0) {
    throw new ConfigError(`unknown settings ${JSON.stringify(unknown)}`);
  }
  // § end yqsf3z1qs.b
  const merged: Record<string, unknown> = { ...base, ...overrides };
  if (merged.continueAsNewAfter === 0) {
    merged.continueAsNewAfter = { segments: 0, bytes: 0 };
  }
  for (const [name, value] of Object.entries(overrides)) {
    if (value === undefined) throw new ConfigError(`${name} is given as undefined`);
  }
  return validate(merged);
}
