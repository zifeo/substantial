// Entity operations run on the calling client. Only committed values cross hosts.
import { createHash } from "node:crypto";
import type { Host } from "./client.ts";
import type { Context } from "./context.ts";
import { Duration } from "./durations.ts";
import {
  InvalidArgument,
  LayoutError,
  StoreError,
  SubstantialError,
  WaitTimeout,
} from "./errors.ts";
import { checkKey, checkName } from "./names.ts";
import { ObserverRaised } from "./observe.ts";
import { ulid } from "./plan.ts";
import { encodeCanonical, parseJson } from "./proto.ts";
import { type Store, StoreFailure } from "./stores/store.ts";

export type Methods<S> = Record<string, (state: S, input: never) => unknown>;
type Input<A extends unknown[]> = A extends [] ? [] : [] extends A ? [input?: A[0]] : [input: A[0]];
type Calls<M> = {
  [K in keyof M]: M[K] extends (state: never, ...args: infer A) => infer R
    ? (...args: Input<A>) => Promise<R extends void ? null : R>
    : never;
};

const DAY = 86400000;

/** Whole days. The same retention bounds retries and reads after closure. */
export class Lifetime {
  static readonly ephemeral = new Lifetime(1, 1);
  static readonly standard = new Lifetime(30, 30);
  static readonly persistent = new Lifetime(null, 30);
  static readonly forever = new Lifetime(null, null);

  /** Bound one durable wait by inactivity and, optionally, a fixed deadline. */
  async receive<T = unknown>(context: Context, name: string, deadline?: Date): Promise<T> {
    // § c30h88akm@1fh7t
    let ms = this.idle === null ? Infinity : this.idle * DAY;
    if (deadline !== undefined) {
      ms = Math.min(ms, deadline.getTime() - (await context.now()).getTime());
      if (ms <= 0) throw new WaitTimeout("workflow deadline reached");
    }
    return context.receive<T>(name, ms === Infinity ? {} : { timeout: new Duration(ms) });
  }

  readonly idle: number | null;
  readonly retention: number | null;
  constructor(idle: number | null, retention: number | null) {
    // § a8nspca1x@3zee9
    for (const n of [idle, retention]) {
      if (n !== null && (!Number.isSafeInteger(n) || n < 1 || n > 36500))
        throw new InvalidArgument("expected whole days between 1 and 36500");
    }
    if (idle !== null && (retention === null || idle + retention > 36500))
      throw new InvalidArgument("idle plus retention must fit in 36500 days");
    this.idle = idle;
    this.retention = retention;
    Object.freeze(this);
  }
}

/** Create once and save with the operation, including across process restarts. */
export function entityRequestId(host?: Pick<Host, "now" | "ulid">): string {
  // § hq7qdncxv@zd563
  const now = host ? host.now() : Date.now();
  return `${now}/${host ? host.ulid(now) : ulid(now)}`;
}
// § rabbgjpb2@pdt4f
export class RevisionConflict extends SubstantialError {
  readonly expected: number;
  readonly actual: number;
  constructor(expected: number, actual: number) {
    super(`expected entity revision ${expected}, found ${actual}`);
    this.expected = expected;
    this.actual = actual;
  }
}
export class RequestExpired extends SubstantialError {}
export class EntityClosed extends SubstantialError {}
// § end rabbgjpb2

function checkWindow(token: string, days: number | null, now: number) {
  // § hq7qdncxv@hr96c
  if (days === null) return;
  const match = /^(0|[1-9][0-9]{0,15})\/[\s\S]+$/.exec(token);
  if (!match || Number(match[1]) > now)
    throw new InvalidArgument("expected a dated entity request ID");
  // § one yds1jy3mw.a@rtd21
  if (now - Number(match[1]) >= days * DAY) throw new RequestExpired("entity request expired");
}

export interface Entity<S, C extends Methods<S>, Q extends Methods<Readonly<S>>> {
  readonly name: string;
  readonly lifetime: Lifetime;
  readonly initial: () => S;
  readonly commands: C;
  readonly queries: Q;
}
export type EntityRef<C, Q, S = unknown> = Calls<C> &
  Calls<Q> & {
    /** Bind a stable request ID before sending a retryable command. */
    withId(id: string): EntityRef<C, Q, S>;
    ifRevision(expected: number): EntityRef<C, Q, S>;
    snapshot(): Promise<{ revision: number; value: S; closed: boolean }>;
    close(): Promise<void>;
  };

export function entity<S, C extends Methods<S>, Q extends Methods<Readonly<S>>>(
  name: string,
  definition: Omit<Entity<S, C, Q>, "name">,
): Entity<S, C, Q> {
  checkKey("entity name", name);
  // § yds1jy3mw@fk75m
  // § vdxb2d0qh@2m3c0
  const policy = definition.lifetime;
  if (!policy) throw new InvalidArgument("expected an entity lifetime");
  const lifetime = new Lifetime(policy.idle, policy.retention);
  const commands = Object.freeze({ ...definition.commands });
  const queries = Object.freeze({ ...definition.queries });
  const names = new Set(["then", "withId", "ifRevision", "snapshot", "close"]);
  for (const group of [commands, queries]) {
    for (const [method, fn] of Object.entries(group)) {
      checkName("entity method", method);
      if (
        names.has(method) ||
        typeof fn !== "function" ||
        fn.constructor.name === "AsyncFunction" ||
        fn.length > 2
      )
        throw new InvalidArgument(`duplicate, reserved or invalid entity method: ${method}`);
      names.add(method);
    }
  }
  // § end vdxb2d0qh
  return Object.freeze({ name, initial: definition.initial, lifetime, commands, queries });
}

interface Receipt {
  expected?: number;
  id: string;
  command: string;
  input: unknown;
  result: unknown;
}
interface Head {
  lifetime?: Pick<Lifetime, "idle" | "retention">;
  updated?: number;
  closed?: boolean;
  revision: number;
  state: unknown;
  recent: Receipt[];
}
const HOT = 32;
// IDs may be stepKey() values containing slashes. Only their digest enters a path.
function requestId(id: string): string {
  // § yds1jy3mw@sx868
  if (typeof id !== "string" || !id || !id.isWellFormed())
    throw new InvalidArgument("expected a nonempty request ID");
  return createHash("sha256").update(id).digest("hex");
}
function isReceipt(r: Receipt): boolean {
  return (
    r !== null &&
    typeof r === "object" &&
    typeof r.id === "string" &&
    typeof r.command === "string" &&
    (r.expected === undefined || (Number.isSafeInteger(r.expected) && r.expected >= 0)) &&
    Object.hasOwn(r, "input") &&
    Object.hasOwn(r, "result")
  );
}
function decodeEntityRecord(bytes: Uint8Array, archiveId?: string): Head | Receipt {
  try {
    const value = parseJson(bytes) as Head & Receipt;
    if (archiveId !== undefined) {
      if (isReceipt(value) && value.id === archiveId) return value;
    } else if (
      Number.isSafeInteger(value.revision) &&
      value.revision > 0 &&
      (value.closed === undefined || typeof value.closed === "boolean") &&
      Object.hasOwn(value, "state") &&
      Array.isArray(value.recent) &&
      value.recent.length === Math.min(HOT, value.revision) &&
      value.recent.every(isReceipt) &&
      new Set(value.recent.map((r) => r.id)).size === value.recent.length
    )
      return value;
  } catch {
    /* Report malformed data without including its contents. */
  }
  throw new LayoutError("invalid entity record");
}
function json(value: unknown, limit = 1048576): Uint8Array {
  if (value instanceof Promise) {
    value.catch(() => {});
    throw new InvalidArgument("entity methods must be synchronous");
  }
  const bytes = encodeCanonical(value, "entity value");
  if (bytes.length > limit) throw new InvalidArgument(`entity value exceeds ${limit} bytes`);
  return bytes;
}
// Reserve space for the head and receipt wrappers within the shared JSON depth limit.
function checkEntityDepth(value: unknown, left: number): void {
  if (value === null || typeof value !== "object") return;
  if (left === 0) throw new InvalidArgument("entity value nested too deeply");
  for (const child of Object.values(value)) checkEntityDepth(child, left - 1);
}
function replayReceipt(r: Receipt, command: string, input: Uint8Array, expected?: number): unknown {
  // § yds1jy3mw@m9301
  // § one yds1jy3mw.b@g952e
  if (r.expected !== expected)
    throw new InvalidArgument("request ID already used with another revision");
  if (r.command !== command || !Buffer.from(input).equals(json(r.input))) {
    throw new InvalidArgument("request ID already used for another command or input");
  }
  return r.result;
}

export function bindEntity<S, C extends Methods<S>, Q extends Methods<Readonly<S>>>(
  store: Store,
  definition: Entity<S, C, Q>,
  key: string,
  host: Pick<Host, "now" | "ulid">,
): EntityRef<C, Q, S> {
  // Structural definitions can come from a caller that did not use the factory.
  const def = entity(definition.name, definition);
  // § wsaa51a3v@pb374
  const prefix = `entities/v1/n-${def.name}/k-${checkKey("entity key", key)}`;
  const head = `${prefix}/head`;
  // § end wsaa51a3v

  const policy = def.lifetime;
  const days = policy.retention;
  // § one wbcq2mqag@bzffp
  const expiry = policy.idle === null ? undefined : policy.idle + (days ?? 0);
  let ready: Promise<void> | undefined;
  function ensureExpiry() {
    if (days === null) return;
    ready ??= store.checkExpiry(expiry === undefined ? [days] : [days, expiry]).catch((e) => {
      ready = undefined;
      throw e;
    });
    return ready;
  }
  let cached: { data: Uint8Array; etag: string; revision: number } | undefined;

  async function invoke(
    method: string,
    fn: (state: S, input: never) => unknown,
    args: unknown[],
    write: boolean,
    token: string,
    expected?: number,
    special?: "snapshot" | "close",
  ): Promise<unknown> {
    if (args.length > 1) throw new InvalidArgument("expected at most one entity input");
    const arg = json(args[0], 65536);
    const id = write ? requestId(token) : "";
    if (write) checkWindow(token, days, host.now());
    try {
      if (write && days !== null) await ensureExpiry();
      for (let attempt = 0; attempt < 64; attempt++) {
        // § y8tgynm7h@jpwx1
        const hint =
          attempt === 0 &&
          write &&
          expected !== undefined &&
          cached?.revision === expected &&
          days === null
            ? cached
            : undefined;
        const obj = hint ?? (await store.get(head));
        let h: Head = obj
          ? (decodeEntityRecord(obj.data) as Head)
          : { revision: 0, state: parseJson(json(def.initial())), recent: [] };
        // § wbcq2mqag@1d8t8
        const now = host.now();
        const oldPolicy = h.lifetime ?? Lifetime.forever;
        if (obj && (oldPolicy.idle !== policy.idle || oldPolicy.retention !== days))
          throw new InvalidArgument("entity lifetime mismatch");
        if (obj && days !== null && !Number.isSafeInteger(h.updated))
          throw new LayoutError("invalid entity timestamp");
        const age = now - (h.updated ?? now);
        const keep = h.closed ? days : expiry;
        const idle = !!obj && policy.idle !== null && age >= policy.idle * DAY;
        // Retain the old ETag until replacement even if collection lags behind logical expiry.
        if (obj && keep != null && age >= keep * DAY) {
          h = { revision: 0, state: parseJson(json(def.initial())), recent: [] };
        } else if (obj && idle && !h.closed && (special === "snapshot" || write)) {
          // Fence writers that began before the idle deadline before reporting closure.
          await ensureExpiry();
          h.closed = true;
          h.updated = (h.updated ?? now) + (policy.idle ?? 0) * DAY;
          const sealed = await store.cas(
            head,
            encodeCanonical(h, "entity"),
            obj.etag,
            days ?? undefined,
          );
          if (sealed === "mismatch") continue;
        }
        const closed = !!h.closed;
        if (!hint && obj && days === null)
          cached = { data: obj.data, etag: obj.etag, revision: h.revision };
        // § end wbcq2mqag
        // § sk2fjszdq@7gz51
        // § one vdxb2d0qh@rf2gb
        if (special === "snapshot") return { revision: h.revision, value: h.state, closed };
        if (!write) {
          // § vdxb2d0qh@2x0aw
          return parseJson(json(fn(h.state as S, parseJson(arg) as never)));
        }
        // § end sk2fjszdq
        // § yds1jy3mw@g84ke
        let previous = h.recent.find((r) => r.id === id);
        if (!previous && h.revision > HOT) {
          const archived = await store.get(`${prefix}/r-${id}`);
          if (archived) previous = decodeEntityRecord(archived.data, id) as Receipt;
        }
        // § sk2fjszdq@vhmjh
        // § one ew6qe0x4m.a@4q8x7
        // silcrow:follow
        checkWindow(token, days, host.now());
        // § ew6qe0x4m@d25s6
        if (previous) return replayReceipt(previous, method, arg, expected);
        if (expected !== undefined && h.revision !== expected)
          throw new RevisionConflict(expected, h.revision);
        // § end ew6qe0x4m
        if (closed) throw new EntityClosed("entity closed");
        if (special === "close") h.closed = true;
        // § end sk2fjszdq
        let result: unknown;
        try {
          result = parseJson(json(fn(h.state as S, parseJson(arg) as never), 65536));
        } catch (error) {
          // A speculative calculation can fail on a revision another caller has replaced.
          if (hint && (await store.get(head))?.etag !== hint.etag) continue;
          throw error;
        }
        // § one ew6qe0x4m@wqhcg
        const receipt = {
          id,
          command: method,
          input: parseJson(arg),
          result,
          ...(expected === undefined ? {} : { expected }),
        };
        json(receipt, 65536);
        // Commit the validated snapshot even if a getter or the archive await changes the source.
        h.state = parseJson(json(h.state));
        checkEntityDepth(h.state, 126);
        checkEntityDepth(receipt, 125);
        // Archive only a previously committed reply, before dropping it from the head.
        const old = h.recent.length === HOT ? h.recent.shift() : undefined;
        if (old) {
          await store.create(
            `${prefix}/r-${checkKey("request ID", old.id)}`,
            json(old),
            days ?? undefined,
          );
        }
        h.recent.push(receipt);
        // § end yds1jy3mw
        // § wbcq2mqag@8ytt1
        h.revision++;
        if (days !== null) {
          h.lifetime = { ...policy };
          const renewed = host.now();
          if (
            h.updated !== undefined &&
            policy.idle !== null &&
            renewed - h.updated >= policy.idle * DAY
          )
            continue;
          h.updated = renewed;
          checkWindow(token, days, h.updated);
        }
        if (!Number.isSafeInteger(h.revision))
          throw new InvalidArgument("entity revision exhausted");
        const data = encodeCanonical(h, "entity");
        const ttl = h.closed ? (days ?? undefined) : expiry;
        // § end wbcq2mqag
        // § end y8tgynm7h
        // § one wbcq2mqag@nfwex, y8tgynm7h@4fmcq
        const written = obj
          ? await store.cas(head, data, obj.etag, ttl)
          : await store.create(head, data, ttl);
        // § one wbcq2mqag@ghk63, y8tgynm7h@xsbnk
        if (typeof written !== "string") {
          if (days === null) cached = { data, etag: written.etag, revision: h.revision };
          return result;
        }
        cached = undefined;
      }
      throw new StoreError("entity contention, retry with the same request ID");
    } catch (err) {
      if (err instanceof ObserverRaised) throw err.error;
      if (err instanceof StoreFailure) throw new StoreError(err.message);
      throw err;
    }
  }

  function bind(id?: string, expected?: number): EntityRef<C, Q, S> {
    // § yds1jy3mw@70z21
    const ref = Object.create(null);
    ref.withId = (value: string) => {
      requestId(value);
      return bind(value, expected);
    };
    ref.ifRevision = (v: number) => {
      if (!Number.isSafeInteger(v) || v < 0)
        throw new InvalidArgument("expected a nonnegative entity revision");
      return bind(id, v);
    };
    ref.snapshot = () => invoke("", () => null, [], false, "", undefined, "snapshot");
    ref.close = async () => {
      await invoke("$close", () => null, [], true, id ?? entityRequestId(host), expected, "close");
    };
    for (const [method, fn] of Object.entries(def.commands))
      ref[method] = (...args: unknown[]) =>
        invoke(method, fn, args, true, id ?? entityRequestId(host), expected);
    // § vdxb2d0qh@20wrf
    for (const [method, fn] of Object.entries(def.queries))
      ref[method] = (...args: unknown[]) => invoke(method, fn, args, false, "");
    // § end vdxb2d0qh
    return Object.freeze(ref);
  }
  return bind();
}
