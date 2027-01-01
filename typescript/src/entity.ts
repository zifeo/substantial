// Entity operations run on the calling client. Only committed values cross hosts.
import { createHash } from "node:crypto";
import { InvalidArgument, LayoutError, StoreError } from "./errors.ts";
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

export interface Entity<S, C extends Methods<S>, Q extends Methods<Readonly<S>>> {
  readonly name: string;
  readonly initial: () => S;
  readonly commands: C;
  readonly queries: Q;
}
export type EntityRef<C, Q> = Calls<C> &
  Calls<Q> & {
    /** Bind a stable request ID before sending a retryable command. */
    withId(id: string): EntityRef<C, Q>;
  };

export function entity<S, C extends Methods<S>, Q extends Methods<Readonly<S>>>(
  name: string,
  definition: Omit<Entity<S, C, Q>, "name">,
): Entity<S, C, Q> {
  checkKey("entity name", name);
  // § yds1jy3mw@jr7st
  // § vdxb2d0qh@1504w
  const commands = Object.freeze({ ...definition.commands });
  const queries = Object.freeze({ ...definition.queries });
  const names = new Set(["then", "withId"]);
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
  return Object.freeze({ name, initial: definition.initial, commands, queries });
}

interface Receipt {
  id: string;
  command: string;
  input: unknown;
  result: unknown;
}
interface Head {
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
function replayReceipt(r: Receipt, command: string, input: Uint8Array): unknown {
  // § yds1jy3mw@3pqwp
  if (r.command !== command || !Buffer.from(input).equals(json(r.input))) {
    throw new InvalidArgument("request ID already used for another command or input");
  }
  return r.result;
}

export function bindEntity<S, C extends Methods<S>, Q extends Methods<Readonly<S>>>(
  store: Store,
  definition: Entity<S, C, Q>,
  key: string,
): EntityRef<C, Q> {
  // Structural definitions can come from a caller that did not use the factory.
  const def = entity(definition.name, definition);
  // § wsaa51a3v@33fvr
  const prefix = `entities/v1/n-${def.name}/k-${checkKey("entity key", key)}`;
  const head = `${prefix}/head`;
  // § end wsaa51a3v

  async function invoke(
    method: string,
    fn: (state: S, input: never) => unknown,
    args: unknown[],
    write: boolean,
    id: string,
  ): Promise<unknown> {
    if (args.length > 1) throw new InvalidArgument("expected at most one entity input");
    const arg = json(args[0], 65536);
    try {
      for (let attempt = 0; attempt < 64; attempt++) {
        const obj = await store.get(head);
        const h: Head = obj
          ? (decodeEntityRecord(obj.data) as Head)
          : { revision: 0, state: parseJson(json(def.initial())), recent: [] };
        if (!write) {
          // § vdxb2d0qh@meqqz
          return parseJson(json(fn(h.state as S, parseJson(arg) as never)));
        }
        // § y8tgynm7h@hdhr6
        // § yds1jy3mw@eyv43
        let previous = h.recent.find((r) => r.id === id);
        if (!previous && h.revision > HOT) {
          const archived = await store.get(`${prefix}/r-${id}`);
          if (archived) previous = decodeEntityRecord(archived.data, id) as Receipt;
        }
        if (previous) return replayReceipt(previous, method, arg);
        const result = parseJson(json(fn(h.state as S, parseJson(arg) as never), 65536));
        const receipt = { id, command: method, input: parseJson(arg), result };
        json(receipt, 65536);
        // Commit the validated snapshot even if a getter or the archive await changes the source.
        h.state = parseJson(json(h.state));
        checkEntityDepth(h.state, 126);
        checkEntityDepth(receipt, 125);
        // Archive only a previously committed reply, before dropping it from the head.
        const old = h.recent.length === HOT ? h.recent.shift() : undefined;
        if (old) {
          await store.create(`${prefix}/r-${checkKey("request ID", old.id)}`, json(old), undefined);
        }
        h.recent.push(receipt);
        // § end yds1jy3mw
        h.revision++;
        const data = encodeCanonical(h, "entity");
        if (
          obj
            ? (await store.cas(head, data, obj.etag, undefined)) !== "mismatch"
            : (await store.create(head, data, undefined)) !== "exists"
        )
          return result;
      }
      throw new StoreError("entity contention, retry with the same request ID");
    } catch (err) {
      if (err instanceof ObserverRaised) throw err.error;
      if (err instanceof StoreFailure) throw new StoreError(err.message);
      throw err;
    }
  }

  function bind(id?: string): EntityRef<C, Q> {
    // § yds1jy3mw@2qnt2
    const ref = Object.create(null);
    ref.withId = (value: string) => bind(requestId(value));
    for (const [method, fn] of Object.entries(def.commands))
      ref[method] = (...args: unknown[]) =>
        invoke(method, fn, args, true, id ?? requestId(ulid(Date.now())));
    // § vdxb2d0qh@38njd
    for (const [method, fn] of Object.entries(def.queries))
      ref[method] = (...args: unknown[]) => invoke(method, fn, args, false, "");
    // § end vdxb2d0qh
    return Object.freeze(ref);
  }
  return bind();
}
