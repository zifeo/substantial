// The listings that wait, shared by the stores that can tell a listing when a key changed.
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { delay } from "../durations.ts";
import { ConfigError, SubstantialError } from "../errors.ts";
import type { StoreRetry } from "../settings.ts";
import { Fault, Refused, Transient } from "./retry.ts";
import type { Listing, ListOptions } from "./store.ts";

export const CONNECT_MS = 5_000;
export const ATTEMPT_MS = 60_000;
export const MAX_WAIT_SECONDS = 20;

/** The etag of a waiting listing's page: its keys, their ETags, and whether more follow, so a
 * page changes when a key under it is added, removed or rewritten. */
export function pageEtag(keys: string[], etags: (string | null)[], more: boolean): string {
  const digest = createHash("sha256");
  const length = Buffer.alloc(8);
  keys.forEach((key, i) => {
    for (const part of [Buffer.from(key), Buffer.from(etags[i] ?? "")]) {
      length.writeBigUInt64BE(BigInt(part.length));
      digest.update(length);
      digest.update(part);
    }
  });
  digest.update(Buffer.from([more ? 1 : 0]));
  return digest.digest("hex").slice(0, 16);
}

/** A failure of the code rather than of the server or the network: thrown as it is. */
export function isBug(e: unknown): boolean {
  return (
    !(e instanceof Error) ||
    e instanceof SubstantialError ||
    e instanceof Fault ||
    e instanceof TypeError ||
    e instanceof RangeError ||
    e instanceof ReferenceError ||
    e instanceof SyntaxError
  );
}

export class AttemptTimeout extends Error {
  override readonly name = "TimeoutError";
}

/** `run`, failed with a `TimeoutError` once `ms` pass first. */
export async function within<T>(ms: number, what: string, run: () => Promise<T>): Promise<T> {
  const late = delay(ms);
  try {
    return await Promise.race([
      run(),
      late.promise.then(() => {
        throw new AttemptTimeout(`${what}: no answer within ${ms} ms`);
      }),
    ]);
  } finally {
    late.cancel();
  }
}

/** A listing waiting: `woken` resolves once a key under `prefix` changed. */
export interface Watch {
  readonly prefix: string;
  readonly woken: Promise<void>;
  readonly wake: () => void;
}

/** The listings waiting. */
export class Waiters {
  readonly #watches = new Set<Watch>();

  /** Whether no listing waits. */
  get idle(): boolean {
    return this.#watches.size === 0;
  }

  /** A watch woken once a key under `prefix` changes, from now on. */
  async watch(prefix: string): Promise<Watch> {
    const { promise, resolve } = Promise.withResolvers<void>();
    const watch = { prefix, woken: promise, wake: resolve };
    this.#watches.add(watch);
    return watch;
  }

  unwatch(watch: Watch): void {
    this.#watches.delete(watch);
  }

  /** Wakes the listings one of `keys` concerns, or every one for `undefined`. */
  wake(keys: readonly string[] | undefined): void {
    for (const { prefix, wake } of this.#watches) {
      if (keys === undefined || keys.some((key) => key.startsWith(prefix))) wake();
    }
  }

  async close(): Promise<void> {}
}

/** The store's one subscription to the keys written in its namespace, demultiplexed to the
 * listings that wait.
 *
 * `listen` subscribes, calls what it is given once subscribed, wakes the keys it hears of, and
 * throws once the subscription is lost, `ConfigError` when the store cannot have one, or once
 * `stopped` rejects, as the store closes. A lost subscription wakes every listing waiting on it,
 * so each lists again once subscribed anew: no notification is missed between a listing's page
 * and its wait. */
export class Subscription extends Waiters {
  readonly #channel: string;
  readonly #retry: StoreRetry;
  readonly #listen: (ready: () => void, stopped: Promise<never>) => Promise<never>;
  readonly #stopped = Promise.withResolvers<never>();
  #ready = Promise.withResolvers<void>();
  #isReady = false;
  #subscribedOnce: boolean;
  #refused: ConfigError | undefined;
  #error = "not subscribed yet";
  #loop: Promise<void> | undefined;
  #closed = false;

  constructor(
    channel: string,
    storeRetry: StoreRetry,
    listen: (ready: () => void, stopped: Promise<never>) => Promise<never>,
    subscribedOnce = false,
  ) {
    super();
    this.#channel = channel;
    this.#retry = storeRetry;
    this.#listen = listen;
    this.#subscribedOnce = subscribedOnce;
    this.#stopped.promise.catch(() => {});
  }

  override async watch(prefix: string): Promise<Watch> {
    if (this.#closed) throw new Refused("the store is closed");
    this.#loop ??= this.#run();
    while (!this.#isReady) {
      const late = delay(2 * CONNECT_MS);
      try {
        const ready = await Promise.race([
          this.#ready.promise.then(() => true),
          late.promise.then(() => false),
          this.#stopped.promise,
        ]);
        if (!ready) throw new Transient(`no subscription to ${this.#channel}: ${this.#error}`);
      } finally {
        late.cancel();
      }
    }
    if (this.#refused !== undefined) throw this.#refused;
    return super.watch(prefix);
  }

  #setReady(): void {
    this.#isReady = true;
    this.#ready.resolve();
  }

  async #run(): Promise<void> {
    let wait = this.#retry.initial.ms;
    while (!this.#closed) {
      try {
        const stopped = this.#stopped.promise;
        await Promise.race([this.#listen(() => this.#setReady(), stopped), stopped]);
      } catch (e) {
        if (this.#closed) return;
        this.#subscribedOnce ||= this.#isReady;
        // Of a store that once subscribed, it says where a failover is, not what the store is.
        if (e instanceof ConfigError && !this.#subscribedOnce) {
          this.#refused = e;
          this.#setReady();
          return;
        }
        this.#error = e instanceof Error ? `${e.name}: ${e.message}` : String(e);
      }
      if (this.#isReady) {
        wait = this.#retry.initial.ms;
        this.#isReady = false;
        this.#ready = Promise.withResolvers();
      }
      this.wake(undefined);
      const pause = delay(wait);
      try {
        await Promise.race([pause.promise, this.#stopped.promise]);
      } catch {
        return;
      } finally {
        pause.cancel();
      }
      wait = Math.min(wait * 2, this.#retry.max.ms);
    }
  }

  override async close(): Promise<void> {
    this.#closed = true;
    this.#stopped.reject(new Refused("the store is closed"));
    await this.#loop;
  }
}

/** A page of a waiting listing. */
export interface Page {
  readonly keys: string[];
  readonly etags: (string | null)[];
  /** Whether it waits for an end that has not come. */
  readonly live: boolean;
  /** Whether more keys follow. */
  readonly more: boolean;
}

/** Whether `watch` was woken before `deadline`, a `performance.now()`; throws once `signal`
 * aborts the listing `what`. */
async function woken(
  what: string,
  watch: Watch,
  deadline: number,
  signal: AbortSignal | undefined,
): Promise<boolean> {
  const abandoned = Promise.withResolvers<"abandoned">();
  const abandon = () => abandoned.resolve("abandoned");
  signal?.addEventListener("abort", abandon);
  if (signal?.aborted) abandon();
  try {
    // A timer may fire up to a millisecond before its delay on this clock.
    for (let left = deadline - performance.now(); left > 0; left = deadline - performance.now()) {
      const pause = delay(Math.ceil(left));
      try {
        const ended = await Promise.race([
          watch.woken.then(() => "woken" as const),
          pause.promise.then(() => "paused" as const),
          abandoned.promise,
        ]);
        if (ended === "woken") return true;
        if (ended === "abandoned") throw new Refused(`${what}: abandoned`);
      } finally {
        pause.cancel();
      }
    }
    if (signal?.aborted) throw new Refused(`${what}: abandoned`);
    return false;
  } finally {
    signal?.removeEventListener("abort", abandon);
  }
}

/** Answers `page` once it differs from the one `wait` names and the end it waits for came, or at
 * the end of the wait. */
export async function listWaiting(
  waiters: Waiters,
  prefix: string,
  wait: NonNullable<ListOptions["wait"]>,
  signal: AbortSignal | undefined,
  page: () => Promise<Page>,
): Promise<Listing> {
  if (!(wait.seconds >= 0 && wait.seconds <= MAX_WAIT_SECONDS)) {
    throw new Refused(`a waiting listing waits 0 to ${MAX_WAIT_SECONDS} s, not ${wait.seconds}`);
  }
  const deadline = performance.now() + wait.seconds * 1000;
  for (;;) {
    // Watching before listing: a key landing after the page wakes the wait.
    const watch = wait.seconds ? await waiters.watch(prefix) : undefined;
    try {
      const { keys, etags, live, more } = await page();
      const etag = pageEtag(keys, etags, more);
      // § h66mjjpt2@aywnx
      if (watch === undefined || (etag !== wait.etag && !live)) return { keys, etag };
      // § end h66mjjpt2
      if (!(await woken(`list ${prefix}`, watch, deadline, signal))) return { keys, etag };
    } finally {
      if (watch !== undefined) waiters.unwatch(watch);
    }
  }
}
