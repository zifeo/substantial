// What the SQLite and the Postgres stores share: an object is a row naming its ETag, and its
// bytes cut in parts, of which a write stores those that changed.
import { read } from "../core.ts";
import { ConfigError, ModuleError } from "../errors.ts";
import type { StoreRetry } from "../settings.ts";
import { changed, Kept, PART_BYTES } from "./kept.ts";
import * as retry from "./retry.ts";
import { Refused } from "./retry.ts";
import {
  type Capabilities,
  type Cas,
  type Create,
  checkAllDays,
  checkDays,
  DAY_MS,
  type Listing,
  type ListOptions,
  type Store,
  type StoreObject,
} from "./store.ts";
import { listWaiting, type Waiters } from "./waiting.ts";

/** The version of the tables this adapter reads and writes. */
const TABLES_VERSION = 1;
/** No key holds this code point, so every key under a prefix sorts before the prefix and it. */
const LAST = "\u{10ffff}";

/** The statements of a file of `sql/` by name. */
export type Statements<Name extends string> = Readonly<Record<Name, string>>;

/** The statements `names` of `sql/<file>`, as the package ships it. */
export async function statements<Name extends string>(
  file: string,
  names: readonly Name[],
): Promise<Statements<Name>> {
  // typescript/src/stores and typescript/dist/stores sit at the same depth, under the root that
  // holds sql/.
  const text = new TextDecoder().decode(
    await read(new URL(`../../../sql/${file}`, import.meta.url)),
  );
  const found = new Map<string, string[]>();
  let lines: string[] = [];
  for (const line of text.split(/\r?\n/)) {
    if (line.startsWith("-- name: ")) {
      lines = [];
      found.set(line.slice("-- name: ".length), lines);
    } else if (!line.startsWith("--")) {
      lines.push(line);
    }
  }
  const statement = (name: Name): [Name, string] => {
    const body = found.get(name)?.join("\n").trim();
    if (!body) throw new ModuleError(`sql/${file} has no statement ${name}`);
    return [name, body];
  };
  return Object.fromEntries(names.map(statement)) as Record<Name, string>;
}

/** Refuses the tables of another version. */
export function checkVersion(where: string, version: number): void {
  // § xe9hw90a2.b@5exyn
  if (version !== TABLES_VERSION) {
    throw new ConfigError(
      `${where} has tables of version ${version}, and this version of Substantial reads ` +
        `version ${TABLES_VERSION}`,
    );
  }
}

/** Bytes a driver answered, without a copy, as a plain `Uint8Array`. */
export function bytesOf(data: Uint8Array): Uint8Array {
  return new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
}

/** What a write stores of a value: parts of it by number, and how many the whole has. */
export interface Parts {
  readonly changed: [number, Uint8Array][];
  readonly count: number;
}

/** A key, its ETag, and whether it expires. */
export type Row = readonly [key: string, etag: string, expires: boolean];

/** The operations of a SQL store over one attempt of each, which a dialect performs as one
 * transaction and fails with a `Fault`. */
export abstract class SqlStore implements Store {
  readonly capabilities: Capabilities = { wait: true };
  protected readonly storeRetry: StoreRetry;
  protected readonly kept = new Kept();
  protected abstract readonly waiters: Waiters;
  readonly #where: string;
  /** When the last sweep began, a `performance.now()`. */
  #swept: number | undefined;
  #sweeping: Promise<void> | undefined;
  #closing = false;

  constructor(where: string, storeRetry: StoreRetry) {
    this.#where = where;
    this.storeRetry = storeRetry;
  }

  /** Writes the value under `etag`, whether it did: over the ETag `named`, whose value has the
   * parts left out, or a missing key for `undefined`, with every part. */
  protected abstract write(
    key: string,
    parts: Parts,
    etag: string,
    expiry: number | undefined,
    named: string | undefined,
  ): Promise<boolean>;

  /** `resolving` marks the get that resolves an ambiguous write. */
  protected abstract read(key: string, resolving: boolean): Promise<StoreObject | undefined>;

  protected abstract page(
    prefix: string,
    after: string,
    below: string,
    most: number,
  ): Promise<Row[]>;

  protected abstract remove(key: string): Promise<void>;

  /** Removes one expired key, whether it found one. */
  protected abstract sweepOne(): Promise<boolean>;

  /** Connects, once. */
  protected abstract connect(): Promise<void>;

  /** Closes the connections; every operation fails from then on. */
  protected abstract release(): Promise<void>;

  /** Writes the value, and answers its new ETag if it did. */
  async #store(
    key: string,
    data: Uint8Array,
    expiry: number | undefined,
    named: string | undefined,
  ): Promise<string | undefined> {
    // § one kaatapbd5@qj1k7
    const etag = crypto.randomUUID().replaceAll("-", "");
    // § ksfa1x0et@k7789
    const over = named === undefined ? undefined : this.kept.get(key, named);
    const parts = {
      changed: changed(data, over),
      count: Math.max(1, Math.ceil(data.length / PART_BYTES)),
    };
    // § end ksfa1x0et
    if (!(await this.write(key, parts, etag, expiry, named))) {
      this.kept.drop(key);
      return undefined;
    }
    this.kept.wrote(key, etag, data, expiry);
    return etag;
  }

  /** Starts a sweep at open and then daily, in the background: at the first operation a day after
   * the last one, so no timer keeps the process alive. */
  #sweepWhenDue(): void {
    // § xkscr444q@wgm1y
    const now = performance.now();
    if (this.#closing || (this.#swept !== undefined && now - this.#swept < DAY_MS)) return;
    this.#swept = now;
    this.#sweeping = this.sweep().catch((e) => {
      if (!this.#closing) console.warn(`substantial: the sweep of ${this.#where} failed:`, e);
    });
  }

  /** Removes the expired keys, one at a time. */
  protected async sweep(): Promise<void> {
    // § xkscr444q.b@zkr74
    while (!this.#closing && (await this.sweepOne()));
  }

  async open(): Promise<void> {
    await retry.withRetry(this.storeRetry, () => this.connect());
    this.#sweepWhenDue();
  }

  async create(key: string, data: Uint8Array, expiry: number | undefined): Promise<Create> {
    checkDays(expiry);
    this.#sweepWhenDue();
    const bytes = new Uint8Array(data);
    return retry.create(
      this.storeRetry,
      bytes,
      async () => {
        const etag = await this.#store(key, bytes, expiry, undefined);
        return etag === undefined ? "exists" : { etag };
      },
      () => this.read(key, true),
    );
  }

  async cas(key: string, data: Uint8Array, etag: string, expiry: number | undefined): Promise<Cas> {
    checkDays(expiry);
    this.#sweepWhenDue();
    const bytes = new Uint8Array(data);
    return retry.cas(
      this.storeRetry,
      bytes,
      etag,
      async () => {
        const written = await this.#store(key, bytes, expiry, etag);
        return written === undefined ? "mismatch" : { etag: written };
      },
      () => this.read(key, true),
    );
  }

  get(key: string): Promise<StoreObject | undefined> {
    this.#sweepWhenDue();
    return retry.withRetry(this.storeRetry, () => this.read(key, false));
  }

  async #listOnce(prefix: string, options: ListOptions): Promise<Listing> {
    const { startAfter = "", maxKeys, wait, signal } = options;
    if (signal?.aborted) throw new Refused(`list ${prefix}: abandoned`);
    const below = prefix + LAST;
    if (wait === undefined) {
      const found = await this.page(prefix, startAfter, below, maxKeys);
      return { keys: found.map(([key]) => key) };
    }
    return listWaiting(this.waiters, prefix, wait, signal, async () => {
      const found = await this.page(prefix, startAfter, below, maxKeys + 1);
      const listed = found.slice(0, maxKeys);
      return {
        keys: listed.map(([key]) => key),
        etags: listed.map(([, etag]) => etag),
        live: wait.ending === true && listed.some(([key, , expires]) => key === prefix && !expires),
        more: found.length > maxKeys,
      };
    });
  }

  list(prefix: string, options: ListOptions): Promise<Listing> {
    this.#sweepWhenDue();
    return retry.withRetry(this.storeRetry, () => this.#listOnce(prefix, options));
  }

  delete(key: string): Promise<void> {
    this.#sweepWhenDue();
    this.kept.drop(key);
    return retry.withRetry(this.storeRetry, () => this.remove(key));
  }

  async checkExpiry(days: readonly number[]): Promise<void> {
    checkAllDays(days);
  }

  async close(): Promise<void> {
    this.#closing = true;
    await this.release();
    // A listing still waiting lists again, which fails at once.
    this.waiters.wake(undefined);
    await this.#sweeping;
  }
}
