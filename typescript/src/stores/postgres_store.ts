// The Postgres adapter, over `pg`, an optional peer dependency.
import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import type { Client } from "pg";
import { delay } from "../durations.ts";
import { ConfigError, SubstantialError } from "../errors.ts";
import type { StoreRetry } from "../settings.ts";
import { type CredentialsArg, Passwords, resolveLogin } from "./credentials.ts";
import { Ambiguous, Fault, Refused, Transient } from "./retry.ts";
import type { PostgresLocation } from "./sql.ts";
import {
  bytesOf,
  checkVersion,
  type Parts,
  type Row,
  SqlStore,
  type Statements,
  statements,
} from "./sql_store.ts";
import type { StoreObject } from "./store.ts";
import { ATTEMPT_MS, CONNECT_MS, Subscription, within } from "./waiting.ts";

/** `pg`, loaded when a Postgres store is opened. */
export type PgModule = Pick<typeof import("pg"), "Client" | "DatabaseError">;

const NAMES = [
  "schema",
  "exists",
  "lock",
  "version",
  "session",
  "create",
  "cas",
  "get",
  "list",
  "delete",
  "sweep",
  "fence",
  "synchronous",
  "notify",
] as const;
type Name = (typeof NAMES)[number];
export type PostgresStatements = Statements<Name>;

/** The statements of `sql/postgres.sql`. */
export function postgresStatements(): Promise<PostgresStatements> {
  return statements("postgres.sql", NAMES);
}

/** A subscription is checked this often. */
const PING_EVERY_MS = 10_000;
/** Shorter than the time after which gateways forget a silent connection. */
const KEEP_ALIVE_MS = 60_000;
/** Postgres refuses a payload of 8000 bytes or more. */
export const PAYLOAD_BYTES = 7999;
/** A password refused, a permission missing, no such database. */
const REFUSALS = /^(28...|42501|3D000)$/;
const BYTEA_OID = 17;

/** A failure of the code rather than of the server or the network: thrown as it is. */
function isBug(e: unknown): boolean {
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

function describe(e: Error): string {
  // Node's error for a host whose every address refused the connection has a code alone.
  return `${e.name}: ${e.message || (e as { code?: string }).code}`;
}

/** `parts` as a `bytea[]` in the binary format of Postgres: the text format, the only one the
 * driver writes an array in, takes two characters a byte. */
export function byteaArray(parts: readonly Uint8Array[]): Buffer {
  // One dimension, no null, the type of the elements, how many they are, the first numbered 1.
  const header = [1, 0, BYTEA_OID, parts.length, 1];
  const size = parts.reduce((bytes, part) => bytes + 4 + part.length, 4 * header.length);
  const array = Buffer.allocUnsafe(size);
  let at = 0;
  for (const field of header) at = array.writeInt32BE(field, at);
  for (const part of parts) {
    at = array.writeInt32BE(part.length, at);
    array.set(part, at);
    at += part.length;
  }
  return array;
}

/** `keys` one per line, in as few payloads as Postgres takes. */
export function payloadsOf(keys: readonly string[]): string[] {
  const payloads: string[] = [];
  let lines: string[] = [];
  let bytes = 0;
  for (const key of keys) {
    const length = Buffer.byteLength(key);
    if (lines.length > 0 && bytes + 1 + length > PAYLOAD_BYTES) {
      payloads.push(lines.join("\n"));
      lines = [];
    }
    bytes = lines.length === 0 ? length : bytes + 1 + length;
    lines.push(key);
  }
  if (lines.length > 0) payloads.push(lines.join("\n"));
  return payloads;
}

/** At most `most` connections, each held by one operation at a time; an operation that finds none
 * free waits for its turn.
 *
 * Not the driver's own pool: its connections share one user name, which a provider may change. */
class Pool {
  readonly #most: number;
  readonly #open: () => Promise<Client>;
  readonly #isOpen: (client: Client) => boolean;
  readonly #idle: Client[] = [];
  readonly #waiting: (() => void)[] = [];
  #free: number;

  constructor(most: number, open: () => Promise<Client>, isOpen: (client: Client) => boolean) {
    this.#most = most;
    this.#free = most;
    this.#open = open;
    this.#isOpen = isOpen;
  }

  async #take(): Promise<void> {
    if (this.#free > 0) {
      this.#free -= 1;
      return;
    }
    const { promise, resolve } = Promise.withResolvers<void>();
    this.#waiting.push(resolve);
    try {
      await within(ATTEMPT_MS, `one of ${this.#most} connections`, () => promise);
    } catch (e) {
      const at = this.#waiting.indexOf(resolve);
      if (at < 0) this.#give();
      else this.#waiting.splice(at, 1);
      throw e;
    }
  }

  #give(): void {
    const next = this.#waiting.shift();
    if (next === undefined) this.#free += 1;
    else next();
  }

  async acquire(): Promise<Client> {
    await this.#take();
    try {
      for (let idle = this.#idle.pop(); idle !== undefined; idle = this.#idle.pop()) {
        if (this.#isOpen(idle)) return idle;
      }
      return await this.#open();
    } catch (e) {
      this.#give();
      throw e;
    }
  }

  /** Takes back a connection acquired, one closed meanwhile to be forgotten. */
  release(client: Client): void {
    if (this.#isOpen(client)) this.#idle.push(client);
    this.#give();
  }

  /** Resolves once every connection is back, for good. */
  async drained(): Promise<void> {
    for (let i = 0; i < this.#most; i += 1) await this.#take();
  }
}

/** `postgres://`: the objects of the namespace `<ns>` are the rows of that `ns` in the tables of
 * the schema `substantial`. `storeRetry` is the only retry. */
export class PostgresStore extends SqlStore {
  readonly #location: PostgresLocation;
  readonly #pg: PgModule;
  readonly #sql: PostgresStatements;
  readonly #where: string;
  readonly #passwords: Passwords;
  readonly #channel: string;
  protected readonly waiters: Subscription;
  /** Every connection open, or opening. */
  readonly #clients = new Set<Client>();
  #pool: Pool | undefined;
  #pooling: Promise<Pool> | undefined;
  #written = new Set<string>();
  #telling: Promise<void> | undefined;
  #closed = false;

  constructor(
    location: PostgresLocation,
    credentials: CredentialsArg,
    storeRetry: StoreRetry,
    pg: PgModule,
    sql: PostgresStatements,
  ) {
    const where = `${location.host}:${location.port}/${location.database}`;
    super(where, storeRetry);
    this.#where = where;
    this.#location = location;
    this.#pg = pg;
    this.#sql = sql;
    this.#passwords = new Passwords(resolveLogin(credentials), ATTEMPT_MS);
    const digest = createHash("sha256").update(location.namespace).digest("hex");
    this.#channel = `substantial_${digest.slice(0, 32)}`;
    this.waiters = new Subscription(this.#channel, storeRetry, (ready) => this.#listen(ready));
  }

  /** The rows a statement of `sql/` answers, prepared once on each connection. */
  async #rows(client: Client, name: Name, ...values: unknown[]): Promise<unknown[][]> {
    const text = this.#sql[name];
    const query = { name: `substantial_${name}`, text, values, rowMode: "array" as const };
    return (await client.query(query)).rows;
  }

  async #one(client: Client, name: Name, ...values: unknown[]): Promise<unknown> {
    return (await this.#rows(client, name, ...values))[0]?.[0];
  }

  /** Closes a connection at once, whatever it is doing. */
  #destroy(client: Client): void {
    this.#clients.delete(client);
    client.connection.stream.destroy();
  }

  /** A session checked to keep what it acknowledges. */
  async #open(): Promise<Client> {
    const { username, password } = await this.#passwords.get();
    if (username === undefined) {
      throw new ConfigError("the Password of a Postgres store needs a username");
    }
    if (this.#closed) throw new Refused("the store is closed");
    const { host, port, database, tls, standby } = this.#location;
    const client = new this.#pg.Client({
      host,
      port,
      database,
      user: username,
      password,
      // Given whole, so that no variable of the environment changes them.
      ssl: tls ? { rejectUnauthorized: true } : false,
      sslnegotiation: "postgres",
      connectionTimeoutMillis: CONNECT_MS,
      keepAlive: true,
      keepAliveInitialDelayMillis: KEEP_ALIVE_MS,
    });
    // `pg` takes `PGOPTIONS` in its place when it is given none.
    (
      client as unknown as { connectionParameters: { options?: string } }
    ).connectionParameters.options = undefined;
    this.#clients.add(client);
    // A failure reaches the queries; an `error` event without a listener would end the process.
    client.on("error", () => this.#destroy(client));
    client.on("end", () => this.#clients.delete(client));
    try {
      await client.connect();
      // Not as startup parameters, which a pooler refuses.
      // § fzk991nvt.a@8yxjw
      const { rows } = await within(CONNECT_MS, "session", () =>
        client.query<Record<string, boolean>>(this.#sql.session),
      );
      const [session] = rows;
      // § end fzk991nvt.a
      // § fzk991nvt.b@cda21
      if (!session?.fsync) {
        throw new ConfigError(`${this.#where} runs with fsync off, so a crash loses writes`);
      }
      if (!session.utf8) {
        throw new ConfigError(
          `${this.#where} has the encoding of another database than UTF-8, which keys need: ` +
            "create it with ENCODING 'UTF8'",
        );
      }
      if (session.standby) {
        throw new ConfigError(`${this.#where} is a standby: name its primary`);
      }
      if (standby && !session.synchronous) {
        throw new ConfigError(
          `${this.#where} names no synchronous standby: set synchronous_standby_names, or ` +
            "standby=none in the URL",
        );
      }
      // § end fzk991nvt.b
      return client;
    } catch (e) {
      this.#destroy(client);
      throw e;
    }
  }

  async #connected(): Promise<Pool> {
    if (this.#closed) throw new Refused("the store is closed");
    if (this.#pool !== undefined) return this.#pool;
    this.#pooling ??= this.#connect().finally(() => {
      this.#pooling = undefined;
    });
    return this.#pooling;
  }

  async #connect(): Promise<Pool> {
    // One connection listens.
    // § x2qrbh9jk.b@28k9z
    const pool = new Pool(
      this.#location.connections - 1,
      () => this.#open(),
      (client) => this.#clients.has(client),
    );
    // § end x2qrbh9jk.b
    const client = await pool.acquire();
    try {
      await within(ATTEMPT_MS, "the tables", () => this.#tables(client));
    } catch (e) {
      this.#destroy(client);
      throw e;
    }
    pool.release(client);
    this.#pool = pool;
    return pool;
  }

  async #tables(client: Client): Promise<void> {
    // § xe9hw90a2@x0z3c
    let version: unknown;
    try {
      if (!(await this.#one(client, "exists"))) {
        await client.query("BEGIN");
        await this.#one(client, "lock");
        if (!(await this.#one(client, "exists"))) await client.query(this.#sql.schema);
        await client.query("COMMIT");
      }
      version = await this.#one(client, "version");
    } catch (e) {
      // § xe9hw90a2.a@8w11b
      if (!(e instanceof this.#pg.DatabaseError && e.code === "42501")) throw e;
      throw new ConfigError(
        `${this.#where} has no tables this role may use (${e.message}). Run these statements ` +
          "as a role that may create them, then grant this role USAGE on the schema and SELECT, " +
          `INSERT, UPDATE and DELETE on its tables:\n${this.#sql.schema}`,
      );
    }
    checkVersion(this.#where, version as number);
  }

  /** One attempt: a `write` that failed once sent is `Ambiguous`, as its commit may stand. A
   * connection it failed on may still answer it, so it serves nothing more. */
  async #attempt<T>(what: string, op: (client: Client) => Promise<T>, write = false): Promise<T> {
    let pool: Pool | undefined;
    let client: Client | undefined;
    try {
      pool = await this.#connected();
      client = await pool.acquire();
      const held = client;
      return await within(ATTEMPT_MS, "the statement", () => op(held));
    } catch (e) {
      if (client !== undefined) this.#destroy(client);
      throw this.#faultOf(what, e, write && client !== undefined);
    } finally {
      if (client !== undefined) pool?.release(client);
    }
  }

  #faultOf(what: string, e: unknown, sent: boolean): unknown {
    if (e instanceof ConfigError) {
      // Of a server that passed the checks at open, it is a failover in progress.
      return this.#pool === undefined ? e : new Transient(`${what}: ${e.message}`);
    }
    if (isBug(e)) return e;
    const text = `${what}: ${describe(e as Error)}`;
    if (e instanceof this.#pg.DatabaseError && REFUSALS.test(e.code ?? "")) {
      return new Refused(text);
    }
    return sent ? new Ambiguous(text) : new Transient(text);
  }

  /** What `write` answers on `client`, once its commit waited for the standby to the end. */
  async #replicated(client: Client, write: () => Promise<unknown>): Promise<unknown> {
    if (!this.#location.standby) return write();
    const warnings: (string | undefined)[] = [];
    const warned = ({ code, message }: { code?: string | undefined; message?: string }) => {
      if (code?.startsWith("01")) warnings.push(message);
    };
    // § fzk991nvt.d@wdkpk
    client.on("notice", warned);
    let answer: unknown;
    try {
      answer = await write();
      if (!(await this.#one(client, "synchronous"))) {
        throw new Ambiguous(`${this.#where} names no synchronous standby any more`);
      }
    } finally {
      client.off("notice", warned);
    }
    if (warnings.length > 0) {
      throw new Ambiguous(`${this.#where} stopped waiting for its standby: ${warnings[0]}`);
    }
    return answer;
  }

  /** A write of `key` in one statement, so one transaction, whether it changed it. */
  async #change(
    what: string,
    key: string,
    name: "create" | "cas" | "delete",
    ...values: unknown[]
  ): Promise<boolean> {
    // § fzk991nvt@qxh5q
    const change = async (client: Client) => {
      // silcrow:follow
      const changed = await this.#replicated(client, () =>
        this.#one(client, name, this.#location.namespace, key, ...values),
      );
      if (changed) this.#tell(key);
      // It wrote nothing, so waited for nothing, and what it found may be a write whose own wait
      // was cut short.
      else await this.#fence(client);
      return changed === true;
    };
    try {
      return await this.#attempt(`${what} ${key}`, change, true);
    } catch (e) {
      // It may have committed.
      if (e instanceof Ambiguous) this.#tell(key);
      throw e;
    }
  }

  /** Returns once the standby has every commit `client` saw. */
  async #fence(client: Client): Promise<void> {
    if (!this.#location.standby) return;
    // § fzk991nvt.c@k8f18
    // silcrow:follow
    await this.#replicated(client, () => this.#one(client, "fence"));
  }

  protected async connect(): Promise<void> {
    await this.#attempt("connect", async () => {});
    this.waiters.unwatch(await this.waiters.watch(""));
  }

  protected write(
    key: string,
    { changed, count }: Parts,
    etag: string,
    expiry: number | undefined,
    named: string | undefined,
  ): Promise<boolean> {
    const data = byteaArray(changed.map(([, part]) => part));
    const days = expiry ?? null;
    if (named === undefined) return this.#change("create", key, "create", etag, days, data);
    const numbers = changed.map(([n]) => n);
    return this.#change("cas", key, "cas", etag, days, numbers, data, count, named);
  }

  protected read(key: string, resolving: boolean): Promise<StoreObject | undefined> {
    return this.#attempt(
      `get ${key}`,
      async (client) => {
        const [found] = await this.#rows(client, "get", this.#location.namespace, key);
        if (resolving) await this.#fence(client);
        if (found === undefined) return undefined;
        const [etag, data] = found as [string, Buffer];
        return { data: bytesOf(data), etag };
      },
      resolving,
    );
  }

  protected async page(prefix: string, after: string, below: string, most: number): Promise<Row[]> {
    const { namespace } = this.#location;
    return (await this.#attempt(`list ${prefix}`, (client) =>
      this.#rows(client, "list", namespace, prefix, after, below, most),
    )) as unknown as Row[];
  }

  protected async remove(key: string): Promise<void> {
    await this.#change("delete", key, "delete");
  }

  protected async sweepOne(): Promise<boolean> {
    const { namespace } = this.#location;
    return (await this.#attempt("sweep", (client) =>
      this.#one(client, "sweep", namespace),
    )) as boolean;
  }

  /** Notifies the listings that wait on `key`, with the keys written while it notified the last
   * ones. */
  #tell(key: string): void {
    this.#written.add(key);
    this.#telling ??= this.#notify();
  }

  async #notify(): Promise<void> {
    // § wg77e5gqn@w5eft
    while (this.#written.size > 0) {
      const payloads = payloadsOf([...this.#written]);
      this.#written.clear();
      try {
        await this.#attempt("notify", (client) =>
          this.#rows(client, "notify", this.#channel, payloads),
        );
      } catch (e) {
        // The listings waiting on them list again at the end of their wait.
        if (!(e instanceof Fault)) console.error("substantial: keys not notified:", e);
      }
    }
    this.#telling = undefined;
  }

  /** Listens on the namespace's channel, ready once a notification came back: a pooler that shares
   * a session between clients takes the `LISTEN` and delivers nothing. */
  async #listen(ready: () => void): Promise<never> {
    await this.#connected();
    const client = await this.#open();
    const lost = Promise.withResolvers<never>();
    lost.promise.catch(() => {});
    const heard = Promise.withResolvers<void>();
    client.on("end", () => lost.reject(new Transient("the listening connection was lost")));
    client.on("notification", ({ payload = "" }) => {
      heard.resolve();
      this.waiters.wake(payload.split("\n"));
    });
    const quiet = (ms: number) => {
      const late = delay(ms);
      return Promise.race([lost.promise, late.promise]).finally(late.cancel);
    };
    try {
      await within(CONNECT_MS, "LISTEN", () => client.query(`LISTEN ${this.#channel}`));
      await this.#attempt("notify", (c) => this.#rows(c, "notify", this.#channel, [""]));
      const delivered = await Promise.race([
        heard.promise.then(() => true),
        quiet(CONNECT_MS).then(() => false),
      ]);
      if (!delivered) {
        // § wg77e5gqn.b@exeyc
        throw new ConfigError(
          `${this.#where} delivered no notification in ${CONNECT_MS / 1000} s: a pooler that ` +
            "shares a session between clients, as PgBouncer in transaction mode, cannot; pool " +
            "by session, or connect to Postgres itself",
        );
      }
      ready();
      // § wg77e5gqn.a@svx2n
      for (;;) {
        await quiet(PING_EVERY_MS);
        await within(PING_EVERY_MS, "SELECT 1", () => client.query("SELECT 1"));
      }
    } finally {
      this.#destroy(client);
    }
  }

  protected async release(): Promise<void> {
    // The keys written last are still told, and what is under way answered, each for a while.
    const settled = async (work: Promise<void>) => {
      const late = delay(CONNECT_MS);
      await Promise.race([work.catch(() => {}), late.promise]);
      late.cancel();
    };
    if (this.#telling !== undefined) await settled(this.#telling);
    await this.waiters.close();
    this.#closed = true;
    if (this.#pool !== undefined) await settled(this.#pool.drained());
    this.#pool = undefined;
    for (const client of this.#clients) this.#destroy(client);
  }
}
