// The SQLite adapter, over `node:sqlite`: the store of one machine.
import { Buffer } from "node:buffer";
import { resolve } from "node:path";
import type {
  DatabaseSync,
  SQLInputValue,
  StatementResultingChanges,
  StatementSync,
} from "node:sqlite";
import { setImmediate } from "node:timers/promises";
import { sleep } from "../durations.ts";
import { ConfigError } from "../errors.ts";
import type { StoreRetry } from "../settings.ts";
import type { Clock } from "./memory.ts";
import { Ambiguous, type Fault, Refused, Transient } from "./retry.ts";
import {
  bytesOf,
  checkVersion,
  type Parts,
  type Row,
  SqlStore,
  type Statements,
  statements,
} from "./sql_store.ts";
import { DAY_MS, type StoreObject } from "./store.ts";
import { ATTEMPT_MS, CONNECT_MS, Waiters, type Watch } from "./waiting.ts";

/** `node:sqlite`, loaded when a SQLite store is opened. */
export type SqliteModule = Pick<typeof import("node:sqlite"), "DatabaseSync">;

const SETUP = ["schema", "tables", "version"] as const;
const OPERATIONS = ["create", "cas", "part", "cut", "get", "list", "delete", "sweep"] as const;
type Setup = (typeof SETUP)[number];
type Operation = (typeof OPERATIONS)[number];
export type SqliteStatements = Statements<Setup | Operation>;

/** The statements of `sql/sqlite.sql`. */
export function sqliteStatements(): Promise<SqliteStatements> {
  return statements("sqlite.sql", [...SETUP, ...OPERATIONS]);
}

const TABLES = ["version", "objects", "parts"];
/** The database is the namespace. */
const NS = "";
/** How often a write tries again while another process holds the lock. */
const BUSY_EVERY_MS = 5;
/** How often a listing that waits looks for the writes of other processes. */
const CHANGED_EVERY_MS = 20;

const BUSY = 5;
const READONLY = 8;
const CANTOPEN = 14;
const NOTADB = 26;
const CORRUPT = 11;
/** The result codes by the message SQLite gives them: Deno's errors carry no code. */
const CODES: readonly (readonly [string, number])[] = [
  ["database is locked", BUSY],
  ["attempt to write a readonly database", READONLY],
  ["unable to open database file", CANTOPEN],
  ["file is not a database", NOTADB],
  ["database disk image is malformed", CORRUPT],
];

/** Another connection holds the lock: nothing was done. */
class Busy extends Transient {}

/** The result code of an error of SQLite, 0 for one without, `undefined` for any other error. */
function codeOf(e: unknown): number | undefined {
  const { code, errcode, message } = e as Error & { code?: unknown; errcode?: unknown };
  if (!(e instanceof Error) || code !== "ERR_SQLITE_ERROR") return undefined;
  if (typeof errcode === "number") return errcode & 0xff;
  return CODES.find(([text]) => message.startsWith(text))?.[1] ?? 0;
}

/** An error of a read, or of a write before its transaction began; any other is a bug, thrown as
 * it is. */
function faultOf(e: unknown, what: string): Fault {
  const code = codeOf(e);
  if (code === undefined) throw e;
  const text = `${what}: ${(e as Error).message}`;
  if (code === BUSY) return new Busy(text);
  if (code === READONLY || code === CANTOPEN || code === NOTADB) return new Refused(text);
  return new Transient(text);
}

/** What an empty part is bound as: Node 24.0 binds an array without memory of its own as null. */
const NO_BYTES = new Uint8Array(1).subarray(1);

/** `values` bound by number: Node 24.0 binds no `?1` by position. */
function bound(...values: SQLInputValue[]): Record<string, SQLInputValue> {
  return Object.fromEntries(values.map((value, i) => [`?${i + 1}`, value]));
}

/** The first column of the first row of `sql`. */
function first(db: DatabaseSync, sql: string): unknown {
  return Object.values(db.prepare(sql).get() ?? {})[0];
}

/** The listings waiting on a SQLite store. A write of the store wakes them itself; those of
 * another connection change `data_version`, read while a listing waits. */
class Changes extends Waiters {
  readonly #version: () => Promise<number>;
  #seen: number | undefined;
  #polling = false;

  constructor(version: () => Promise<number>) {
    super();
    this.#version = version;
  }

  async #look(): Promise<void> {
    const version = await this.#version();
    if (version !== this.#seen) {
      this.#seen = version;
      this.wake(undefined);
    }
  }

  override async watch(prefix: string): Promise<Watch> {
    // Read before the caller lists, so a write landing after its page is a change.
    await this.#look();
    const watch = await super.watch(prefix);
    if (!this.#polling) {
      this.#polling = true;
      void this.#poll();
    }
    return watch;
  }

  async #poll(): Promise<void> {
    // § gb6a2evtg@j2rp4
    while (!this.idle) {
      await sleep(CHANGED_EVERY_MS);
      try {
        await this.#look();
      } catch {
        // The listings waiting read the database themselves, and tell what is wrong with it.
      }
    }
    this.#polling = false;
  }
}

interface Open {
  readonly db: DatabaseSync;
  readonly prepared: Readonly<Record<Operation, StatementSync>>;
}

/** `sqlite:<path>`: the database file is the namespace. One connection serves the store, each
 * operation on it synchronous and so whole; a write that finds the lock taken gives the event
 * loop back and tries again. */
export class SqliteStore extends SqlStore {
  readonly #path: string;
  readonly #sqlite: SqliteModule;
  readonly #sql: SqliteStatements;
  readonly #clock: Clock;
  protected readonly waiters: Changes;
  #open: Open | undefined;
  #opening: Promise<Open> | undefined;
  #turn: Promise<void> = Promise.resolve();
  #closed = false;

  constructor(
    path: string,
    storeRetry: StoreRetry,
    sqlite: SqliteModule,
    sql: SqliteStatements,
    clock: Clock = Date.now,
  ) {
    super(path, storeRetry);
    this.#path = path;
    this.#sqlite = sqlite;
    this.#sql = sql;
    this.#clock = clock;
    this.waiters = new Changes(async () => {
      const { db } = await this.#opened();
      return this.#reading(() => first(db, "PRAGMA data_version") as number);
    });
  }

  async #opened(): Promise<Open> {
    if (this.#closed) throw new Refused("the store is closed");
    if (this.#open !== undefined) return this.#open;
    this.#opening ??= this.#connectWhenFree().finally(() => {
      this.#opening = undefined;
    });
    return this.#opening;
  }

  /** The database open, once no other process holds the lock its setup takes. */
  async #connectWhenFree(): Promise<Open> {
    const deadline = performance.now() + CONNECT_MS;
    for (;;) {
      try {
        this.#open = this.#connect();
        return this.#open;
      } catch (e) {
        if (!(e instanceof Busy) || performance.now() >= deadline) throw e;
      }
      await sleep(BUSY_EVERY_MS);
      if (this.#closed) throw new Refused("the store is closed");
    }
  }

  #connect(): Open {
    // § nw02xt8fk@q56j5
    let db: DatabaseSync;
    try {
      // Resolved, so that SQLite reads no URI in it. The driver would wait for a lock on the
      // event loop, so it never does.
      db = new this.#sqlite.DatabaseSync(resolve(this.#path), { timeout: 0 });
    } catch (e) {
      if (codeOf(e) === undefined) throw e;
      throw new ConfigError(`cannot open ${this.#path}: ${(e as Error).message}`);
    }
    try {
      const mode = first(db, "PRAGMA journal_mode = WAL");
      if (mode !== "wal") {
        throw new ConfigError(`${this.#path} has no write-ahead log, its journal is ${mode}`);
      }
      db.exec("PRAGMA synchronous = FULL");
      // § one nw02xt8fk.b@bbgt7
      db.exec("PRAGMA fullfsync = ON");
      db.exec("PRAGMA foreign_keys = ON");
      this.#prepareTables(db);
      const prepare = (name: Operation) => {
        const statement = db.prepare(this.#sql[name]);
        statement.setReturnArrays(true);
        return [name, statement];
      };
      return { db, prepared: Object.fromEntries(OPERATIONS.map(prepare)) };
    } catch (e) {
      db.close();
      const code = codeOf(e);
      if (code === undefined) throw e;
      if (code === NOTADB || code === CORRUPT) {
        throw new ConfigError(`${this.#path} is not a SQLite database: ${(e as Error).message}`);
      }
      const fault = faultOf(e, `open ${this.#path}`);
      throw fault instanceof Refused ? new ConfigError(fault.message) : fault;
    }
  }

  #prepareTables(db: DatabaseSync): void {
    // § xe9hw90a2@n0wce
    db.exec("BEGIN IMMEDIATE");
    const tables = db.prepare(this.#sql.tables).all();
    if (tables.length === 0) {
      db.exec(this.#sql.schema);
    } else if (!TABLES.every((table) => tables.some(({ name }) => name === table))) {
      throw new ConfigError(`${this.#path} holds other tables: name a file of its own`);
    }
    checkVersion(this.#path, first(db, this.#sql.version) as number);
    db.exec("COMMIT");
  }

  #reading<T>(f: () => T): T {
    try {
      return f();
    } catch (e) {
      throw faultOf(e, this.#path);
    }
  }

  /** A turn of the event loop for each transaction: a commit holds it while the disk syncs, and
   * many at once, or a sweep, would leave no turn to timers and sockets. */
  #nextTurn(): Promise<void> {
    this.#turn = this.#turn.then(() => setImmediate());
    return this.#turn;
  }

  /** `f` in one transaction, once no other process holds the write lock; whether it changed
   * `key`, whose listings it wakes. */
  async #transact(
    key: string | undefined,
    f: (prepared: Open["prepared"]) => boolean,
  ): Promise<boolean> {
    // § nw02xt8fk.a@0gm45
    const deadline = performance.now() + ATTEMPT_MS;
    for (;;) {
      await this.#nextTurn();
      const { db, prepared } = await this.#opened();
      try {
        this.#reading(() => db.exec("BEGIN IMMEDIATE"));
        return this.#commit(db, key, () => f(prepared));
      } catch (e) {
        if (!(e instanceof Busy) || performance.now() >= deadline) throw e;
      }
      await sleep(BUSY_EVERY_MS);
    }
  }

  #commit(db: DatabaseSync, key: string | undefined, f: () => boolean): boolean {
    let changed: boolean;
    try {
      changed = f();
      db.exec("COMMIT");
    } catch (e) {
      if (db.isTransaction) db.exec("ROLLBACK");
      if (codeOf(e) === undefined) throw e;
      throw new Ambiguous(`${this.#path}: ${(e as Error).message}`);
    }
    // § one gb6a2evtg@1ffm4
    if (changed && key !== undefined) this.waiters.wake([key]);
    return changed;
  }

  protected async connect(): Promise<void> {
    await this.#opened();
  }

  protected write(
    key: string,
    parts: Parts,
    etag: string,
    expiry: number | undefined,
    named: string | undefined,
  ): Promise<boolean> {
    // § fzg7hw4g5@g9mwx
    return this.#transact(key, (prepared) => {
      const now = this.#clock();
      const row = [NS, key, etag, expiry === undefined ? null : now + expiry * DAY_MS, now];
      let result: StatementResultingChanges;
      if (named === undefined) {
        result = prepared.create.run(bound(...row));
      } else {
        // § kaatapbd5@rr4a2
        result = prepared.cas.run(bound(...row, named));
      }
      if (result.changes === 0) return false;
      // § d4bn4dmmm@hc5ne
      for (const [n, part] of parts.changed) {
        prepared.part.run(bound(NS, key, n, part.length === 0 ? NO_BYTES : part));
      }
      prepared.cut.run(bound(NS, key, parts.count));
      // § end d4bn4dmmm
      return true;
    });
  }

  protected async read(key: string): Promise<StoreObject | undefined> {
    // § d4bn4dmmm.a@0gytp
    const { prepared } = await this.#opened();
    const rows = this.#reading(() =>
      prepared.get.all(bound(NS, key, this.#clock())),
    ) as unknown as [string, Uint8Array][];
    const etag = rows[0]?.[0];
    if (etag === undefined) return undefined;
    return { data: bytesOf(Buffer.concat(rows.map(([, data]) => data))), etag };
  }

  protected async page(prefix: string, after: string, below: string, most: number): Promise<Row[]> {
    const { prepared } = await this.#opened();
    const rows = this.#reading(() =>
      prepared.list.all(bound(NS, prefix, after, below, most, this.#clock())),
    ) as unknown as [string, string, number][];
    return rows.map(([key, etag, expires]) => [key, etag, expires !== 0]);
  }

  protected async remove(key: string): Promise<void> {
    await this.#transact(key, ({ delete: remove }) => remove.run(bound(NS, key)).changes !== 0);
  }

  protected sweepOne(): Promise<boolean> {
    return this.#transact(
      undefined,
      ({ sweep }) => sweep.run(bound(NS, this.#clock())).changes !== 0,
    );
  }

  protected async release(): Promise<void> {
    this.#closed = true;
    await this.#opening?.catch(() => {});
    this.#open?.db.close();
    this.#open = undefined;
  }
}
