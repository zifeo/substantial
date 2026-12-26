// What the tests of the SQL stores share: a connection beside the store's, and drivers whose
// calls a test sees or changes.
import { createHash } from "node:crypto";
import * as sqlite from "node:sqlite";
import pg from "pg";
import { STORE_RETRY, type StoreRetry } from "../src/settings.ts";
import type { CredentialsArg } from "../src/stores/credentials.ts";
import type { Clock } from "../src/stores/memory.ts";
import { openStore } from "../src/stores/open.ts";
import { type PgModule, PostgresStore, postgresStatements } from "../src/stores/postgres_store.ts";
import { parsePostgresUrl } from "../src/stores/sql.ts";
import { SqliteStore, sqliteStatements } from "../src/stores/sqlite_store.ts";
import type { Store } from "../src/stores/store.ts";
import { eventually, postgresUrl } from "./helpers.ts";

export const POSTGRES = await postgresStatements();

const open = new Set<{ close: () => Promise<void> }>();

/** What a test closes once it ends, failed or not. */
export function closing<T extends { close: () => Promise<void> }>(opened: T): T {
  open.add(opened);
  return opened;
}

/** Closes what the test opened: a store left open keeps the process alive. */
export async function closeAll(): Promise<void> {
  const all = [...open];
  open.clear();
  await Promise.all(all.map((opened) => opened.close()));
}

export const bytes = (text: string) => new TextEncoder().encode(text);
export const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** Bytes that differ from one part to the next. */
export function filled(length: number): Uint8Array {
  return Uint8Array.from({ length }, (_, i) => (i + (i >> 8)) & 0xff);
}

export function joined(...parts: Uint8Array[]): Uint8Array {
  return new Uint8Array(Buffer.concat(parts));
}

/** The namespace a Postgres URL names. */
export function namespaceOf(url: string): string {
  return parsePostgresUrl(url).namespace;
}

/** The channel the keys of a namespace are notified on. */
export function channelOf(url: string): string {
  const digest = createHash("sha256").update(namespaceOf(url)).digest("hex");
  return `substantial_${digest.slice(0, 32)}`;
}

/** A connection to the Postgres of the tests, beside those of a store. */
export async function connected(database?: string): Promise<pg.Client> {
  const at = parsePostgresUrl(await postgresUrl());
  const client = new pg.Client({
    host: at.host,
    port: at.port,
    database: database ?? at.database,
    user: process.env.PGUSER,
    password: process.env.PGPASSWORD,
    ssl: false,
  });
  // A database dropped under it; what fails for it is seen by the queries.
  client.on("error", () => {});
  closing({ close: () => client.end() });
  await client.connect();
  return client;
}

/** The first column of the first row. */
export async function scalar(client: pg.Client, text: string, ...values: unknown[]) {
  return (await client.query({ text, values, rowMode: "array" })).rows[0]?.[0];
}

/** The first column of every row. */
export async function column(client: pg.Client, text: string, ...values: unknown[]) {
  return (await client.query({ text, values, rowMode: "array" })).rows.map(([first]) => first);
}

/** `fn` on a connection beside the store's, closed after. */
export async function beside(fn: (raw: pg.Client) => Promise<void>): Promise<void> {
  const raw = await connected();
  try {
    await fn(raw);
  } finally {
    await raw.end();
  }
}

/** `openStore`, the store closed once the test ends. */
export async function opened(url: string, credentials: CredentialsArg): Promise<Store> {
  return closing(await openStore(url, credentials));
}

/** A Postgres store on `url` with what the test changes of it. */
export async function postgresStore(
  url: string,
  options: { credentials?: CredentialsArg; retry?: StoreRetry; pg?: PgModule } = {},
): Promise<PostgresStore> {
  return closing(
    new PostgresStore(
      parsePostgresUrl(url),
      options.credentials ?? "env",
      options.retry ?? STORE_RETRY,
      options.pg ?? pg,
      await postgresStatements(),
    ),
  );
}

/** A query of a store: the name of its statement in `sql/postgres.sql`, `undefined` for one that
 * has none, and its text. */
export interface Asked {
  readonly name: string | undefined;
  readonly text: string;
}

/** `pg` whose queries go through `hook`, which answers what `send` does or something else. */
export function pgThrough(
  // biome-ignore lint/suspicious/noExplicitAny: a result of any query.
  hook: (asked: Asked, send: () => Promise<any>, client: pg.Client) => Promise<any>,
): PgModule {
  class Client extends pg.Client {
    // biome-ignore lint/suspicious/noExplicitAny: every overload of `query`.
    override query(...args: any[]): any {
      const [query] = args;
      const text = typeof query === "string" ? query : query.text;
      const name = typeof query === "string" ? undefined : query.name?.replace("substantial_", "");
      // biome-ignore lint/suspicious/noExplicitAny: every overload of `query`.
      return hook({ name, text }, () => (super.query as any)(...args), this);
    }
  }
  return { Client, DatabaseError: pg.DatabaseError };
}

/** `pg` that trusts the certificates `trusted` holds when it connects, beside what a store asks of
 * TLS: Node sets its default ones from 24.5 on alone. */
export function pgTrusting(trusted: string[]): PgModule {
  class Client extends pg.Client {
    constructor(config: pg.ClientConfig) {
      const { ssl } = config;
      super({ ...config, ssl: typeof ssl === "object" ? { ...ssl, ca: trusted } : ssl });
    }
  }
  return { Client, DatabaseError: pg.DatabaseError };
}

/** A SQLite store on `path` and the connection it opened last. */
export async function sqliteStore(
  path: string,
  clock?: Clock,
): Promise<{ store: SqliteStore; db: () => sqlite.DatabaseSync }> {
  let opened: sqlite.DatabaseSync | undefined;
  class DatabaseSync extends sqlite.DatabaseSync {
    constructor(...args: ConstructorParameters<typeof sqlite.DatabaseSync>) {
      super(...args);
      opened = this;
    }
  }
  const store = new SqliteStore(
    path,
    STORE_RETRY,
    { DatabaseSync },
    await sqliteStatements(),
    clock,
  );
  return { store, db: () => opened as sqlite.DatabaseSync };
}

/** Until a statement of a store waits for a transaction of a test. */
export async function waitingOnALock(raw: pg.Client, statement: string): Promise<void> {
  const waits =
    "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query = $1)";
  await eventually(
    "a statement waiting on a lock",
    async () => (await scalar(raw, waits, statement)) === true,
    20_000,
  );
}

/** The keys of a listing once they changed. */
export async function changedKeys(store: Store, prefix: string, seconds: number) {
  const first = await store.list(prefix, { maxKeys: 10, wait: { seconds: 0 } });
  const wait = { seconds, ...(first.etag === undefined ? {} : { etag: first.etag }) };
  return (await store.list(prefix, { maxKeys: 10, wait })).keys;
}
