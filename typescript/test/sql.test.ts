// The SQL stores: their URLs, their tables, and the races a value held in several rows opens. The
// tests that stop the standby are in `serial/postgres_failover.test.ts`.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import { rm } from "node:fs/promises";
import { connect as connectTo, createServer, type Socket } from "node:net";
import { join } from "node:path";
import * as sqlite from "node:sqlite";
import { afterEach, test } from "node:test";
import { setImmediate } from "node:timers/promises";
import * as tls from "node:tls";
import type pg from "pg";
import { createOn } from "../src/client.ts";
import {
  ConfigError,
  type Context,
  Credentials,
  milliseconds,
  Password,
  workflow,
} from "../src/mod.ts";
import { STORE_RETRY } from "../src/settings.ts";
import { measured, Sent } from "../src/stores/attempts.ts";
import { PAYLOAD_BYTES, type PostgresStore, payloadsOf } from "../src/stores/postgres_store.ts";
import { Transient } from "../src/stores/retry.ts";
import { type PostgresLocation, parsePostgresUrl } from "../src/stores/sql.ts";
import type { Parts, SqlStore } from "../src/stores/sql_store.ts";
import { DAY_MS, type Store, StoreFailure } from "../src/stores/store.ts";
import { listWaiting, pageEtag, Subscription, Waiters } from "../src/stores/waiting.ts";
import {
  eachAdapter,
  eventually,
  kind,
  LONG,
  postgresUrl,
  Recording,
  script,
  tempDir,
  token,
  value,
} from "./helpers.ts";
import {
  beside,
  bytes,
  changedKeys,
  channelOf,
  closeAll,
  column,
  connected,
  filled,
  joined,
  namespaceOf,
  opened,
  POSTGRES,
  pause,
  pgThrough,
  pgTrusting,
  postgresStore,
  scalar,
  sqliteStore,
  waitingOnALock,
} from "./sql_helpers.ts";

const OK = "postgres://h:1/db/ns?tls=on&standby=sync&connections=2";
/** One attempt, for a failure the test means. */
const ONCE = { ...STORE_RETRY, attempts: 1 };
const SQL = ["sqlite", "postgres"] as const;

afterEach(closeAll);

// A wait that ends unwoken answers the page it listed before: what a listing answers shows whether
// it was woken, however slow the machine.

async function etag(store: Store, key: string): Promise<string> {
  const found = await store.get(key);
  assert.ok(found !== undefined, key);
  return found.etag;
}

/** The ETag of a write that did. */
function written(outcome: { etag: string } | "mismatch" | "exists"): string {
  assert.ok(typeof outcome === "object", String(outcome));
  return outcome.etag;
}

const isConfigError = (pattern: RegExp) => (e: unknown) => {
  assert.ok(e instanceof ConfigError, String(e));
  assert.match(e.message, pattern);
  return true;
};

async function inTempDir(fn: (dir: string) => Promise<void>): Promise<void> {
  const dir = tempDir();
  try {
    await fn(dir);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

/** `fn` on a Postgres store of a fresh namespace and a connection beside it. */
async function withPostgres(
  fn: (store: PostgresStore, raw: pg.Client, url: string) => Promise<void>,
): Promise<void> {
  const url = await postgresUrl();
  const store = await postgresStore(url);
  try {
    await beside((raw) => fn(store, raw, url));
  } finally {
    await store.close();
  }
}

/** `fn` on a database of its own, given its name and the URL of a namespace in it. */
async function onFreshDatabase(
  raw: pg.Client,
  fn: (name: string, url: string) => Promise<void>,
  options = "",
): Promise<void> {
  const name = `test_${token()}`;
  await raw.query(`CREATE DATABASE ${name} ${options}`);
  try {
    const at = parsePostgresUrl(await postgresUrl());
    await fn(
      name,
      `postgres://${at.host}:${at.port}/${name}/ns?tls=off&standby=sync&connections=3`,
    );
  } finally {
    await raw.query(`DROP DATABASE ${name} WITH (FORCE)`);
  }
}

test("a Postgres URL names every part", () => {
  assert.deepEqual(parsePostgresUrl(OK), {
    host: "h",
    port: 1,
    database: "db",
    namespace: "ns",
    tls: true,
    standby: true,
    connections: 2,
  } satisfies PostgresLocation);
  assert.equal(parsePostgresUrl(OK.replace("h:1", "[::1]:1")).host, "::1");
  assert.equal(parsePostgresUrl(OK.replace("/ns", "/a/b")).namespace, "a/b");
  for (const [wrong, why] of [
    [OK.replace("h:1", "h"), /host:port/],
    [OK.replace("h:1", ":1"), /host:port/],
    [OK.replace("h:1", "h:65536"), /host:port/],
    [OK.replace("h:1", "h:\u0661"), /host:port/],
    [OK.replace("h:1", "u:p@h:1"), /credentials/],
    [OK.replace("/ns", ""), /no namespace/],
    [OK.replace("/ns", "/a//b"), /no namespace/],
    [OK.replace("/db", "/d%62"), /no database/],
    [OK.replace("&standby=sync", ""), /standby is required/],
    [OK.replace("sync", "async"), /sync or none/],
    [OK.replace("tls=on", "tls=yes"), /on or off/],
    [OK.replace("connections=2", "connections=1"), /from 2/],
    [OK.replace("connections=2", "connections=2.5"), /from 2/],
    [`${OK}&db=1`, /unknown query parameter db/],
    [`${OK}&tls=on`, /given twice/],
    [`${OK}#x`, /fragment/],
  ] as const) {
    assert.throws(() => parsePostgresUrl(wrong), isConfigError(why), wrong);
  }
});

test("a Postgres store takes a user and its password", async () => {
  for (const refused of [undefined, "environment" as "env"]) {
    await assert.rejects(opened(OK, refused), isConfigError(/a Postgres store takes/));
  }
  const keys = new Credentials({ accessKeyId: "id", secretAccessKey: "secret" });
  await assert.rejects(opened(OK, keys), isConfigError(/a Postgres store takes/));
  const { PGUSER, PGPASSWORD } = process.env as Record<string, string>;
  try {
    delete process.env.PGUSER;
    await assert.rejects(opened(OK, "env"), isConfigError(/PGUSER/));
  } finally {
    process.env.PGUSER = PGUSER;
  }
  const url = await postgresUrl();
  const nobody = await opened(url, new Password({ password: "p" }));
  await assert.rejects(nobody.open(), isConfigError(/needs a username/));
  await nobody.close();
  const wrong = await opened(url, new Password({ password: "p", username: "nobody" }));
  await assert.rejects(
    wrong.open(),
    (e) => e instanceof StoreFailure && /password authentication failed/.test(e.message),
  );
  await wrong.close();
  let asked = 0;
  const store = await opened(url, () => {
    asked += 1;
    return { password: PGPASSWORD as string, username: PGUSER as string };
  });
  await store.open();
  assert.equal(asked, 1, "one password for every connection");
  await store.close();
});

test("SQLite takes no credentials", () =>
  inTempDir(async (dir) => {
    await assert.rejects(opened(`sqlite:${dir}/x.db`, "env"), isConfigError(/no credentials/));
  }));

const FIRST = filled(10_240);
/** `FIRST` with a byte of its part 4 changed and a part added. */
const GROWN = joined(FIRST.subarray(0, 5000), bytes("!"), FIRST.subarray(5001), bytes("tail"));

test("Postgres writes the parts that differ", () =>
  withPostgres(async (store, raw, url) => {
    const versions = async () =>
      new Map<number, string>(
        (
          await raw.query({
            text: "SELECT n, xmin::text FROM substantial.parts WHERE ns = $1 AND key = 'runs/h'",
            values: [namespaceOf(url)],
            rowMode: "array",
          })
        ).rows as [number, string][],
      );
    await store.create("runs/h", FIRST, undefined);
    const before = await versions();
    assert.equal(before.size, 10);
    // From another store, which kept nothing: the database compares.
    const other = await postgresStore(url);
    try {
      written(await other.cas("runs/h", GROWN, await etag(store, "runs/h"), undefined));
      const after = await versions();
      const differ = [...after].filter(([n, xmin]) => xmin !== before.get(n)).map(([n]) => n);
      assert.deepEqual(differ.sort(), [10, 4]);
      assert.deepEqual(await value(store, "runs/h"), GROWN);
    } finally {
      await other.close();
    }
    const cut = FIRST.subarray(0, 1500);
    written(await store.cas("runs/h", cut, await etag(store, "runs/h"), undefined));
    assert.deepEqual([...(await versions()).keys()].sort(), [0, 1]);
    assert.deepEqual(await value(store, "runs/h"), new Uint8Array(cut));
  }));

test("SQLite writes the parts that differ", () =>
  inTempDir(async (dir) => {
    const { store } = await sqliteStore(join(dir, "x.db"));
    const { store: other, db } = await sqliteStore(join(dir, "x.db"));
    await store.create("runs/h", FIRST, undefined);
    const named = await etag(other, "runs/h");
    const total = () =>
      (db().prepare("SELECT total_changes() AS n").get() as { n: number }).n as number;
    const before = total();
    written(await other.cas("runs/h", GROWN, named, undefined));
    assert.equal(total() - before, 3, "the object and two parts");
    assert.deepEqual(await value(store, "runs/h"), GROWN);
    await store.close();
    await other.close();
  }));

/** `fn` on two stores of one namespace, as two processes open, for each SQL adapter. */
function eachPair(
  title: string,
  fn: (one: SqlStore, two: SqlStore, adapter: (typeof SQL)[number]) => Promise<void>,
): void {
  for (const adapter of SQL) {
    test(`${title} [${adapter}]`, () =>
      inTempDir(async (dir) => {
        const [url, login] =
          adapter === "sqlite"
            ? ([`sqlite:${dir}/x.db`, undefined] as const)
            : ([await postgresUrl(), "env"] as const);
        const one = (await opened(url, login)) as SqlStore;
        const two = (await opened(url, login)) as SqlStore;
        try {
          await fn(one, two, adapter);
        } finally {
          await one.close();
          await two.close();
        }
      }));
  }
}

/** What each write of the store sends its database from now on. */
function sentBy(store: SqlStore): Parts[] {
  type Writes = { write(key: string, parts: Parts, ...rest: unknown[]): Promise<boolean> };
  const writes = store as unknown as Writes;
  const sent: Parts[] = [];
  const write = writes.write.bind(store);
  writes.write = (key, parts, ...rest) => {
    sent.push(parts);
    return write(key, parts, ...rest);
  };
  return sent;
}

eachPair("a cas over its own write sends the parts that differ", async (one, two) => {
  const sent = sentBy(one);
  const write = async (store: Store, data: Uint8Array, named: string, expiry?: number) => {
    const next = written(await store.cas("runs/h", data, named, expiry));
    assert.deepEqual(await value(two, "runs/h"), new Uint8Array(data));
    return next;
  };
  const numbers = () => sent.at(-1)?.changed.map(([n]) => n);
  const all = (count: number) => Array.from({ length: count }, (_, n) => n);

  // The caller uses its buffer again, for what the store must neither send nor compare with.
  const reused = Buffer.from(FIRST);
  const creating = one.create("runs/h", reused, undefined);
  reused.fill(0);
  const created = written(await creating);
  assert.deepEqual(numbers(), all(10));
  assert.deepEqual(await value(two, "runs/h"), FIRST);
  let named = await write(one, GROWN, created);
  assert.deepEqual(numbers(), [4, 10]);
  named = await write(one, GROWN, named);
  assert.deepEqual(numbers(), []);
  named = await write(one, FIRST.subarray(0, 1500), named);
  assert.deepEqual(numbers(), [1]);
  assert.equal(sent.at(-1)?.count, 2);

  const stale = new Uint8Array(5000);
  assert.equal(await one.cas("runs/h", stale, created, undefined), "mismatch");
  named = await write(two, FIRST, named);
  named = await write(one, GROWN, named);
  assert.deepEqual(numbers(), all(11), "over the write of another store");
  named = await write(one, FIRST, named, 1);
  named = await write(one, GROWN, named);
  assert.deepEqual(numbers(), all(11), "a value that expires is not kept");
  await one.delete("runs/h");
  const { kept } = one as unknown as { kept: { size: unknown } };
  assert.deepEqual(kept.size, { values: 0, bytes: 0 });
});

eachPair("two stores write one key in turns", async (one, two) => {
  let seed = 7;
  const random = (below: number) => {
    seed = (seed * 48_271) % 2_147_483_647;
    return seed % below;
  };
  const pick = <T>(from: readonly T[]) => from[random(from.length)] as T;
  let data = new Uint8Array();
  let named = written(await one.create("runs/h", data, undefined));
  for (let i = 0; i < 150; i += 1) {
    const at = random(data.length + 1);
    const added = Uint8Array.from({ length: pick([0, 1, 1024, 2500]) }, () => random(256));
    const rest = data.subarray(at + pick([0, 1, 1024, 3000]));
    data = joined(data.subarray(0, at), added, rest) as Uint8Array<ArrayBuffer>;
    named = written(await pick([one, two]).cas("runs/h", data, named, undefined));
    assert.deepEqual(await value(pick([one, two]), "runs/h"), data);
  }
});

test("a create that waited for a delete keeps its parts", () =>
  withPostgres(async (store, raw, url) => {
    await store.create("runs/h", new Uint8Array(3000), undefined);
    const other = await connected();
    await other.query("BEGIN");
    await scalar(other, POSTGRES.delete, namespaceOf(url), "runs/h");
    const creating = store.create("runs/h", bytes("new"), undefined);
    await waitingOnALock(raw, POSTGRES.create);
    await other.query("COMMIT");
    await other.end();
    written(await creating);
    assert.deepEqual(await value(store, "runs/h"), bytes("new"));
  }));

test("a delete that waited for a cas removes its parts", () =>
  withPostgres(async (store, raw, url) => {
    const ns = namespaceOf(url);
    await store.create("runs/h", new Uint8Array(2048), undefined);
    const other = await connected();
    await other.query("BEGIN");
    const named = await etag(store, "runs/h");
    const sent = [[2], [Buffer.from("2")], 3];
    assert.ok(await scalar(other, POSTGRES.cas, ns, "runs/h", "e2", null, ...sent, named));
    const deleting = store.delete("runs/h");
    await waitingOnALock(raw, POSTGRES.delete);
    const creating = store.create("runs/h", bytes("new"), undefined);
    await waitingOnALock(raw, POSTGRES.create);
    await other.query("COMMIT");
    await other.end();
    await deleting;
    const created = (await creating) !== "exists";
    assert.deepEqual(await value(store, "runs/h"), created ? bytes("new") : undefined);
    const left = "SELECT count(*)::integer FROM substantial.parts WHERE ns = $1";
    assert.equal(await scalar(raw, left, ns), created ? 1 : 0);
  }));

/** A proxy to the Postgres of the tests on a port of its own; `serve` joins each connection it
 * takes to one it opens. */
async function proxied(
  serve: (client: Socket, server: Socket) => void,
): Promise<{ url: string; close: () => void }> {
  const url = await postgresUrl();
  const at = parsePostgresUrl(url);
  const sockets = new Set<Socket>();
  const proxy = createServer((client) => {
    const server = connectTo(at.port, at.host);
    for (const socket of [client, server]) {
      sockets.add(socket);
      socket.on("error", () => {});
    }
    client.on("close", () => server.destroy());
    server.on("close", () => client.destroy());
    serve(client, server);
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  const { port } = proxy.address() as { port: number };
  return {
    url: url.replace(`${at.host}:${at.port}`, `127.0.0.1:${port}`),
    close: () => {
      for (const socket of sockets) socket.destroy();
      proxy.close();
    },
  };
}

test("a write whose answer is lost is resolved, and told", async () => {
  // Cuts the connection a create is sent on once the create is there for others to see.
  let losing = false;
  let cut = 0;
  const proxy = await proxied((client, server) => {
    let lost = false;
    client.on("data", (data) => {
      if (losing && data.includes(POSTGRES.create.slice(0, 40))) {
        losing = false;
        lost = true;
        cut += 1;
        void beside(async (raw) => {
          const found = "SELECT 1 FROM substantial.objects WHERE ns = $1 AND key = 'due/x/a'";
          await eventually(
            "the create committed",
            async () => (await scalar(raw, found, namespaceOf(proxy.url))) === 1,
            20_000,
          );
          client.destroy();
        });
      }
      server.write(data);
    });
    server.on("data", (data) => {
      if (!lost) client.write(data);
    });
  });
  const [store, other] = [await postgresStore(proxy.url), await postgresStore(await postgresUrl())];
  try {
    await store.open();
    const listing = changedKeys(store, "due/x/", 20);
    await pause(300);
    losing = true;
    written(await store.create("due/x/a", bytes("v"), undefined));
    assert.equal(cut, 1, "its answer was lost");
    assert.deepEqual(await listing, ["due/x/a"]);
    assert.deepEqual(await value(store, "due/x/a"), bytes("v"));
  } finally {
    await store.close();
    await other.close();
    proxy.close();
  }
});

test("Postgres uses a schema made beforehand", () =>
  beside((raw) =>
    onFreshDatabase(raw, async (name, url) => {
      const admin = await connected(name);
      await admin.query("CREATE SCHEMA substantial");
      await admin.end();
      const store = await opened(url, "env");
      await store.open();
      assert.equal(kind(await store.create("runs/h", bytes("v"), undefined)), "created");
      await store.close();
    }),
  ));

test("a store that waited for the tables finds them", () =>
  beside((raw) =>
    onFreshDatabase(raw, async (name, url) => {
      const other = await connected(name);
      await other.query("BEGIN");
      await other.query(POSTGRES.lock);
      const store = await opened(url, "env");
      const sent = new Sent();
      const opening = measured(sent, () => store.open());
      await waitingOnALock(raw, POSTGRES.lock);
      await other.query(POSTGRES.schema);
      await other.query("COMMIT");
      await opening;
      assert.equal(sent.n, 1, "it creates no table again");
      await other.end();
      await store.close();
    }),
  ));

test("a database in another encoding is refused", () =>
  beside((raw) =>
    onFreshDatabase(
      raw,
      async (_, url) => {
        const store = await opened(url, "env");
        await assert.rejects(store.open(), isConfigError(/UTF-8/));
        await store.close();
      },
      "ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0",
    ),
  ));

test("the environment does not change a Postgres store", async () => {
  process.env.PGOPTIONS = "-c default_transaction_read_only=on";
  try {
    const store = await opened(await postgresUrl(), "env");
    assert.equal(kind(await store.create("runs/h", bytes("v"), undefined)), "created");
    await store.close();
  } finally {
    delete process.env.PGOPTIONS;
  }
});

test("a pooler that shares sessions is refused", async () => {
  const store = await opened(await postgresUrl("SUBSTANTIAL_PGBOUNCER_URL"), "env");
  await assert.rejects(store.open(), isConfigError(/PgBouncer in transaction mode/));
  await store.close();
});

test("Postgres checks its tables", () =>
  beside(async (raw) => {
    const role = `role_${token()}`;
    const login = new Password({ password: "secret", username: role });
    await raw.query(`CREATE ROLE ${role} LOGIN PASSWORD 'secret'`);
    try {
      await onFreshDatabase(raw, async (name, url) => {
        for (let i = 0; i < 2; i += 1) {
          const refused = await opened(url, login);
          await assert.rejects(refused.open(), isConfigError(/CREATE TABLE substantial\.objects/));
          await refused.close();
        }
        const both = [await opened(url, "env"), await opened(url, "env")];
        await Promise.all(both.map((store) => store.open()));
        await Promise.all(both.map((store) => store.close()));
        const admin = await connected(name);
        await admin.query(
          `GRANT USAGE ON SCHEMA substantial TO ${role};` +
            "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA substantial " +
            `TO ${role}`,
        );
        const granted = await opened(url, login);
        await granted.open();
        assert.equal(kind(await granted.create("runs/h", bytes("v"), undefined)), "created");
        await granted.delete("runs/h");
        await granted.close();
        await admin.query("UPDATE substantial.version SET version = 7");
        await admin.end();
        const newer = await opened(url, "env");
        await assert.rejects(newer.open(), isConfigError(/version 7.* version 1/));
        await newer.close();
      });
    } finally {
      await raw.query(`DROP ROLE ${role}`);
    }
  }));

test("SQLite checks its tables", () =>
  inTempDir(async (dir) => {
    const path = join(dir, "x.db");
    const refused = async (at: string, why: RegExp) => {
      const { store } = await sqliteStore(at);
      await assert.rejects(store.open(), isConfigError(why));
      await store.close();
    };
    const other = new sqlite.DatabaseSync(path);
    other.exec("CREATE TABLE version (v)");
    other.close();
    await refused(path, /other tables/);
    await rm(path);
    const { store, db } = await sqliteStore(path);
    await store.open();
    db().exec("UPDATE version SET version = 7");
    await store.close();
    await refused(path, /version 7.* version 1/);
    writeFileSync(join(dir, "text.db"), "not a database, ".repeat(100));
    await refused(join(dir, "text.db"), /is not a SQLite database/);
    await refused(join(dir, "missing", "x.db"), /cannot open/);
  }));

test("a SQLite path is a file name, whatever it looks like", () =>
  inTempDir(async (dir) => {
    const before = process.cwd();
    process.chdir(dir);
    try {
      const store = await opened("sqlite:file:x.db", undefined);
      await store.open();
      await store.close();
      assert.ok(readFileSync(join(dir, "file:x.db")).length > 0);
    } finally {
      process.chdir(before);
    }
  }));

test("Postgres opens at most its connections", () =>
  beside((raw) =>
    onFreshDatabase(raw, async (name, url) => {
      const store = await opened(url, "env");
      await store.open();
      const waits = Array.from({ length: 40 }, (_, i) => changedKeys(store, `due/${i}/`, 20));
      const each = (key: (i: number) => string) =>
        Promise.all(Array.from({ length: 40 }, (_, i) => store.create(key(i), bytes("v"), 1)));
      await each((i) => `runs/${i}`);
      // The clients alone: the server vacuums the database too.
      const count =
        "SELECT count(*)::integer FROM pg_stat_activity " +
        "WHERE datname = $1 AND backend_type = 'client backend'";
      assert.equal(await scalar(raw, count, name), 3);
      await each((i) => `due/${i}/x`);
      assert.deepEqual(
        await Promise.all(waits),
        Array.from({ length: 40 }, (_, i) => [`due/${i}/x`]),
      );
      await store.close();
    }),
  ));

eachPair("a write of another store wakes a listing", async (one, two) => {
  await one.open();
  await two.open();
  for (const [key, writer] of [
    ["due/x/a", two],
    ["due/x/b", one],
  ] as const) {
    const listing = changedKeys(one, "due/x/", 20);
    await pause(300);
    await writer.create(key, new Uint8Array(), undefined);
    assert.ok((await listing).includes(key));
  }
});

eachAdapter(
  "a waiting listing passes over a key elsewhere and wakes on a cas",
  async (store) => {
    const created = written(await store.create("runs/c", bytes("one"), undefined));
    const first = await store.list("runs/c", { maxKeys: 1, wait: { seconds: 0 } });
    let done = false;
    const wait = { seconds: 20, etag: first.etag as string };
    const held = store.list("runs/c", { maxKeys: 1, wait }).finally(() => {
      done = true;
    });
    await pause(300);
    await store.create("other/x", bytes("x"), undefined);
    await pause(300);
    assert.ok(!done, "a key under another prefix does not end the wait");
    written(await store.cas("runs/c", bytes("two"), created, undefined));
    const woken = await held;
    assert.deepEqual(woken.keys, ["runs/c"]);
    assert.notEqual(woken.etag, first.etag);
    const unchanged = { seconds: 1, etag: woken.etag as string };
    const again = performance.now();
    assert.deepEqual(await store.list("runs/c", { maxKeys: 1, wait: unchanged }), woken);
    assert.ok(performance.now() - again > 990, "held to the end of its wait");
  },
  SQL,
);

eachAdapter(
  "a wait for an end passes over the writes before it",
  async (store) => {
    const created = written(await store.create("runs/c", bytes("0"), undefined));
    // Its prefix alone: neither its end nor its write is that of `runs/c`.
    await store.create("runs/c2", bytes("0"), 1);
    const first = await store.list("runs/c", { maxKeys: 1, wait: { seconds: 0 } });
    const wait = { seconds: 20, etag: first.etag as string, ending: true };
    let done = false;
    const held = store.list("runs/c", { maxKeys: 1, wait }).finally(() => {
      done = true;
    });
    await pause(300);
    const next = written(await store.cas("runs/c", bytes("1"), created, undefined));
    await pause(500);
    assert.ok(!done, "a write without an expiry is no end");
    const over = await store.list("runs/c", { maxKeys: 1, wait: { ...wait, seconds: 1 } });
    assert.notEqual(over.etag, first.etag, "what changed is answered once the wait is over");
    await store.cas("runs/c", bytes("2"), next, 30);
    const ended = await held;
    assert.deepEqual(ended.keys, ["runs/c"]);
    assert.notEqual(ended.etag, over.etag);
    // Landed before the wait began, an end is answered at once; so is a removal.
    const began = performance.now();
    assert.equal((await store.list("runs/c", { maxKeys: 1, wait })).etag, ended.etag);
    await store.delete("runs/c");
    assert.deepEqual((await store.list("runs/c", { maxKeys: 1, wait })).keys, ["runs/c2"]);
    assert.ok(performance.now() - began < 19_000, "neither at its deadline");
  },
  SQL,
);

eachAdapter(
  "a wait given up, or whose store closes, ends at once",
  async (store) => {
    await store.open();
    const first = await store.list("q/", { maxKeys: 1, wait: { seconds: 0 } });
    const wait = { seconds: 20, etag: first.etag as string };
    const controller = new AbortController();
    const { signal } = controller;
    const given = store.list("q/", { maxKeys: 1, wait, signal });
    const held = store.list("q/", { maxKeys: 1, wait });
    const refused = (why: RegExp) => (e: unknown) =>
      e instanceof StoreFailure && why.test(e.message);
    await pause(300);
    controller.abort();
    await assert.rejects(given, refused(/abandoned/));
    await assert.rejects(store.list("q/", { maxKeys: 1, wait, signal }), refused(/abandoned/));
    const closed = assert.rejects(held, refused(/the store is closed/));
    await store.close();
    await closed;
    await assert.rejects(store.get("a"), refused(/the store is closed/));
    await assert.rejects(store.list("q/", { maxKeys: 1, wait }), refused(/the store is closed/));
  },
  SQL,
);

eachAdapter(
  "a client elsewhere reads a head at most three times, however many its commits",
  async (store) => {
    const steps = workflow("steps-waited", async (c: Context) => {
      for (let i = 0; i < 12; i += 1) await c.step(`s${i}`, () => i);
      return 12;
    });
    const client = new Recording(store);
    // Two handles, as two processes: the worker of one tells nothing to the waits of the other.
    const [sub, other] = [await createOn(store), await createOn(client)];
    const run = await sub.start(steps);
    const got = client.got.length;
    const result = other.run(steps, run.chain).result({ timeout: LONG });
    await pause(500);
    const worker = script(sub, [steps]);
    assert.equal(await result, 12);
    assert.ok(client.got.length - got <= 3, `${client.got.length - got} reads`);
    await worker.shutdown();
  },
  SQL,
);

test("a lost subscription wakes the listings", () =>
  withPostgres(async (store, raw, url) => {
    await store.open();
    const listing = changedKeys(store, "due/x/", 20);
    await pause(300);
    // A key of the namespace no one notifies, then the listening connection cut.
    const row = [namespaceOf(url), "due/x/a", "e", null, [Buffer.from("v")]];
    await scalar(raw, POSTGRES.create, ...row);
    const cut = await column(
      raw,
      "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = $1",
      `LISTEN ${channelOf(url)}`,
    );
    assert.deepEqual(cut, [true]);
    assert.deepEqual(await listing, ["due/x/a"]);
  }));

test("a refusal counts only before the first subscription", async () => {
  const answers = [undefined, new ConfigError("a standby"), undefined];
  let asked = 0;
  const retry = { ...STORE_RETRY, initial: milliseconds(1) };
  const subscription = new Subscription("c", retry, async (ready) => {
    asked += 1;
    const answer = answers.shift();
    if (answer !== undefined) throw answer;
    ready();
    if (answers.length === 0) await new Promise(() => {});
    throw new Transient("lost");
  });
  await subscription.watch("k");
  await eventually("subscribed again after a refusal", () => asked === 3);
  await subscription.watch("k");
  await subscription.close();
  await assert.rejects(subscription.watch("k"), /the store is closed/);

  const refused = new Subscription("c", retry, async () => {
    throw new ConfigError("a pooler");
  });
  for (let i = 0; i < 2; i += 1) {
    await assert.rejects(refused.watch("k"), isConfigError(/a pooler/));
  }
  await refused.close();

  let failed = false;
  const listen = async (ready: () => void): Promise<never> => {
    if (!failed) {
      failed = true;
      throw new ConfigError("no AOF");
    }
    ready();
    return new Promise(() => {});
  };
  const checkedAtOpen = new Subscription("c", retry, listen, true);
  await checkedAtOpen.watch("k");
  await checkedAtOpen.close();
});

test("a server that may lose a write is refused", async () => {
  const at = parsePostgresUrl(await postgresUrl());
  // The standby of `dev/compose.yaml`.
  const standby = (await postgresUrl()).replace(`:${at.port}/`, ":39602/");
  const copy = await opened(standby, "env");
  await assert.rejects(copy.open(), isConfigError(/is a standby: name its primary/));
  await copy.close();
  for (const [name, said, standbyIs, why] of [
    ["fsync", false, "sync", /fsync off/],
    ["synchronous", false, "sync", /names no synchronous standby/],
    ["synchronous", false, "none", undefined],
  ] as const) {
    const url = (await postgresUrl()).replace("standby=sync", `standby=${standbyIs}`);
    const pg = pgThrough(async ({ text }, send) => {
      const answer = await send();
      if (text === POSTGRES.session) answer.rows[0][name] = said;
      return answer;
    });
    const store = await postgresStore(url, { pg });
    if (why === undefined) await store.open();
    else await assert.rejects(store.open(), isConfigError(why));
    await store.close();
  }
});

test("each session waits for its commits, whatever the server's default", async () => {
  const sessions: Promise<unknown>[] = [];
  const pg = pgThrough((asked, send, client) => {
    if (asked.name === "create") {
      const setting = "SELECT current_setting('synchronous_commit')";
      return send().then(async (answer) => {
        sessions.push(scalar(client, setting));
        await sessions.at(-1);
        return answer;
      });
    }
    // The default a server, a database or a role may have.
    if (asked.text !== POSTGRES.session) return send();
    return client.query({ text: "SET synchronous_commit = off", name: "off" }).then(send);
  });
  const store = await postgresStore(await postgresUrl(), { pg });
  await store.create("runs/a", bytes("v"), undefined);
  assert.deepEqual(await Promise.all(sessions), ["on"]);
  await store.close();
});

test("a write acknowledged by no standby is ambiguous", async () => {
  const asked: (string | undefined)[] = [];
  let demoted = false;
  const pg = pgThrough(async ({ name }, send) => {
    asked.push(name);
    const answer = await send();
    if (name === "synchronous" && demoted) {
      demoted = false;
      answer.rows[0][0] = false;
    }
    return answer;
  });
  const store = await postgresStore(await postgresUrl(), { pg });
  await store.open();
  demoted = true;
  asked.length = 0;
  written(await store.create("runs/a", bytes("v"), undefined));
  const resolved = asked.filter((name) => !["notify", "sweep", undefined].includes(name));
  // The get that resolves it answers once the standby has a write sent after it.
  assert.deepEqual(resolved.slice(0, 5), ["create", "synchronous", "get", "fence", "synchronous"]);
  await store.close();
});

test("a standby met after open is retried", async () => {
  let failingOver = false;
  const pooled = new Set<pg.Client>();
  const module = pgThrough(async ({ name, text }, send, client) => {
    if (name !== undefined) pooled.add(client);
    const answer = await send();
    if (failingOver && text === POSTGRES.session) {
      failingOver = false;
      answer.rows[0].standby = true;
    }
    return answer;
  });
  const store = await postgresStore(await postgresUrl(), { pg: module });
  await store.open();
  await store.create("runs/h", bytes("v"), undefined);
  // What the create notifies, over.
  await pause(300);
  failingOver = true;
  for (const client of pooled) client.connection.stream.destroy();
  assert.deepEqual(await value(store, "runs/h"), bytes("v"));
  assert.ok(!failingOver, "a standby was met");
  await store.close();
});

test("a connection in doubt serves nothing more", async () => {
  const used = new Map<string, number[]>();
  let doubt = false;
  const pg = pgThrough(async ({ name = "" }, send, client) => {
    const { processID } = client as unknown as { processID: number };
    used.set(name, [...(used.get(name) ?? []), processID]);
    const answer = await send();
    if (name === "get" && doubt) {
      doubt = false;
      throw new Error("no answer");
    }
    return answer;
  });
  const store = await postgresStore(await postgresUrl(), { pg });
  await store.create("runs/h", bytes("v"), undefined);
  await store.get("runs/h");
  await store.get("runs/h");
  doubt = true;
  assert.deepEqual(await value(store, "runs/h"), bytes("v"));
  const [first, second, failed, again] = used.get("get") as number[];
  assert.ok(first === second && second === failed, "a connection is used again");
  assert.notEqual(again, failed);
  await store.close();
});

test("TLS checks the server's certificate and its name", () =>
  inTempDir(async (dir) => {
    const made = (host: string) => {
      const [key, cert] = [join(dir, `${host}.key`), join(dir, `${host}.pem`)];
      execFileSync(
        "openssl",
        [
          ...[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-days",
            "2",
            "-subj",
            `/CN=${host}`,
          ],
          ...["-addext", `subjectAltName=IP:${host}`, "-keyout", key, "-out", cert],
        ],
        { stdio: "ignore" },
      );
      return { key: readFileSync(key, "utf8"), cert: readFileSync(cert, "utf8") };
    };
    const [right, wrong] = [made("127.0.0.1"), made("127.0.0.2")];
    let presented = right;
    let encrypted = 0;
    const proxy = await proxied((client, server) => {
      // The request for TLS a client starts with, which the server accepts with an S.
      client.once("data", () => {
        client.write("S");
        const secure = new tls.TLSSocket(client, { isServer: true, ...presented });
        secure.on("error", () => client.destroy());
        secure.on("secure", () => {
          encrypted += 1;
        });
        secure.pipe(server).pipe(secure);
      });
    });
    const url = proxy.url.replace("tls=off", "tls=on");
    const trusted: string[] = [];
    const trusting = pgTrusting(trusted);
    const refused = async (why: RegExp) => {
      const store = await postgresStore(url, { retry: ONCE, pg: trusting });
      await assert.rejects(store.open(), (e) => e instanceof StoreFailure && why.test(e.message));
      await store.close();
    };
    try {
      await refused(/self-signed certificate/);
      trusted.push(right.cert, wrong.cert);
      presented = wrong;
      await refused(/IP: 127\.0\.0\.1 is not in the cert's list/);
      presented = right;
      const store = await postgresStore(url, { retry: ONCE, pg: trusting });
      await store.open();
      await store.close();
      assert.ok(encrypted >= 2, "its connections and the one that listens");
    } finally {
      proxy.close();
    }
    const plain = (await postgresUrl()).replace("tls=off", "tls=on");
    const store = await postgresStore(plain, { retry: ONCE });
    await assert.rejects(store.open(), /does not support SSL/, "never in the clear instead");
    await store.close();
  }));

const sockets = () => process.getActiveResourcesInfo().filter((r) => r === "TCPSocketWrap").length;

test("a Postgres store closed while its connections open leaves none open", async () => {
  const before = sockets();
  const store = await postgresStore(await postgresUrl());
  await store.open();
  const opened = sockets();
  const pending = ["a", "b", "c"].map((key) => store.get(key).catch(() => undefined));
  // Ticks only, no I/O: the connections have sockets, not connected.
  for (let ticks = 0; sockets() < opened + 2; ticks += 1) {
    assert.ok(ticks < 10_000, `${sockets() - opened} new sockets of 2`);
    await new Promise((resolve) => process.nextTick(resolve));
  }
  await store.close();
  await Promise.all(pending);
  const never = await postgresStore(await postgresUrl());
  const opening = assert.rejects(never.open(), /closed|terminated/);
  await pause(1);
  await never.close();
  await opening;
  await eventually("every socket closed", () => sockets() <= before);
});

test("SQLite waits for the lock of another process", () =>
  inTempDir(async (dir) => {
    const path = join(dir, "x.db");
    const { store } = await sqliteStore(path);
    await store.create("runs/a", bytes("v"), undefined);
    const other = new sqlite.DatabaseSync(path);
    other.exec("BEGIN IMMEDIATE");
    let done = false;
    // Counted, as the retries of a failure would pass a short wait too.
    const [writes, opens] = [new Sent(), new Sent()];
    const creating = measured(writes, () => store.create("runs/b", bytes("w"), undefined));
    creating.finally(() => {
      done = true;
    });
    // A store opened meanwhile waits too, for the lock its setup takes.
    const { store: late } = await sqliteStore(path);
    const opening = measured(opens, () => late.open());
    let turns = 0;
    for (const until = performance.now() + 300; performance.now() < until; turns += 1) {
      await pause(1);
    }
    assert.ok(turns > 5, "the event loop goes on");
    assert.deepEqual(await value(store, "runs/a"), bytes("v"), "a read goes on");
    assert.ok(!done);
    other.exec("ROLLBACK");
    other.close();
    written(await creating);
    await opening;
    assert.deepEqual([writes.n, opens.n], [1, 1], "each waited in its first attempt");
    assert.deepEqual(await value(late, "runs/b"), bytes("w"));
    await store.close();
    await late.close();
  }));

test("many commits at once leave turns to the event loop", () =>
  inTempDir(async (dir) => {
    const { store } = await sqliteStore(join(dir, "x.db"));
    await store.open();
    let left = 30;
    const creating = Array.from({ length: left }, (_, i) =>
      store.create(`runs/${i}`, bytes("v"), undefined).then(() => {
        left -= 1;
      }),
    );
    let turns = 0;
    for (; left > 0; turns += 1) await setImmediate();
    await Promise.all(creating);
    assert.ok(turns >= 30, `${turns} turns for 30 commits`);
    await store.close();
  }));

test("SQLite syncs each commit", () =>
  inTempDir(async (dir) => {
    const { store, db } = await sqliteStore(join(dir, "x.db"));
    await store.open();
    const asked = ["journal_mode", "synchronous", "fullfsync", "foreign_keys", "busy_timeout"].map(
      (name) => Object.values(db().prepare(`PRAGMA ${name}`).get() ?? {})[0],
    );
    assert.deepEqual(asked, ["wal", 2, 1, 1, 0]);
    await store.close();
  }));

const T0 = 1_795_000_000_000;

test("SQLite expires keys exactly and sweeps them", () =>
  inTempDir(async (dir) => {
    let now = T0;
    const path = join(dir, "x.db");
    const { store } = await sqliteStore(path, () => now);
    await store.create("runs/e", bytes("one"), 1);
    await store.create("runs/kept", bytes("kept"), 1);
    written(await store.cas("runs/kept", bytes("kept"), await etag(store, "runs/kept"), undefined));
    now = T0 + DAY_MS - 1;
    assert.deepEqual(await value(store, "runs/e"), bytes("one"), "kept for the whole day");
    const read = await etag(store, "runs/e");
    now = T0 + DAY_MS;
    assert.equal(await value(store, "runs/e"), undefined, "missing once its day passed");
    assert.equal(await store.cas("runs/e", bytes("two"), read, 1), "mismatch");
    assert.deepEqual((await store.list("runs/", { maxKeys: 10 })).keys, ["runs/kept"]);
    assert.equal(kind(await store.create("runs/e", bytes("new"), undefined)), "created");
    for (let i = 0; i < 3; i += 1) await store.create(`runs/${i}`, new Uint8Array(3000), 1);
    now += 2 * DAY_MS;
    await store.close();
    const { store: again } = await sqliteStore(path, () => now);
    await again.open();
    const beside = new sqlite.DatabaseSync(path);
    const keys = (table: string) =>
      beside
        .prepare(`SELECT DISTINCT key FROM ${table} ORDER BY key`)
        .all()
        .map(({ key }) => key);
    const swept = () => ["objects", "parts"].every((t) => keys(t).join() === "runs/e,runs/kept");
    await eventually("the expired keys swept", swept, 20_000);
    beside.close();
    await again.close();
  }));

test("a SQL store sweeps again a day later", (t) =>
  inTempDir(async (dir) => {
    let now = T0;
    const { store, db } = await sqliteStore(join(dir, "x.db"), () => now);
    await store.open();
    await store.create("runs/a", bytes("v"), 1);
    now += 2 * DAY_MS;
    const left = () => db().prepare("SELECT key FROM objects").all().length;
    await store.get("runs/b");
    await pause(50);
    assert.equal(left(), 1, "swept once today");
    const elapsed = performance.now.bind(performance);
    t.mock.method(performance, "now", () => elapsed() + DAY_MS);
    await store.get("runs/b");
    await eventually("the expired key swept", () => left() === 0, 20_000);
    t.mock.restoreAll();
    await store.close();
  }));

test("Postgres expires keys and sweeps them", () =>
  withPostgres(async (store, raw, url) => {
    const ns = namespaceOf(url);
    for (const key of ["runs/a", "runs/b", "runs/held"]) {
      await store.create(key, new Uint8Array(3000), 1);
    }
    await store.create("runs/kept", bytes("k"), undefined);
    const left = Number(
      await scalar(
        raw,
        "SELECT min(expires_at) - (extract(epoch FROM now()) * 1000)::bigint " +
          "FROM substantial.objects WHERE ns = $1",
        ns,
      ),
    );
    assert.ok(DAY_MS - 60_000 < left && left <= DAY_MS, String(left));
    const read = await etag(store, "runs/a");
    await raw.query(
      "UPDATE substantial.objects SET expires_at = 1 WHERE ns = $1 AND expires_at > 0",
      [ns],
    );
    assert.equal(await value(store, "runs/a"), undefined);
    assert.equal(await store.cas("runs/a", bytes("y"), read, undefined), "mismatch");
    assert.deepEqual((await store.list("runs/", { maxKeys: 10 })).keys, ["runs/kept"]);
    written(await store.create("runs/a", bytes("new"), undefined));
    assert.deepEqual(await value(store, "runs/a"), bytes("new"));
    const keys = () =>
      column(raw, "SELECT DISTINCT key FROM substantial.parts WHERE ns = $1 ORDER BY key", ns);
    const { sweep } = store as unknown as { sweep: () => Promise<void> };
    const other = await connected();
    await other.query("BEGIN");
    await other.query(
      "SELECT FROM substantial.objects WHERE ns = $1 AND key = 'runs/held' FOR UPDATE",
      [ns],
    );
    await sweep.call(store);
    assert.deepEqual(await keys(), ["runs/a", "runs/held", "runs/kept"], "one held is left");
    await other.query("COMMIT");
    await other.end();
    await sweep.call(store);
    assert.deepEqual(await keys(), ["runs/a", "runs/kept"]);
  }));

test("a notification holds as many keys as Postgres takes", () => {
  const keys = Array.from({ length: 500 }, (_, i) => `runs/${String(i).padStart(100, "0")}`);
  const payloads = payloadsOf(keys);
  assert.deepEqual(
    payloads.flatMap((p) => p.split("\n")),
    keys,
  );
  assert.ok(Math.max(...payloads.map((p) => p.length)) <= PAYLOAD_BYTES);
  assert.equal(payloads.length, 7);
  // Bytes, not characters.
  const wide = payloadsOf(Array.from({ length: 5000 }, () => "é"));
  assert.ok(wide.every((p) => Buffer.byteLength(p) <= PAYLOAD_BYTES));
});

test("a listing abandoned while its last page is read is refused", async () => {
  const abandoned = new AbortController();
  // The page takes longer than the wait, and the listing is abandoned meanwhile.
  const page = async () => {
    await new Promise((resolve) => setTimeout(resolve, 30));
    abandoned.abort();
    return { keys: [], etags: [], live: false, more: false };
  };
  const wait = { seconds: 0.01, etag: pageEtag([], [], false) };
  await assert.rejects(
    listWaiting(new Waiters(), "q/", wait, abandoned.signal, page),
    /list q\/: abandoned/,
  );
});
