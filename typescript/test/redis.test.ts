// What the Redis adapter does beyond the shared contract; all but URL parsing and credentials on
// the standalone server `SUBSTANTIAL_REDIS_URL` names, the last one on the Sentinel of
// `SUBSTANTIAL_REDIS_SENTINEL_URL` (see `dev/compose.yaml`). The checks at open, which change the
// server's configuration, are in `serial/redis_checks.test.ts`.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import * as redis from "@redis/client";
import { createClient } from "@redis/client";
import { createOn } from "../src/client.ts";
import {
  ConfigError,
  type Context,
  milliseconds,
  minutes,
  Password,
  StoreError,
  Substantial,
  workflow,
} from "../src/mod.ts";
import { openStore } from "../src/stores/open.ts";
import { parseRedisUrl, type RedisLocation, WAITAOF_MS } from "../src/stores/redis.ts";
import { checkServer, RedisStore } from "../src/stores/redis_store.ts";
import { Transient } from "../src/stores/retry.ts";
import { StoreFailure } from "../src/stores/store.ts";
import {
  eachAdapter,
  eventually,
  kind,
  LONG,
  Recording,
  redisUrl,
  script,
  token,
  value,
} from "./helpers.ts";

const bytes = (text: string) => new TextEncoder().encode(text);

test("urls need every part", () => {
  const ok = parseRedisUrl("redis://h:6379/ns/sub?db=2&replicas=1");
  assert.deepEqual(ok, {
    topology: "standalone",
    tls: false,
    nodes: [["h", 6379]],
    namespace: "ns/sub",
    db: 2,
    replicas: 1,
    master: undefined,
  } satisfies RedisLocation);
  const sentinel = parseRedisUrl("rediss+sentinel://a:1,[::1]:2/ns?master=m&db=0&replicas=all");
  assert.deepEqual(sentinel, {
    topology: "sentinel",
    tls: true,
    nodes: [
      ["a", 1],
      ["::1", 2],
    ],
    namespace: "ns",
    db: 0,
    replicas: "all",
    master: "m",
  } satisfies RedisLocation);
  const cluster = parseRedisUrl("redis+cluster://a:1,b:2/ns?replicas=all");
  assert.deepEqual(
    [cluster.topology, cluster.nodes, cluster.replicas],
    [
      "cluster",
      [
        ["a", 1],
        ["b", 2],
      ],
      "all",
    ],
  );
  assert.equal(parseRedisUrl("redis://h:1/ns?db=0&replicas=all").replicas, "all");
  const widest = parseRedisUrl("redis://h:1/ns?db=4294967295&replicas=4294967295");
  assert.deepEqual([widest.db, widest.replicas], [4294967295, 4294967295]);
  for (const url of [
    "redis://h:1/ns?db=0",
    "redis://h:1/ns?replicas=0",
    "redis://h/ns?db=0&replicas=0",
    "redis://h:1,g:2/ns?db=0&replicas=0",
    "redis://h:1/?db=0&replicas=0",
    "redis://h:1/a{b}?db=0&replicas=0",
    "redis://h:1/a//b?db=0&replicas=0",
    "redis://h:1/ns?db=x&replicas=0",
    "redis://h:1/ns?db=\u0661&replicas=0",
    "redis://h:1/ns?db=0&replicas=\u0661",
    "redis://h:\u0661/ns?db=0&replicas=0",
    "redis://h:1/ns?db=0&replicas=-1",
    "redis://h:1/ns?db=4294967296&replicas=0",
    "redis://h:1/ns?db=0&replicas=99999999999999999999",
    "redis://h:1/ns?db=0&db=1&replicas=0",
    "redis://h:1/ns?db=0&replicas=0&timeout=1",
    "redis://u:p@h:1/ns?db=0&replicas=0",
    "redis://h:1/ns?db=0&replicas=0#x",
    "redis+sentinel://a:1/ns?db=0&replicas=all",
    "redis+sentinel://a:1/ns?master=&db=0&replicas=all",
    "redis+sentinel://a:1/ns?master=m&db=0&replicas=1",
    "redis+cluster://a:1/ns?replicas=0",
    "redis+cluster://a:1/ns?db=0&replicas=all",
    "valkey://h:1/ns?db=0&replicas=0",
  ]) {
    assert.throws(() => parseRedisUrl(url), ConfigError, url);
  }
});

test("credentials are a password", async () => {
  const url = "redis://127.0.0.1:1/ns?db=0&replicas=0";
  const password = new Password({ password: "hunter2", username: "app" });
  assert.ok(!JSON.stringify(password).includes("hunter2"));
  for (const wrong of ["", undefined]) {
    assert.throws(() => new Password({ password: wrong as string }), ConfigError);
  }
  const later = new Date(Date.now() + 3_600_000);
  assert.throws(
    () => new Password({ password: "p", expiresAt: later } as { password: string }),
    (e) => e instanceof ConfigError && /a provider returns/.test(e.message),
  );
  await assert.rejects(
    openStore(url, "environment" as "env"),
    (e) => e instanceof ConfigError && /a Redis store takes/.test(e.message),
  );
  const saved = process.env.REDIS_PASSWORD;
  try {
    delete process.env.REDIS_PASSWORD;
    await assert.rejects(openStore(url, "env"), /REDIS_PASSWORD/);
    process.env.REDIS_PASSWORD = "p";
    await (await openStore(url, "env")).close();
  } finally {
    if (saved === undefined) delete process.env.REDIS_PASSWORD;
    else process.env.REDIS_PASSWORD = saved;
  }
  await (await openStore(url, undefined)).close();
  await assert.rejects(
    openStore("s3+http://127.0.0.1:1/b/ns?region=r", new Password({ password: "p" })),
    ConfigError,
  );
});

/** A client of the standalone server, for what the tests check or change on it. */
async function admin(): Promise<ReturnType<typeof createClient>> {
  const [[host, port]] = parseRedisUrl(await redisUrl("redis")).nodes as [[string, number]];
  const client = createClient({ socket: { host, port } });
  await client.connect();
  return client as ReturnType<typeof createClient>;
}

test("a password reaches the server", async () => {
  const server = await admin();
  const user = `substantial-test-${token(4)}`;
  await server.sendCommand(["ACL", "SETUSER", user, "on", ">right", "~*", "&*", "+@all"]);
  const url = await redisUrl("redis");
  let calls = 0;
  const provider = () => {
    calls += 1;
    return { password: calls === 1 ? "wrong" : "right", username: user };
  };
  try {
    await assert.rejects(
      Substantial.create(url, { credentials: provider }),
      (e) => e instanceof StoreError && /WRONGPASS|invalid username-password/.test(e.message),
    );
    const sub = await Substantial.create(url, { credentials: provider });
    await sub.close();
    assert.equal(calls, 2, "asked again after a failed connection, then once");
    const right = new Password({ password: "right", username: user });
    const explicit = await Substantial.open(url, { credentials: right });
    await explicit.close();
  } finally {
    await server.sendCommand(["ACL", "DELUSER", user]);
    server.destroy();
  }
});

test("a waiting listing returns as a key lands without polling", async () => {
  const url = await redisUrl("redis");
  const index = `{${parseRedisUrl(url).namespace}}:i`;
  // MONITOR, not the server's command counts: other tests list on the same server meanwhile.
  const server = await admin();
  const monitor = server.duplicate();
  await monitor.connect();
  let listed = 0;
  await monitor.monitor((line: string) => {
    if (/"ZRANGE"/i.test(line) && line.includes(`"${index}"`)) listed += 1;
  });
  const store = await openStore(url, undefined);
  try {
    await store.create("q/a", bytes("a"), undefined);
    const first = await store.list("q/", { maxKeys: 10, wait: { seconds: 0 } });
    assert.deepEqual(first.keys, ["q/a"]);
    assert.ok(first.etag);
    const before = listed;
    const began = performance.now();
    const unchanged = await store.list("q/", {
      maxKeys: 10,
      wait: { seconds: 2, etag: first.etag },
    });
    assert.deepEqual(unchanged, first);
    assert.ok(performance.now() - began >= 2000);
    assert.equal(listed - before, 1, "listed once, then waited");
    let done = false;
    const held = store
      .list("q/", { maxKeys: 10, wait: { seconds: 20, etag: first.etag } })
      .finally(() => {
        done = true;
      });
    await new Promise((resolve) => setTimeout(resolve, 500));
    await store.create("other/x", bytes("x"), undefined);
    await new Promise((resolve) => setTimeout(resolve, 200));
    assert.ok(!done, "a key under another prefix does not end the wait");
    await store.create("q/b", bytes("b"), undefined);
    // At its deadline the wait answers the page it listed before `q/b` landed: `q/b` in the
    // answer is the key's notification waking it, however long the machine takes to get there.
    const woken = await held;
    assert.deepEqual(woken.keys, ["q/a", "q/b"]);
    assert.notEqual(woken.etag, first.etag);
  } finally {
    await store.close();
    monitor.destroy();
    server.destroy();
  }
});

eachAdapter(
  "a waiting listing wakes on a cas of its key",
  async (store) => {
    const created = await store.create("runs/c", bytes("one"), undefined);
    assert.notEqual(created, "exists");
    const first = await store.list("runs/c", { maxKeys: 1, wait: { seconds: 0 } });
    const began = performance.now();
    const held = store.list("runs/c", { maxKeys: 1, wait: { seconds: 20, etag: first.etag } });
    await new Promise((resolve) => setTimeout(resolve, 300));
    const etag = (created as { etag: string }).etag;
    assert.notEqual(await store.cas("runs/c", bytes("two"), etag, undefined), "mismatch");
    const woken = await held;
    assert.ok(performance.now() - began < 10_000, "woken by the cas, not at the deadline");
    assert.deepEqual(woken.keys, ["runs/c"]);
    assert.notEqual(woken.etag, first.etag);
  },
  ["redis", "redis-sentinel", "redis-cluster"],
);

eachAdapter(
  "a wait for an end passes over the writes before it",
  async (store) => {
    const created = await store.create("runs/c", bytes("0"), undefined);
    // Its prefix alone: neither its end nor its write is that of `runs/c`.
    await store.create("runs/c2", bytes("0"), 1);
    const first = await store.list("runs/c", { maxKeys: 1, wait: { seconds: 0 } });
    const wait = { seconds: 20, etag: first.etag, ending: true };
    let done = false;
    const held = store.list("runs/c", { maxKeys: 1, wait }).finally(() => {
      done = true;
    });
    await new Promise((resolve) => setTimeout(resolve, 300));
    const etag = (created as { etag: string }).etag;
    const written = await store.cas("runs/c", bytes("1"), etag, undefined);
    assert.notEqual(written, "mismatch");
    await new Promise((resolve) => setTimeout(resolve, 500));
    assert.ok(!done, "a write without an expiry is no end");
    const began = performance.now();
    await store.cas("runs/c", bytes("2"), (written as { etag: string }).etag, 30);
    const ended = await held;
    assert.deepEqual(ended.keys, ["runs/c"]);
    assert.notEqual(ended.etag, first.etag);
    // Landed before the wait began, an end is answered at once; so is a removal.
    assert.equal((await store.list("runs/c", { maxKeys: 1, wait })).etag, ended.etag);
    await store.delete("runs/c");
    assert.deepEqual((await store.list("runs/c", { maxKeys: 1, wait })).keys, ["runs/c2"]);
    assert.ok(performance.now() - began < 10_000, "none at its deadline");
  },
  ["redis", "redis-sentinel", "redis-cluster"],
);

test("a client elsewhere reads a head at most three times, however many its commits", async () => {
  const steps = workflow("steps-waited", async (c: Context) => {
    for (let i = 0; i < 12; i++) await c.step(`s${i}`, () => i);
    return 12;
  });
  const store = await openStore(await redisUrl("redis"), undefined);
  const client = new Recording(store);
  // Two handles, as two processes: the worker of one tells nothing to the waits of the other.
  const [sub, other] = [await createOn(store), await createOn(client)];
  const run = await sub.start(steps);
  const got = client.got.length;
  const result = other.run(steps, run.chain).result({ timeout: LONG });
  await new Promise((resolve) => setTimeout(resolve, 500));
  const worker = script(sub, [steps]);
  assert.equal(await result, 12);
  assert.ok(client.got.length - got <= 3, `${client.got.length - got} reads`);
  await worker.shutdown();
  await store.close();
});

/** Bytes changed behind the store's back tell which part of a value a cas wrote. */
test("a cas over its own write sends what differs", async () => {
  const url = await redisUrl("redis");
  const { nodes, namespace } = parseRedisUrl(url);
  const [host, port] = nodes[0] as [string, number];
  const admin = createClient({ socket: { host, port } });
  await admin.connect();
  const [one, two] = [await openStore(url, undefined), await openStore(url, undefined)];
  const at = `{${namespace}}:o:k`;
  const held = async () => {
    const found = await value(two, "k");
    return found && Buffer.from(found).toString();
  };
  const set = (text: string) => admin.set(at, text);
  const write = async (on: typeof one, text: string, named: string, expiry?: number) => {
    const done = await on.cas("k", bytes(text), named, expiry);
    assert.notEqual(done, "mismatch");
    return (done as { etag: string }).etag;
  };
  try {
    const first = "0".repeat(5000);
    const created = await one.create("k", bytes(first), undefined);
    assert.notEqual(created, "exists");
    const grown = `1${first.slice(1)}tail`;
    await set("x".repeat(5000));
    let named = await write(one, grown, (created as { etag: string }).etag);
    const parts = `${grown.slice(0, 1024)}${"x".repeat(3072)}${grown.slice(4096)}`;
    assert.equal(await held(), parts, "the first part and the last alone");

    await set(grown.slice(0, 4000));
    named = await write(one, `${grown}!`, named);
    assert.equal(await held(), `${grown}!`, "onto a value of another length");
    named = await write(one, grown.slice(0, 3000), named);
    assert.equal(await held(), grown.slice(0, 3000), "a value that shrinks");
    named = await write(two, first, named);
    await set("x".repeat(5000));
    named = await write(one, grown, named);
    assert.equal(await held(), grown, "over the write of another store");
    await set("x".repeat(5004));
    named = await write(one, grown, named, 1);
    assert.equal(await held(), grown, "a value given an expiry");

    // A key gone while its ETag is still kept: written by ranges, it would come back full of zeros.
    named = await write(one, first, named);
    await admin.del(at);
    assert.equal(await one.cas("k", bytes(grown), named, undefined), "mismatch");
    assert.equal(await held(), undefined);
  } finally {
    await Promise.all([one.close(), two.close(), admin.close()]);
  }
});

test("more than 100 waiting listings leave the store answering", async () => {
  const store = await openStore(await redisUrl("redis"), undefined);
  try {
    const prefixes = Array.from({ length: 110 }, (_, i) => `w${i}/`);
    const listed = await Promise.all(
      prefixes.map((prefix) => store.list(prefix, { maxKeys: 1, wait: { seconds: 0 } })),
    );
    let returned = 0;
    const held = prefixes.map((prefix, i) =>
      store
        .list(prefix, { maxKeys: 1, wait: { seconds: 5, etag: listed[i]?.etag } })
        .finally(() => {
          returned += 1;
        }),
    );
    await new Promise((resolve) => setTimeout(resolve, 500));
    const began = performance.now();
    // § x2qrbh9jk.c@yaydb
    assert.equal(await value(store, "other/a"), undefined);
    assert.equal(kind(await store.create("other/a", bytes("a"), undefined)), "created");
    assert.ok(performance.now() - began < 1000, `${performance.now() - began} ms`);
    // § end x2qrbh9jk.c
    assert.equal(returned, 0, "the listings were held meanwhile");
    await Promise.all(held);
  } finally {
    await store.close();
  }
});

test("a waiting listing on a closed store fails at once", async () => {
  const store = await openStore(await redisUrl("redis"), undefined);
  const { etag } = await store.list("q/", { maxKeys: 10, wait: { seconds: 1 } });
  const closed = (e: unknown) => e instanceof StoreFailure && /closed/.test(e.message);
  const held = assert.rejects(
    store.list("q/", { maxKeys: 10, wait: { seconds: 20, etag: etag as string } }),
    closed,
  );
  await new Promise((resolve) => setTimeout(resolve, 300));
  const began = performance.now();
  await store.close();
  await held;
  await assert.rejects(store.list("q/", { maxKeys: 10, wait: { seconds: 1 } }), closed);
  assert.ok(performance.now() - began < 1000);
});

const sockets = () => process.getActiveResourcesInfo().filter((r) => r === "TCPSocketWrap").length;

test("a store closed while its connections open leaves none open", async () => {
  const before = sockets();
  const store = await openStore(await redisUrl("redis"), undefined);
  let pending: Promise<unknown>[] = [];
  try {
    await store.open();
    const opened = sockets();
    pending = [
      store.list("q/", { maxKeys: 10, wait: { seconds: 1, etag: "none" } }),
      store.get("a"),
      store.get("b"),
    ].map((p) => p.catch(() => undefined));
    // Ticks only, no I/O: the subscription and a second connection have sockets, not connected.
    for (let ticks = 0; sockets() < opened + 2; ticks++) {
      assert.ok(ticks < 10_000, `${sockets() - opened} new sockets of 2`);
      await new Promise((resolve) => process.nextTick(resolve));
    }
  } finally {
    await store.close();
  }
  await Promise.all(pending);
  await eventually("every socket closed", () => sockets() <= before);
});

/** An ACL user of password `right` allowed `commands`, deleted by `drop`. */
async function user(
  server: ReturnType<typeof createClient>,
  ...commands: string[]
): Promise<{ name: string; drop: () => Promise<void> }> {
  const name = `substantial-test-${token(4)}`;
  await server.sendCommand(["ACL", "SETUSER", name, "on", ">right", "~*", "&*", ...commands]);
  return { name, drop: async () => void (await server.sendCommand(["ACL", "DELUSER", name])) };
}

test("a replica that loads is asked for again, not refused", () => {
  // A former primary back as a replica, as its primary's data loads: its AOF is off until then.
  const info = (role: string, aof: string, cluster: string) =>
    new Map([
      ["role", role],
      ["aof_enabled", aof],
      ["maxmemory_policy", "noeviction"],
      ["cluster_enabled", cluster],
    ]);
  for (const [topology, cluster] of [
    ["sentinel", "0"],
    ["cluster", "1"],
  ] as const) {
    assert.throws(() => checkServer(topology, "h:1", info("slave", "0", cluster)), Transient);
    assert.throws(() => checkServer(topology, "h:1", info("master", "0", cluster)), ConfigError);
  }
  assert.throws(() => checkServer("standalone", "h:1", info("slave", "1", "0")), ConfigError);
});

test("a server that loads its data is asked again, not refused", () => {
  // What Valkey 9.2 answers while it reads its AOF at start.
  for (const topology of ["standalone", "sentinel", "cluster"] as const) {
    const info = new Map([
      ["role", "master"],
      ["loading", "1"],
      ["aof_enabled", "0"],
      ["maxmemory_policy", "noeviction"],
      ["cluster_enabled", topology === "cluster" ? "1" : "0"],
    ]);
    assert.throws(() => checkServer(topology, "h:1", info), Transient);
  }
});

test("a user denied waitaof is refused as such", async () => {
  const server = await admin();
  const { name, drop } = await user(server, "+@all", "-waitaof");
  try {
    await assert.rejects(
      Substantial.create(await redisUrl("redis"), {
        credentials: new Password({ password: "right", username: name }),
      }),
      (e) => e instanceof StoreError && /no permissions/.test(e.message),
    );
  } finally {
    await drop();
    server.destroy();
  }
});

/** The ids of the subscribed connections of `user`. */
async function subscribers(server: ReturnType<typeof createClient>, user: string) {
  const clients = String(await server.sendCommand(["CLIENT", "LIST", "TYPE", "pubsub"]));
  return clients
    .split("\n")
    .filter((line) => line.includes(` user=${user} `))
    .map((line) => Number(/^id=([0-9]+)/.exec(line)?.[1]));
}

test("a subscription lost again resubscribes at once", async () => {
  const server = await admin();
  const { name, drop } = await user(server, "+@all");
  // Not reset by a subscription, a backoff doubling from 100 ms would pause 51 s before the
  // tenth: far beyond a reconnection, seconds at most on a loaded machine.
  const retry = { attempts: 5, initial: milliseconds(100), max: minutes(60) };
  const password = new Password({ password: "right", username: name });
  const location = parseRedisUrl(await redisUrl("redis"));
  const store = new RedisStore(location, password, retry, redis, WAITAOF_MS);
  try {
    await store.list("q/", { maxKeys: 10, wait: { seconds: 1 } });
    let [subscribed] = await subscribers(server, name);
    for (let i = 0; i < 10; i++) {
      assert.ok(Number(await server.sendCommand(["CLIENT", "KILL", "USER", name])) >= 1);
      const began = performance.now();
      for (;;) {
        const again = (await subscribers(server, name)).find((id) => id > (subscribed as number));
        if (again !== undefined) {
          subscribed = again;
          break;
        }
        assert.ok(performance.now() - began < 20_000, `subscribed again after loss ${i + 1}`);
        await new Promise((resolve) => setTimeout(resolve, 10));
      }
    }
  } finally {
    await store.close();
    await drop();
    server.destroy();
  }
});

test("a start from another client comes through the wait", async () => {
  const answer = workflow("answer", async (_c: Context) => 42);
  const url = await redisUrl("redis");
  const sub = await Substantial.create(url);
  try {
    await using _ = script(sub, [answer], { maxIdle: minutes(5) });
    await new Promise((resolve) => setTimeout(resolve, 500));
    const other = await Substantial.open(url);
    try {
      const began = performance.now();
      const run = await other.start(answer);
      assert.equal(await run.result({ timeout: LONG }), 42);
      assert.ok(performance.now() - began < 2000);
    } finally {
      await other.close();
    }
  } finally {
    await sub.close();
  }
});

test("a run ends on redis through a script worker", async () => {
  const double = workflow("double", async (_c: Context, input: { n: number }) => input.n * 2);
  const sub = await Substantial.create(await redisUrl("redis"));
  try {
    await using _ = script(sub, [double]);
    assert.equal(await (await sub.start(double, { n: 21 })).result({ timeout: LONG }), 42);
  } finally {
    await sub.close();
  }
});

test("a primary without a replica online answers nothing and is asked for again", async () => {
  const url = await redisUrl("redis-sentinel");
  const store = (await openStore(url, undefined)) as RedisStore;
  const onPromoted = async <T>(answer: () => Promise<T>): Promise<T> => {
    await store.open();
    const promoted = store.current;
    assert.ok(promoted);
    // As just promoted, its replicas still syncing.
    promoted.replicas = 0;
    const answered = await answer();
    assert.notEqual(store.current, promoted, "the primary is asked for again");
    return answered;
  };
  try {
    // The attempt on it wrote nothing: the next one created the key.
    assert.equal(kind(await onPromoted(() => store.create("k", bytes("v"), undefined))), "created");
    assert.deepEqual(await onPromoted(async () => (await store.get("k"))?.data), bytes("v"));
    await onPromoted(() => store.delete("k"));
    assert.equal(await value(store, "k"), undefined);
  } finally {
    await store.close();
  }
});

test("an expiry is the server's own", async () => {
  const url = await redisUrl("redis");
  const ns = parseRedisUrl(url).namespace;
  const store = await openStore(url, undefined);
  const server = await admin();
  const [object, expiries] = [`{${ns}}:o:runs/e`, `{${ns}}:e`];
  try {
    // § hxvcx7f2a@rj8te
    await store.create("runs/e", new TextEncoder().encode("one"), 1);
    const day = 86_400_000;
    const left = await server.pTTL(object);
    assert.ok(left > day - 60_000 && left <= day, String(left));
    assert.notEqual(await server.zScore(expiries, "runs/e"), null);
    const read = await store.get("runs/e");
    assert.ok(read !== undefined);
    assert.equal(read.etag, createHash("sha1").update("one").digest("hex"));
    const written = await store.cas(
      "runs/e",
      new TextEncoder().encode("two"),
      read.etag,
      undefined,
    );
    assert.notEqual(written, "mismatch");
    assert.equal(await server.pTTL(object), -1, "a write without an expiry clears it");
    assert.equal(await server.zScore(expiries, "runs/e"), null);
    // A key the server expired leaves the index at the next write of an expiry.
    await server.pExpire(object, 1);
    await server.zAdd(expiries, { score: 0, value: "runs/e" });
    await new Promise((resolve) => setTimeout(resolve, 10));
    assert.deepEqual((await store.list("runs/", { maxKeys: 10 })).keys, ["runs/e"]);
    await store.create("runs/f", new TextEncoder().encode("f"), 1);
    assert.deepEqual((await store.list("runs/", { maxKeys: 10 })).keys, ["runs/f"]);
    assert.equal(await store.get("runs/e"), undefined);
  } finally {
    await store.close();
    server.destroy();
  }
});
