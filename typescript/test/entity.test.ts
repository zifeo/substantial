import assert from "node:assert/strict";
import { test } from "node:test";
import { createOn } from "../src/client.ts";
import {
  ConfigError,
  days,
  EntityClosed,
  entity,
  entityRequestId,
  InvalidArgument,
  LayoutError,
  Lifetime,
  RequestExpired,
  RevisionConflict,
  StoreError,
  Substantial,
  testing,
} from "../src/mod.ts";
import { MemoryStore } from "../src/stores/memory.ts";
import { StoreFailure } from "../src/stores/store.ts";
import { Recording, token } from "./helpers.ts";

test("an extra argument cannot silently disappear from a request", async () => {
  const def = entity("args", {
    lifetime: Lifetime.forever,
    initial: () => ({ n: 0 }),
    commands: {
      add(state, n: number, extra = 0) {
        state.n += n + extra;
        return state.n;
      },
    },
    queries: { value: (state) => state.n },
  });
  await using sub = await Substantial.create(`memory://args-${token()}`);
  const ref = sub.entity(def, "key").withId("first");
  // @ts-expect-error Commands accept at most one JSON input, even with default parameters.
  await assert.rejects(ref.add(1, 4), InvalidArgument);
  assert.equal(await ref.value(), 0);
  assert.equal(await ref.add(1), 1);
  // @ts-expect-error A retry must not discard part of its input either.
  await assert.rejects(ref.add(1, 8), InvalidArgument);
});

test("a command commits the exact state that passed validation", async () => {
  let reads = 0;
  const def = entity("snapshot", {
    lifetime: Lifetime.forever,
    initial: () => ({ n: 0 }),
    commands: {
      change(state) {
        Object.defineProperty(state, "n", { enumerable: true, get: () => ++reads });
      },
    },
    queries: { value: (state) => state.n },
  });
  await using sub = await Substantial.create(`memory://snapshot-${token()}`);
  const ref = sub.entity(def, "key");
  await ref.change();
  assert.equal(await ref.value(), 1);
  assert.equal(reads, 1);
});

test("a nested reply must still fit in a cross-language head", async () => {
  const def = entity("nested", {
    lifetime: Lifetime.forever,
    initial: () => ({ n: 0 }),
    commands: {
      echo(state, value: unknown) {
        state.n++;
        return value;
      },
    },
    queries: { count: (s) => s.n },
  });
  await using sub = await Substantial.create(`memory://nested-${token()}`);
  const c = sub.entity(def, "a");
  let value: unknown = null;
  for (let i = 0; i < 124; i++) value = [value];
  await c.echo(value);
  await assert.rejects(c.echo([value]), InvalidArgument);
  assert.equal(await c.count(), 1);
});

const counter = entity("counter", {
  lifetime: Lifetime.forever,
  initial: () => ({ total: 0 }),
  commands: {
    add(state, n: number) {
      state.total += n;
      return state.total;
    },
    reset(state) {
      state.total = 0;
    },
    bad(state) {
      state.total = 99;
      return Number.NaN;
    },
  },
  queries: { total: (state) => state.total },
});

test("binding a plain definition validates and snapshots the method table", async () => {
  await using sub = await Substantial.create(`memory://plain-${token()}`);
  const commands = { add: counter.commands.add };
  const definition = { ...counter, commands };
  for (const name of ["withId", "then", "total"]) {
    assert.throws(
      () => sub.entity({ ...definition, commands: { [name]: commands.add } }, "repo"),
      InvalidArgument,
    );
  }
  const c = sub.entity(definition, "repo");
  let reads = 0;
  const snapshot = entity("changing", {
    ...counter,
    get commands() {
      return ++reads === 1 ? commands : { ...commands, withId: commands.add };
    },
  });
  assert.equal(reads, 1);
  assert.equal(await sub.entity(snapshot, "repo").withId("test").add(1), 1);
  commands.add = () => 99;
  assert.equal(await c.withId("first").add(2), 2);
  assert.equal(await c.withId("first").add(2), 2);
  assert.equal(await c.total(), 2);
});

test("a response lost after the write survives retry, later changes and archival", async () => {
  class Lost extends Recording {
    lose = true;
    override async create(key: string, data: Uint8Array, expiry: number | undefined) {
      const result = await super.create(key, data, expiry);
      if (key.startsWith("entities/") && this.lose) {
        this.lose = false;
        throw new StoreFailure("reply lost");
      }
      return result;
    }
  }
  const store = new Lost(new MemoryStore(`entity-${token()}`));
  const sub = await createOn(store);
  const c = sub.entity(counter, "repo");
  const before = store.writes.length;
  const answer: number = await c.total();
  assert.equal(answer, 0);
  assert.equal(store.writes.length, before);
  const first = c.withId("first");
  await assert.rejects(first.add(2), StoreError);
  assert.equal(await first.add(2), 2);
  for (let i = 0; i < 34; i++) await c.add(1);
  const count = store.writes.length;
  assert.equal(await first.add(2), 2);
  await assert.rejects(first.add(3), InvalidArgument);
  await assert.rejects(first.reset(), InvalidArgument);
  await assert.rejects(c.bad(), InvalidArgument);
  assert.equal(store.writes.length, count);
  assert.equal(await c.total(), 36);
  assert.equal(await c.reset(), null);
  assert.throws(() => c.withId(""), InvalidArgument);
  assert.equal(await c.withId("order/Apply/0").add(1), 1);
  assert.equal(await c.withId("order/Apply/0").add(1), 1);
  assert.throws(() => sub.entity(counter, "../b"), InvalidArgument);
});

test("independent clients serialize per key, including duplicate commands", async () => {
  const url = `memory://entity-${token()}`;
  await using a = await Substantial.create(url);
  await using b = await Substantial.open(url);
  const x = a.entity(counter, "a"),
    y = b.entity(counter, "a");
  assert.deepEqual(await Promise.all([x.withId("one").add(1), y.withId("one").add(1)]), [1, 1]);
  const replies = await Promise.all(Array.from({ length: 12 }, (_, i) => (i % 2 ? x : y).add(1)));
  assert.deepEqual(
    replies.sort((a, b) => a - b),
    Array.from({ length: 12 }, (_, i) => i + 2),
  );
  assert.equal(await y.total(), 13);
  assert.equal(await a.entity(counter, "b").total(), 0);
});

test("an invalid head is never treated as an absent entity", async () => {
  const store = new MemoryStore(`entity-${token()}`);
  const sub = await createOn(store);
  await store.create("entities/v1/n-counter/k-bad/head", new TextEncoder().encode("{}"), undefined);
  await assert.rejects(sub.entity(counter, "bad").add(1), LayoutError);
});

test("a guarded update uses its snapshot, recovers a lost response, and respects closure", async () => {
  const st = new Recording(new MemoryStore(`revision-${token()}`));
  const sub = await createOn(st);
  const a = sub.entity(counter, "repo"),
    b = sub.entity(counter, "repo");
  assert.deepEqual(await a.snapshot(), { revision: 0, value: { total: 0 }, closed: false });
  await a.add(1);
  const snap = await a.snapshot();
  snap.value.total = 200;
  const reads = st.got.length;
  const first = a.withId("first").ifRevision(1);
  assert.equal(await first.add(2), 3);
  assert.equal(st.got.length, reads);
  await b.add(1);
  assert.equal(await first.add(2), 3);
  await assert.rejects(a.withId("first").ifRevision(2).add(2), InvalidArgument);
  await assert.rejects(a.ifRevision(2).add(1), RevisionConflict);
  await a.ifRevision(3).withId("close").close();
  await a.withId("close").ifRevision(3).close();
  await assert.rejects(a.add(1), EntityClosed);
  assert.equal(await first.add(2), 3);
  assert.deepEqual(await b.snapshot(), { revision: 4, value: { total: 4 }, closed: true });
});

test("bounded lifetime rejects stale IDs even on an empty key", async () => {
  await using sub = await Substantial.create(`memory://ttl-${token()}`);
  const a = sub.entity({ ...counter, lifetime: Lifetime.standard }, "repo");
  await assert.rejects(a.withId("1/old").add(2), RequestExpired);
  await assert.rejects(a.withId("undated").add(2), InvalidArgument);
  const id = entityRequestId();
  assert.equal(await a.withId(id).add(2), 2);
  await a.close();
  assert.equal(await a.withId(id).add(2), 2);
  await assert.rejects(a.add(3), EntityClosed);
  await assert.rejects(sub.entity(counter, "repo").total(), InvalidArgument);
});

test("reads and replays do not renew idle or retention", async (t) => {
  const day = 86400000;
  const start = Date.now();
  t.mock.timers.enable({ apis: ["Date"], now: start });
  const sub = await createOn(new MemoryStore(`idle-${token()}`, () => Date.now()));
  const a = sub.entity({ ...counter, lifetime: new Lifetime(1, 2) }, "repo");
  const first = a.withId(entityRequestId());
  await first.add(3);
  t.mock.timers.setTime(start + day);
  assert.equal((await a.snapshot()).closed, true);
  await assert.rejects(a.add(1), EntityClosed);
  assert.equal(await first.add(3), 3);
  t.mock.timers.setTime(start + day * 3);
  assert.equal((await a.snapshot()).revision, 0);
  await assert.rejects(first.add(3), RequestExpired);
  await sub.close();
});

test("a writer paused in CAS cannot reopen an idle entity", async (t) => {
  const start = Date.now();
  t.mock.timers.enable({ apis: ["Date"], now: start });
  const paused = Promise.withResolvers<void>();
  const resume = Promise.withResolvers<void>();
  class Paused extends Recording {
    override async cas(key: string, data: Uint8Array, etag: string, expiry: number | undefined) {
      if (key.endsWith("/head") && expiry === 3) {
        paused.resolve();
        await resume.promise;
      }
      return super.cas(key, data, etag, expiry);
    }
  }
  const st = new Paused(new MemoryStore(`race-${token()}`, () => Date.now()));
  const sub = await createOn(st);
  const def = { ...counter, lifetime: new Lifetime(1, 2) };
  const a = sub.entity(def, "repo");
  await a.add(1);
  const pending = a.add(2);
  await paused.promise;
  t.mock.timers.setTime(start + 86400000);
  const snap = await sub.entity(def, "repo").snapshot();
  resume.resolve();
  await assert.rejects(pending, EntityClosed);
  assert.deepEqual(snap, { revision: 1, closed: true, value: { total: 1 } });
  assert.deepEqual(await a.snapshot(), snap);
  await sub.close();
});

test("a late snapshot cannot extend logical retention", async (t) => {
  const day = 86400000;
  const start = Date.now();
  t.mock.timers.enable({ apis: ["Date"], now: start });
  assert.doesNotThrow(() => new Lifetime(1, 36499));
  assert.throws(() => new Lifetime(1, 36500), InvalidArgument);
  const sub = await createOn(new MemoryStore(`late-${token()}`, () => Date.now()));
  const a = sub.entity({ ...counter, lifetime: new Lifetime(1, 2) }, "repo");
  const request = a.withId(entityRequestId());
  await request.add(1);
  t.mock.timers.setTime(start + 2 * day);
  assert.equal((await a.snapshot()).closed, true);
  t.mock.timers.setTime(start + 3 * day);
  assert.deepEqual(await a.snapshot(), { revision: 0, value: { total: 0 }, closed: false });
  await assert.rejects(request.add(1), RequestExpired);
  assert.equal(await a.ifRevision(0).add(5), 5);
  await sub.close();
});

test("idle closure checks expiry before its first write and retries failed checks", async (t) => {
  const start = Date.now();
  t.mock.timers.enable({ apis: ["Date"], now: start });
  class Probe extends MemoryStore {
    missing = false;
    writes = 0;
    override async checkExpiry(periods: readonly number[]) {
      if (this.missing && periods.includes(1)) throw new ConfigError("missing 1d rule");
    }
    override async cas(...args: Parameters<MemoryStore["cas"]>) {
      if (args[0].startsWith("entities/")) this.writes++;
      return super.cas(...args);
    }
  }
  const store = new Probe(`coverage-${token()}`, () => Date.now());
  await using sub = await createOn(store);
  const def = { ...counter, lifetime: Lifetime.ephemeral };
  await sub.entity(def, "repo").add(1);
  store.missing = true;
  const other = sub.entity(def, "repo");
  assert.equal((await other.snapshot()).closed, false);
  t.mock.timers.setTime(start + 86400000);
  await assert.rejects(other.snapshot(), ConfigError);
  assert.equal(store.writes, 0);
  store.missing = false;
  assert.equal((await other.snapshot()).closed, true);
  assert.equal(store.writes, 1);
});

test("a retry cannot recreate an expired entity in virtual time", async () => {
  await using env = await testing.Env.open({ now: new Date(0) });
  const key = env.entity({ ...counter, lifetime: Lifetime.ephemeral }, "repo");
  const first = key.withId(env.entityRequestId()).ifRevision(0);
  await assert.rejects(key.withId("00/id").add(1), InvalidArgument);
  assert.equal(await first.add(1), 1);
  assert.equal(await first.add(1), 1);
  await env.advance(days(1));
  assert.equal((await key.snapshot()).closed, true);
  await env.advance(days(1));
  await assert.rejects(first.add(1), RequestExpired);
  assert.equal((await key.snapshot()).revision, 0);
  assert.equal(await key.add(2), 2);
});
