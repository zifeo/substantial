// Waiting listings of the S3 adapter on `b3+http://`, against the fake b3 server of
// `fake_b3.ts`, as the Rust tests do.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createOn } from "../src/client.ts";
import {
  type Context,
  Credentials,
  milliseconds,
  minutes,
  type Observed,
  StoreOp,
  Substantial,
  seconds,
  WaitTimeout,
  workflow,
} from "../src/mod.ts";
import { openStore } from "../src/stores/open.ts";
import { type ListWait, type Store, StoreFailure } from "../src/stores/store.ts";
import { accessKeyId, FakeB3, type Inline, signedHeaders } from "./fake_b3.ts";
import { eventually, Recording, script, token, value } from "./helpers.ts";

const credentials = new Credentials({ accessKeyId: "fake", secretAccessKey: "fake-secret" });
const bytes = (text: string) => new TextEncoder().encode(text);

function list(store: Store, wait?: ListWait) {
  return store.list("q/", { maxKeys: 10, ...(wait === undefined ? {} : { wait }) });
}

async function withB3(fn: (b3: FakeB3, store: Store) => Promise<void>): Promise<void> {
  const b3 = await FakeB3.start();
  const store = await openStore(b3.url(token()), credentials);
  try {
    await fn(b3, store);
  } finally {
    await store.close();
    await b3.close();
  }
}

/** A wait that asks for the bodies of the keys it lists. */
const inline = (seconds: number, etag?: string): ListWait =>
  etag === undefined ? { seconds, inline: true } : { seconds, etag, inline: true };

/** Keys of 1 byte, 0 bytes, past 64 KiB, 2 bytes and 0 bytes. */
async function fiveKeys(store: Store): Promise<void> {
  const values = [bytes("a"), bytes(""), new Uint8Array(65_537), bytes("dd"), bytes("")];
  for (const [i, key] of ["q/a", "q/b", "q/c", "q/d", "q/e"].entries()) {
    await store.create(key, values[i] as Uint8Array, undefined);
  }
}

test("a listing carries the bodies it asks for", () =>
  withB3(async (b3, store) => {
    await fiveKeys(store);
    const plain = await list(store, { seconds: 0 });
    assert.equal(plain.inline, undefined);
    assert.equal(b3.listed.at(-1)?.headers["x-bunker-inline-bytes"], undefined);
    const listed = await list(store, inline(0));
    assert.deepEqual(listed.keys, plain.keys);
    assert.equal(listed.etag, plain.etag, "the same listing etag");
    const headers = b3.listed.at(-1)?.headers ?? {};
    assert.equal(headers["x-bunker-inline-bytes"], "65536");
    assert.ok(signedHeaders(headers).includes("x-bunker-inline-bytes"));
    // Each body with the ETag a get answers, which a cas then names; past 64 KiB, none.
    assert.deepEqual([...(listed.inline?.keys() ?? [])], ["q/a", "q/b", "q/d", "q/e"]);
    for (const [key, found] of listed.inline ?? []) {
      assert.deepEqual(found, await store.get(key), key);
    }
  }));

test("bodies past the budget of an answer are left out", () =>
  withB3(async (b3, store) => {
    await fiveKeys(store);
    b3.inlineBudget = 1;
    const listed = await list(store, inline(0));
    // `q/d` does not fit in what `q/a` left, and nothing after it is inlined.
    assert.deepEqual([...(listed.inline?.keys() ?? [])], ["q/a", "q/b"]);
    assert.equal(listed.keys.length, 5);
  }));

test("an empty body written as an empty element is an empty value", () =>
  withB3(async (b3, store) => {
    await fiveKeys(store);
    b3.inline = "self-closing";
    const listed = await list(store, inline(0));
    assert.deepEqual([...(listed.inline?.keys() ?? [])], ["q/a", "q/b", "q/d", "q/e"]);
    assert.deepEqual(listed.inline?.get("q/e"), await store.get("q/e"));
  }));

test("a count that differs from the bodies is a store failure", () =>
  withB3(async (b3, store) => {
    await fiveKeys(store);
    b3.inline = "miscounted";
    // § m7564v31h.a@sg1qy
    await assert.rejects(
      list(store, inline(0)),
      (e) => e instanceof StoreFailure && /x-bunker-inline-count/.test(e.message),
    );
    assert.equal(b3.listed.length, 1, "not retried");
  }));

test("a server refusing bodies answers listings without them", () =>
  withB3(async (b3, store) => {
    await store.create("q/a", bytes("a"), undefined);
    b3.inline = "refused";
    // § m7564v31h.b@kb6m8
    const listed = await list(store, inline(0));
    assert.deepEqual(listed.keys, ["q/a"]);
    assert.ok(listed.etag !== undefined && listed.inline === undefined);
    // The store asks no more, even of a server that would answer.
    b3.inline = "answered";
    assert.equal((await list(store, inline(0))).inline, undefined);
    assert.equal(b3.listed.length, 2, "one listing sent again, one listing");
    assert.ok(b3.listed.every((l) => l.headers["x-bunker-inline-bytes"] === undefined));
  }));

test("a server without bodies answers listings as before", () =>
  withB3(async (b3, store) => {
    await store.create("q/a", bytes("a"), undefined);
    b3.inline = "unknown";
    const listed = await list(store, inline(0));
    assert.deepEqual(listed.keys, ["q/a"]);
    assert.ok(listed.etag !== undefined && listed.inline === undefined);
    assert.equal(b3.listed.length, 1);
  }));

const twice = workflow("twice", async (c: Context, input: { pad: string }) => {
  const a = await c.receive<number>("go");
  const b = await c.receive<number>("go");
  return a + b + input.pad.length;
});

test("a waiting listing abandoned by a result timeout is not told", async () => {
  const b3 = await FakeB3.start();
  // Answers the held listing soon after the timeout abandoned it.
  b3.maxHold = 1;
  const told: Observed[] = [];
  const sub = await Substantial.create(b3.url(token()), {
    credentials,
    observe: (event) => told.push(event),
  });
  try {
    const run = await sub.start(twice, { pad: "" });
    await assert.rejects(run.result({ timeout: milliseconds(300) }), WaitTimeout);
    // The server records a listing once it answers: the held one, past its hold.
    const before = b3.listed.length;
    while (b3.listed.length === before) await new Promise((resolve) => setTimeout(resolve, 50));
    await new Promise((resolve) => setTimeout(resolve, 200));
    const lists = told.filter((e): e is StoreOp => e instanceof StoreOp && e.op === "list");
    // Every listing the server received is told but the one the timeout abandoned.
    // § yp7fv5sa7@4nrxg
    assert.equal(
      lists.reduce((n, e) => n + e.attempts, 0),
      b3.listed.length - 1,
    );
  } finally {
    await sub.close();
    await b3.close();
  }
});

/** The gets and listings of the client's `result` wait on a run padded with `pad` bytes of input,
 * held in its head, while two messages from another client make it commit twice before its end. */
async function resultWait(b3: FakeB3, pad: number): Promise<{ got: number; listed: number }> {
  const url = b3.url(token());
  const other = await Substantial.create(url, { credentials });
  const client = new Recording(await openStore(url, credentials));
  const sub = await createOn(client);
  try {
    await using _ = script(other, [twice]);
    const run = await other.start(twice, { pad: "x".repeat(pad) });
    await new Promise((resolve) => setTimeout(resolve, 300));
    const [got, listed] = [client.got.length, client.listed.length];
    const waiting = sub.run(twice, run.chain).result({ timeout: seconds(10) });
    for (const go of [1, 2]) {
      await new Promise((resolve) => setTimeout(resolve, 300));
      await run.send("go", go);
    }
    assert.equal(await waiting, 3 + pad);
    return { got: client.got.length - got, listed: client.listed.length - listed };
  } finally {
    await sub.close();
    await other.close();
  }
}

test("a result wait reads each commit from its listing", async () => {
  const b3 = await FakeB3.start();
  try {
    const { got, listed } = await resultWait(b3, 0);
    // § y025f8qen.f@eertw
    assert.equal(got, 1, `the first read alone, then ${listed} listings`);
    assert.ok(listed >= 2);
  } finally {
    await b3.close();
  }
});

test("a head listed without its body is read", async () => {
  // Past 64 KiB, the head carries no body; within it, none fits a budget of 0.
  for (const [pad, budget] of [
    [70_000, 1 << 20],
    [0, 0],
  ] as const) {
    const b3 = await FakeB3.start();
    try {
      b3.inlineBudget = budget;
      const { got, listed } = await resultWait(b3, pad);
      assert.equal(got, 1 + listed, `a read after each listing, pad ${pad}`);
      assert.ok(b3.listed.every((l) => l.inlined === 0));
    } finally {
      await b3.close();
    }
  }
});

test("a result wait on a server refusing bodies reads each commit", async () => {
  for (const refusal of ["refused", "unknown"] satisfies Inline[]) {
    const b3 = await FakeB3.start();
    try {
      b3.inline = refusal;
      const { got, listed } = await resultWait(b3, 0);
      assert.equal(got, 1 + listed, refusal);
    } finally {
      await b3.close();
    }
  }
});

const once = workflow("once", async (c: Context) => c.receive<number>("go"));

test("a result wait ended on the same etag reads nothing", async () => {
  const b3 = await FakeB3.start();
  // No bodies, and holds cut short: each listing that ends unchanged would cost a read.
  b3.inline = "unknown";
  b3.maxHold = 0.2;
  const url = b3.url(token());
  const other = await Substantial.create(url, { credentials });
  const client = new Recording(await openStore(url, credentials));
  const sub = await createOn(client);
  try {
    await using _ = script(other, [once]);
    const run = await other.start(once);
    await new Promise((resolve) => setTimeout(resolve, 300));
    const got = client.got.length;
    const waiting = sub.run(once, run.chain).result({ timeout: seconds(10) });
    await new Promise((resolve) => setTimeout(resolve, 1200));
    await run.send("go", 7);
    assert.equal(await waiting, 7);
    const head = b3.listed.filter((l) => l.prefix.endsWith(`runs/${run.chain}`));
    const changed = head.filter((l) => l.headers["x-bunker-wait-etag"] !== l.etag);
    assert.ok(head.length - changed.length >= 2, "listings that ended unchanged");
    // § y025f8qen.g@xeyj1
    assert.equal(client.got.length - got, 1 + changed.length, "a read after each change alone");
  } finally {
    await sub.close();
    await other.close();
    await b3.close();
  }
});

test("an immediate answer carries the etag", () =>
  withB3(async (b3, store) => {
    assert.equal(store.capabilities.wait, true);
    await store.create("q/a", bytes("a"), undefined);
    assert.equal((await list(store)).etag, undefined);
    assert.equal(b3.listed.at(-1)?.headers["x-bunker-wait-seconds"], undefined);
    const began = performance.now();
    const first = await list(store, { seconds: 0 });
    assert.deepEqual(first.keys, ["q/a"]);
    assert.ok(first.etag);
    const headers = b3.listed.at(-1)?.headers ?? {};
    assert.equal(headers["x-bunker-wait-seconds"], "0");
    assert.equal(headers["x-bunker-wait-etag"], undefined);
    assert.ok(signedHeaders(headers).includes("x-bunker-wait-seconds"));
    assert.deepEqual(await list(store, { seconds: 0, etag: first.etag }), first);
    assert.ok(performance.now() - began < 1000);
  }));

test("a held wait is answered by a change", () =>
  withB3(async (b3, store) => {
    await store.create("q/a", bytes("a"), undefined);
    const { etag } = await list(store, { seconds: 0 });
    assert.ok(etag);
    const held = list(store, { seconds: 10, etag });
    await eventually("a held listing", () => b3.holds === 1);
    const began = performance.now();
    await store.create("q/b", bytes("b"), undefined);
    const woken = await held;
    assert.ok(performance.now() - began < 2000);
    assert.deepEqual(woken.keys, ["q/a", "q/b"]);
    assert.ok(woken.etag && woken.etag !== etag);
    const listed = b3.listed.at(-1);
    assert.ok(listed?.woken);
    assert.equal(listed.headers["x-bunker-wait-seconds"], "10");
    assert.equal(listed.headers["x-bunker-wait-etag"], etag);
    for (const name of ["x-bunker-wait-etag", "x-bunker-wait-seconds"]) {
      assert.ok(signedHeaders(listed.headers).includes(name), name);
    }
  }));

test("a wait that ends unchanged keeps the etag", () =>
  withB3(async (b3, store) => {
    await store.create("q/a", bytes("a"), undefined);
    await store.create("other/x", bytes("x"), undefined);
    const before = await list(store, { seconds: 0 });
    const began = performance.now();
    const held = list(store, { seconds: 2, ...(before.etag ? { etag: before.etag } : {}) });
    await eventually("a held listing", () => b3.holds === 1);
    await store.create("other/y", bytes("y"), undefined);
    assert.deepEqual(await held, before);
    assert.ok(performance.now() - began >= 1900);
    assert.equal(b3.listed.at(-1)?.woken, false);
  }));

test("a missing etag is a store failure, not retried", () =>
  withB3(async (b3, store) => {
    b3.omitEtag = true;
    await assert.rejects(list(store, { seconds: 0 }), /x-bunker-listing-etag/);
    assert.equal(b3.listed.length, 1);
    await list(store);
  }));

test("waits a b3 server cannot answer are refused before any request", () =>
  withB3(async (b3, store) => {
    await assert.rejects(list(store, { seconds: 21 }));
    await assert.rejects(store.list("q/", { maxKeys: 1001, wait: { seconds: 0 } }));
    assert.equal(b3.listed.length, 0);
  }));

test("a start from another client comes through the wait", async () => {
  const b3 = await FakeB3.start();
  const url = b3.url("e2e");
  const answer = workflow("answer", async () => 42);
  const sub = await Substantial.create(url, { credentials });
  const other = await Substantial.open(url, { credentials });
  try {
    await using _ = script(sub, [answer], { maxIdle: minutes(5), wait: seconds(3) });
    await eventually("a held listing", () => b3.holds >= 1);
    const began = performance.now();
    const run = await other.start(answer);
    assert.equal(await run.result({ timeout: seconds(10) }), 42);
    assert.ok(performance.now() - began < 3000, "woken by the change, not by the wait's end");
    assert.ok(b3.listed.some((l) => l.woken));
  } finally {
    await other.close();
    await sub.close();
    await b3.close();
  }
});

test("a credentials provider is called again near expiry, and after it failed", () =>
  withB3(async (b3) => {
    let calls = 0;
    let failing = false;
    const provider = () => {
      calls += 1;
      if (failing) throw new Error("no keys today");
      // Already within 5 minutes of its expiry: each request asks again.
      return {
        accessKeyId: `key-${calls}`,
        secretAccessKey: "secret",
        expiresAt: new Date(Date.now() + 60_000),
      };
    };
    const store = await openStore(b3.url(token()), provider);
    assert.equal(calls, 0);
    await store.create("q/a", bytes("a"), undefined);
    await value(store, "q/a");
    assert.equal(calls, 2);
    const ids = b3.requests.map(accessKeyId);
    assert.deepEqual(ids, ["key-1", "key-2"]);
    failing = true;
    await assert.rejects(store.get("q/a"), /credentials provider: no keys today/);
    assert.equal(calls, 3, "a provider that throws fails the request at once");
    assert.equal(b3.requests.length, 2, "no request without keys");
    failing = false;
    await value(store, "q/a");
    assert.equal(b3.requests.length, 3);
    await store.close();

    let lasting = 0;
    const late = await openStore(b3.url(token()), async () => {
      lasting += 1;
      return {
        accessKeyId: "lasting",
        secretAccessKey: "secret",
        expiresAt: new Date(Date.now() + 3_600_000),
      };
    });
    let never = 0;
    const forever = await openStore(b3.url(token()), () => {
      never += 1;
      return { accessKeyId: "forever", secretAccessKey: "secret" };
    });
    await Promise.all([late.get("a"), late.get("b"), forever.get("a"), forever.get("b")]);
    await value(late, "c");
    await value(forever, "c");
    assert.deepEqual([lasting, never], [1, 1], "keys far from expiry, or without one, are kept");
    await late.close();
    await forever.close();
  }));

test("a provider that throws fails the request and is asked again", () =>
  withB3(async (b3) => {
    let calls = 0;
    const flaky = () => {
      calls += 1;
      if (calls === 1) throw new Error("metadata endpoint down");
      return { accessKeyId: "key", secretAccessKey: "secret" };
    };
    const store = await openStore(b3.url(token()), flaky);
    await assert.rejects(
      store.get("runs/a/start"),
      (e) => e instanceof StoreFailure && /credentials provider: metadata/.test(e.message),
    );
    assert.equal(await value(store, "runs/a/start"), undefined);
    assert.equal(calls, 2);
    await store.close();
  }));

test("a provider that never answers fails each attempt within its timeout", async (t) => {
  t.mock.timers.enable({ apis: ["setTimeout"] });
  let calls = 0;
  const store = await openStore("s3+http://127.0.0.1:1/b/ns?region=r", () => {
    calls += 1;
    return new Promise<never>(() => {});
  });
  let outcome: unknown;
  store.get("k").then(
    () => {
      outcome = "settled";
    },
    (e) => {
      outcome = e;
    },
  );
  for (let i = 0; i < 100 && outcome === undefined; i++) {
    await new Promise((resolve) => setImmediate(resolve));
    t.mock.timers.tick(60_000);
  }
  await store.close();
  assert.ok(
    outcome instanceof StoreFailure &&
      /no keys within 60000 ms \(after 5 attempts\)/.test(outcome.message),
    String(outcome),
  );
  assert.equal(calls, 5, "asked again at each attempt");
});

test("a provider's keys are checked", async () => {
  const b3 = await FakeB3.start();
  try {
    const bad = [
      () => ({ accessKeyId: "", secretAccessKey: "s" }),
      () => ({ accessKeyId: "k", secretAccessKey: "s", expiresAt: "soon" }),
    ];
    for (const provider of bad) {
      const store = await openStore(b3.url(token()), provider as never);
      await assert.rejects(store.get("a"), /the credentials provider returned/);
      await store.close();
    }
    assert.equal(b3.requests.length, 0);
    await assert.rejects(
      Substantial.create("memory://provider", {
        credentials: () => bad[0]?.() as never,
      }),
      /takes no credentials/,
    );
  } finally {
    await b3.close();
  }
});

const countdown = workflow("countdown", async (c: Context, input: { n: number }) => {
  await c.sleep(seconds(1));
  if (input.n > 0) await c.continueAsNew({ n: input.n - 1 });
  return "liftoff";
});

test("a result is waited on its key through a continuation", async () => {
  const b3 = await FakeB3.start();
  const sub = await Substantial.create(b3.url("results"), { credentials });
  try {
    await using _ = script(sub, [countdown]);
    const run = await sub.start(countdown, { n: 1 });
    assert.equal(await run.result({ timeout: seconds(10) }), "liftoff");
    // The chain's head, rewritten at every commit, the continuation's included.
    const waits = b3.listed.filter((l) => l.prefix === `results/runs/${run.chain}`);
    const heads = b3.methods.filter((m) => m === "PUT").length;
    assert.ok(waits.length > 1, "a listing for the etag, then held ones");
    assert.ok(waits.length <= heads + 1, `${waits.length} listings for ${heads} writes`);
    assert.ok(waits.every((l) => l.headers["x-bunker-wait-seconds"] !== undefined));
    assert.ok(waits.some((l) => l.woken));
  } finally {
    await sub.close();
    await b3.close();
  }
});

test("a get is not queued behind waiting listings", () =>
  withB3(async (b3, store) => {
    const first = await store.list("p0/", { maxKeys: 1, wait: { seconds: 0 } });
    // As 16 workers serving 4 workflows each hold 64.
    const wait = { seconds: 2, etag: first.etag as string };
    const held = Array.from({ length: 64 }, (_, i) => store.list(`p${i}/`, { maxKeys: 1, wait }));
    await eventually("64 held listings", () => b3.holds >= 64, 1000);
    const began = performance.now();
    assert.equal(await value(store, "k"), undefined);
    const took = performance.now() - began;
    await Promise.all(held);
    assert.ok(took < 500, `a get took ${Math.round(took)} ms behind 64 held listings`);
  }));

test("a run ends promptly with 4 workflows waiting", async () => {
  const b3 = await FakeB3.start();
  const first = workflow("pool-a", async () => 1);
  const flows = [first, ...["b", "c", "d"].map((n) => workflow(`pool-${n}`, async () => 1))];
  const sub = await Substantial.create(b3.url("pool"), { credentials });
  try {
    await using _ = sub.worker(flows, { preset: "script" });
    await eventually("a held listing per workflow", () => b3.holds >= 4);
    const began = performance.now();
    const run = await sub.start(first, {});
    assert.equal(await run.result({ timeout: seconds(10) }), 1);
    const took = performance.now() - began;
    assert.ok(took < 2000, `a run took ${Math.round(took)} ms`);
  } finally {
    await sub.close();
    await b3.close();
  }
});

test("an abandoned waiting listing is aborted, not retried", () =>
  withB3(async (b3, store) => {
    const first = await store.list("q/", { maxKeys: 1, wait: { seconds: 0 } });
    const abandoned = new AbortController();
    const wait = { seconds: 20, etag: first.etag as string };
    const held = store.list("q/", { maxKeys: 1, wait, signal: abandoned.signal });
    await eventually("a held listing", () => b3.holds >= 1);
    const began = performance.now();
    abandoned.abort();
    await assert.rejects(held, (e) => e instanceof StoreFailure && /abandoned/.test(e.message));
    assert.ok(performance.now() - began < 1000, "at once, not at the wait's end");
    assert.equal(b3.holds, 1, "not retried");
  }));

test("a bucket is used whatever its versioning", () =>
  withB3(async (b3) => {
    // The fake answers no versioning request: an adapter reading it would fail to open.
    const url = b3.url("unversioned");
    // § ckxxjdr5z@frwkw
    await (await Substantial.create(url, { credentials })).close();
    await (await Substantial.open(url, { credentials })).close();
  }));
