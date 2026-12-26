// What a Postgres store answers while its standby is stopped, on the containers of
// `dev/compose.yaml`. Run apart from the other tests, whose every write would wait for it.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { afterEach, test } from "node:test";
import { promisify } from "node:util";
import type pg from "pg";
import type { PostgresStore } from "../../src/stores/postgres_store.ts";
import {
  eventually,
  failoverLock,
  holdsFailovers,
  kind,
  postgresUrl,
  UP,
  value,
} from "../helpers.ts";
import {
  beside,
  bytes,
  closeAll,
  namespaceOf,
  POSTGRES,
  pause,
  postgresStore,
  scalar,
} from "../sql_helpers.ts";

holdsFailovers();
afterEach(closeAll);

const run = promisify(execFile);
const STANDBY = "substantial-postgres-39602";
const WITHIN_MS = 30_000;

/** `fn` on a store, a connection beside it, and what stops the standby until `fn` ends or it is
 * started again. */
async function withStandby(
  fn: (
    store: PostgresStore,
    raw: pg.Client,
    ns: string,
    standby: { stop: () => Promise<void>; start: () => Promise<void> },
  ) => Promise<void>,
): Promise<void> {
  const release = await failoverLock(true);
  let stopped = false;
  const standby = {
    stop: async () => {
      await run("docker", ["pause", STANDBY]).catch((e) => {
        throw new Error(`cannot pause ${STANDBY} (${e.message}): run \`${UP}\``);
      });
      stopped = true;
    },
    start: async () => {
      if (stopped) await run("docker", ["unpause", STANDBY]);
      stopped = false;
    },
  };
  try {
    const url = await postgresUrl();
    const store = await postgresStore(url);
    try {
      await store.open();
      await beside((raw) => fn(store, raw, namespaceOf(url), standby));
    } finally {
      await standby.start();
      await store.close();
    }
  } finally {
    await release();
  }
}

/** Cancels, as an administrator, the wait of a statement for the standby. */
function cancelled(raw: pg.Client, statement: string): Promise<void> {
  const cancel =
    "SELECT bool_or(pg_cancel_backend(pid)) FROM pg_stat_activity " +
    "WHERE wait_event = 'SyncRep' AND query = $1";
  return eventually(
    "a wait for the standby cancelled",
    async () => (await scalar(raw, cancel, statement)) === true,
    WITHIN_MS,
  );
}

/** Whether `work` has ended, read without waiting for it. */
function ending(work: Promise<unknown>): () => boolean {
  let ended = false;
  work.then(
    () => {
      ended = true;
    },
    () => {
      ended = true;
    },
  );
  return () => ended;
}

test("a write waits for the standby even when its wait is cancelled", () =>
  withStandby(async (store, raw, ns, standby) => {
    await standby.stop();
    const creating = store.create("runs/h", bytes("v"), undefined);
    const ended = ending(creating);
    await cancelled(raw, POSTGRES.create);
    const visible = "SELECT 1 FROM substantial.objects WHERE ns = $1";
    await eventually(
      "the commit visible on the primary alone",
      async () => (await scalar(raw, visible, ns)) === 1,
      WITHIN_MS,
    );
    await pause(1000);
    assert.ok(!ended(), "acknowledged without its standby");
    await standby.start();
    assert.equal(kind(await creating), "created");
    assert.deepEqual(await value(store, "runs/h"), bytes("v"));
  }));

test("a write that changed nothing waits for the standby", () =>
  withStandby(async (store, raw, _, standby) => {
    await store.create("runs/h", bytes("v"), undefined);
    await standby.stop();
    const deleting = store.delete("runs/h");
    const ended = ending(deleting);
    await cancelled(raw, POSTGRES.delete);
    await pause(1000);
    assert.ok(!ended(), "acknowledged by a delete that found nothing");
    const again = store.delete("runs/h");
    const endedAgain = ending(again);
    await pause(500);
    assert.ok(!endedAgain(), "acknowledged on what another delete left unconfirmed");
    await standby.start();
    await Promise.all([deleting, again]);
  }));
