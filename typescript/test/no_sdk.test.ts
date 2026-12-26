// Opening a store without its driver: the optional peer dependencies of the S3, Redis and Postgres
// stores, and the module of Node a SQLite store needs; its own file, so the process that runs it
// never loads them.
import assert from "node:assert/strict";
import { registerHooks } from "node:module";
import { test } from "node:test";
import { ConfigError, Credentials } from "../src/mod.ts";
import { openStore } from "../src/stores/open.ts";

const MISSING = ["@aws-sdk/client-s3", "@redis/client", "pg", "node:sqlite"];

registerHooks({
  resolve(specifier, context, nextResolve) {
    if (MISSING.includes(specifier)) {
      throw Object.assign(new Error(`Cannot find package '${specifier}'`), {
        code: "ERR_MODULE_NOT_FOUND",
      });
    }
    return nextResolve(specifier, context);
  },
});

test("an S3 store without the SDK names the package to install", async () => {
  const credentials = new Credentials({ accessKeyId: "id", secretAccessKey: "secret" });
  await assert.rejects(
    openStore("b3+http://127.0.0.1:1/b/ns?region=r", credentials),
    (e) => e instanceof ConfigError && e.message.includes("npm install @aws-sdk/client-s3"),
  );
  await openStore("memory://no-sdk", undefined);
});

test("redis urls without the extra name it", async () => {
  await assert.rejects(
    openStore("redis://127.0.0.1:1/ns?db=0&replicas=0", undefined),
    (e) => e instanceof ConfigError && e.message.includes("npm install @redis/client"),
  );
});

test("a Postgres store without its driver names the package to install", async () => {
  await assert.rejects(
    openStore("postgres://127.0.0.1:1/db/ns?tls=off&standby=none&connections=2", "env"),
    (e) => e instanceof ConfigError && e.message.includes("npm install pg"),
  );
});

test("a SQLite store on a runtime without node:sqlite says so", async () => {
  await assert.rejects(
    openStore("sqlite:never-made.db", undefined),
    (e) =>
      e instanceof ConfigError && /node:sqlite, which .* this runtime does not/.test(e.message),
  );
});
