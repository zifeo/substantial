// Opening the adapter a URL names (I-16), and performing the core's store operations.
import { create } from "@bufbuild/protobuf";
import { ConfigError, messageOf } from "../errors.ts";
import { ObserverRaised } from "../observe.ts";
import { boundary } from "../proto.ts";
import { STORE_RETRY } from "../settings.ts";
import { measured, Sent } from "./attempts.ts";
import { type CredentialsArg, refuse } from "./credentials.ts";
import { FsStore } from "./fs.ts";
import { MemoryStore } from "./memory.ts";
import { type PgModule, PostgresStore, postgresStatements } from "./postgres_store.ts";
import { parseRedisUrl, SCHEMES as REDIS_SCHEMES, WAITAOF_MS } from "./redis.ts";
import { type RedisModule, RedisStore } from "./redis_store.ts";
import { parseS3Url, S3Store, type Sdk } from "./s3.ts";
import { parsePostgresUrl, sqlitePath } from "./sql.ts";
import { type SqliteModule, SqliteStore, sqliteStatements } from "./sqlite_store.ts";
import { type ListOptions, type Store, StoreFailure } from "./store.ts";

function namespace(url: string, rest: string): string {
  // § e9ern38bz.b@3b1ce
  if (rest.includes("?")) throw new ConfigError(`${url} takes no query parameters`);
  if (rest === "") throw new ConfigError(`${url} names no namespace`);
  return rest;
}

/** `@aws-sdk/client-s3`, an optional peer dependency: only S3 stores need it. */
async function loadSdk(url: string): Promise<Sdk> {
  try {
    return await import("@aws-sdk/client-s3");
  } catch (e) {
    throw new ConfigError(
      `${url} needs @aws-sdk/client-s3, which \`npm install @aws-sdk/client-s3\` installs: ${messageOf(e)}`,
    );
  }
}

/** `@redis/client`, an optional peer dependency: only Redis stores need it. */
async function loadRedis(url: string): Promise<RedisModule> {
  try {
    return await import("@redis/client");
  } catch (e) {
    throw new ConfigError(
      `${url} needs @redis/client, which \`npm install @redis/client\` installs: ${messageOf(e)}`,
    );
  }
}

/** `node:sqlite`, which Node 24 and Deno have and other runtimes may not. */
async function loadSqlite(url: string): Promise<SqliteModule> {
  try {
    return await import("node:sqlite");
  } catch (e) {
    throw new ConfigError(
      `${url} needs node:sqlite, which Node 24 and Deno have and this runtime does not: ${messageOf(e)}`,
    );
  }
}

/** `pg`, an optional peer dependency: only Postgres stores need it. */
async function loadPg(url: string): Promise<PgModule> {
  try {
    return await import("pg");
  } catch (e) {
    throw new ConfigError(`${url} needs pg, which \`npm install pg\` installs: ${messageOf(e)}`);
  }
}

/** The adapter a URL names; the scheme alone picks it, nothing is detected. */
// § x2qrbh9jk@pm1wj
export async function openStore(url: string, credentials: CredentialsArg): Promise<Store> {
  // § e9ern38bz@smsr1
  if (typeof url !== "string") throw new ConfigError(`a store URL is a string, not ${url}`);
  if (url.startsWith("memory://")) {
    const ns = namespace(url, url.slice("memory://".length));
    refuse(url, credentials);
    return new MemoryStore(ns);
  }
  if (url.startsWith("file:")) {
    const rest = url.slice("file:".length);
    const path = namespace(url, rest.startsWith("//") ? rest.slice(2) : rest);
    if (path.startsWith("~")) {
      throw new ConfigError(`${url}: give an absolute or relative path, ~ is not expanded`);
    }
    refuse(url, credentials);
    return new FsStore(path, STORE_RETRY);
  }
  if (/^(s3|b3)(\+http)?:\/\//.test(url)) {
    const location = parseS3Url(url);
    return new S3Store(location, credentials, STORE_RETRY, await loadSdk(url));
  }
  if (Object.keys(REDIS_SCHEMES).some((scheme) => url.startsWith(`${scheme}://`))) {
    const location = parseRedisUrl(url);
    return new RedisStore(location, credentials, STORE_RETRY, await loadRedis(url), WAITAOF_MS);
  }
  if (url.startsWith("sqlite:")) {
    const path = sqlitePath(url);
    // § e5qjazjc1.c@7faj1
    // silcrow:follow
    refuse(url, credentials);
    // § end e5qjazjc1.c
    return new SqliteStore(path, STORE_RETRY, await loadSqlite(url), await sqliteStatements());
  }
  if (url.startsWith("postgres://")) {
    const location = parsePostgresUrl(url);
    const pg = await loadPg(url);
    // silcrow:skip
    return new PostgresStore(location, credentials, STORE_RETRY, pg, await postgresStatements());
  }
  if (url.startsWith("mysql://")) {
    throw new ConfigError(`mysql:// stores are not available in this host yet; ${SUPPORTED}`);
  }
  // § one e9ern38bz.a@9e8tq
  throw new ConfigError(`unknown scheme in ${url}; ${SUPPORTED}`);
}

const SUPPORTED =
  "the supported schemes are memory://, file:, s3://, s3+http://, b3://, b3+http://, " +
  "redis://, rediss://, redis+sentinel://, rediss+sentinel://, redis+cluster://, " +
  "rediss+cluster://, sqlite: and postgres://";

async function performOp(store: Store, op: boundary.StoreOp): Promise<boundary.OpResult> {
  const o = op.op;
  switch (o.case) {
    case "create": {
      const { key, bytes, expiryDays } = o.value;
      const outcome = await store.create(key, bytes, expiryDays);
      return create(boundary.OpResultSchema, {
        result:
          outcome === "exists"
            ? { case: "exists", value: {} }
            : { case: "created", value: { etag: outcome.etag } },
      });
    }
    case "cas": {
      const { key, bytes, etag, expiryDays } = o.value;
      const outcome = await store.cas(key, bytes, etag, expiryDays);
      return create(boundary.OpResultSchema, {
        result:
          outcome === "mismatch"
            ? { case: "mismatch", value: {} }
            : { case: "written", value: { etag: outcome.etag } },
      });
    }
    case "get": {
      const object = await store.get(o.value);
      return create(boundary.OpResultSchema, {
        result:
          object === undefined
            ? { case: "missing", value: {} }
            : { case: "object", value: { bytes: object.data, etag: object.etag } },
      });
    }
    case "list": {
      const l = o.value;
      const options: ListOptions = {
        maxKeys: l.maxKeys,
        ...(l.startAfter === undefined ? {} : { startAfter: l.startAfter }),
        ...(l.wait === undefined
          ? {}
          : {
              wait: {
                seconds: l.wait.seconds,
                ...(l.wait.etag === undefined ? {} : { etag: l.wait.etag }),
              },
            }),
      };
      const listing = await store.list(l.prefix, options);
      return create(boundary.OpResultSchema, {
        result: { case: "listing", value: { keys: listing.keys, etag: listing.etag } },
      });
    }
    case "delete":
      await store.delete(o.value);
      return create(boundary.OpResultSchema, { result: { case: "deleted", value: {} } });
    default:
      throw new StoreFailure("empty store op from the core");
  }
}

/** Performs one `StoreOp` of the core and answers with its `OpResult`, a failure included, with
 * the requests the adapter sent. An observer that raised throws `ObserverRaised`. */
export async function perform(store: Store, op: boundary.StoreOp): Promise<boundary.OpResult> {
  const sent = new Sent();
  const result = await measured(sent, () => performOnce(store, op));
  result.attempts = sent.n;
  return result;
}

async function performOnce(store: Store, op: boundary.StoreOp): Promise<boundary.OpResult> {
  // § pgv9r1j12.b@p3vfd
  let message: string;
  try {
    return await performOp(store, op);
  } catch (e) {
    if (e instanceof ObserverRaised) throw e;
    if (!(e instanceof StoreFailure)) {
      // An adapter's bug must not leave the core waiting for an answer that never comes.
      console.error(`substantial: store adapter failed on ${op.op.case}:`, e);
    }
    message =
      e instanceof Error
        ? `${e instanceof StoreFailure ? "" : `${e.name}: `}${e.message}`
        : String(e);
  }
  return create(boundary.OpResultSchema, { result: { case: "failed", value: { message } } });
}
