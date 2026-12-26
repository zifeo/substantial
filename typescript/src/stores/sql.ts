// SQL store URLs; the adapters are in `sqlite_store.ts` and `postgres_store.ts`, the latter over
// `pg`.
import { ConfigError } from "../errors.ts";

const NAMESPACE = /^[A-Za-z0-9._-]+(\/[A-Za-z0-9._-]+)*$/;
const DATABASE = /^[A-Za-z0-9._-]+$/;
const DIGITS = /^[0-9]{1,5}$/;
const PARAMETERS: ReadonlyMap<string, readonly string[] | undefined> = new Map([
  ["tls", ["on", "off"]],
  ["standby", ["sync", "none"]],
  ["connections", undefined],
]);

/** The parts of a Postgres URL, every one required (I-16): the server, the database, the
 * namespace, whether the connection is encrypted, whether a synchronous standby holds each write
 * before it is acknowledged, and the most connections the store opens. */
export interface PostgresLocation {
  readonly host: string;
  readonly port: number;
  readonly database: string;
  readonly namespace: string;
  readonly tls: boolean;
  readonly standby: boolean;
  readonly connections: number;
}

/** `text` around the first `mark`, the second part empty without one. */
function cut(text: string, mark: string): [string, string] {
  const at = text.indexOf(mark);
  return at < 0 ? [text, ""] : [text.slice(0, at), text.slice(at + 1)];
}

export function parsePostgresUrl(url: string): PostgresLocation {
  // § e5qjazjc1.b@8teb7
  const invalid = (why: string) => new ConfigError(`${url}: ${why}`);
  const rest = url.replace(/^postgres:\/\//, "");
  if (rest.includes("#")) throw invalid("a store URL takes no fragment");
  const [address, queryText] = cut(rest, "?");
  const [netloc, path] = cut(address, "/");
  if (netloc.includes("@")) throw invalid("credentials go in `credentials`, not in the URL");
  const colon = netloc.lastIndexOf(":");
  const host = netloc.slice(0, Math.max(colon, 0)).replace(/^\[/, "").replace(/\]$/, "");
  const port = netloc.slice(colon + 1);
  if (host === "" || !DIGITS.test(port) || !(Number(port) > 0 && Number(port) < 65536)) {
    throw invalid(`${JSON.stringify(netloc)} is not host:port`);
  }
  const [database, namespace] = cut(path, "/");
  if (!DATABASE.test(database)) {
    throw invalid("names no database, or one outside [A-Za-z0-9._-]");
  }
  if (!NAMESPACE.test(namespace)) {
    throw invalid("names no namespace, or one outside [A-Za-z0-9._-] and /");
  }
  const query = new Map<string, string>();
  // forEach, not for-of: Deno checks with TypeScript 5.9, whose `dom` lib has no iterable
  // URLSearchParams.
  new URLSearchParams(queryText).forEach((value, name) => {
    if (query.has(name)) throw invalid(`${name} is given twice`);
    if (!PARAMETERS.has(name)) throw invalid(`unknown query parameter ${name}`);
    query.set(name, value);
  });
  for (const [name, values] of PARAMETERS) {
    const value = query.get(name);
    if (value === undefined) throw invalid(`the query parameter ${name} is required`);
    if (values !== undefined && !values.includes(value)) {
      throw invalid(`${name} is ${values.join(" or ")}, not ${JSON.stringify(value)}`);
    }
  }
  const connections = query.get("connections") as string;
  // One listens for the keys written, so the others need one more.
  if (!DIGITS.test(connections) || Number(connections) < 2) {
    throw invalid(`connections is a number from 2, not ${JSON.stringify(connections)}`);
  }
  return {
    host,
    port: Number(port),
    database,
    namespace,
    tls: query.get("tls") === "on",
    standby: query.get("standby") === "sync",
    connections: Number(connections),
  };
}

/** The file an `sqlite:` URL names. */
export function sqlitePath(url: string): string {
  // § e5qjazjc1.a@z7g24
  const path = url.replace(/^sqlite:/, "").replace(/^\/\//, "");
  if (path.includes("?")) throw new ConfigError(`${url} takes no query parameters`);
  if (path === "") throw new ConfigError(`${url} names no file`);
  if (path.startsWith("~")) {
    throw new ConfigError(`${url}: give an absolute or relative path, ~ is not expanded`);
  }
  if (path.startsWith(":")) {
    throw new ConfigError(`${url} names no file: a store in memory is memory://<ns>`);
  }
  return path;
}
