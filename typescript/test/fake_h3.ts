// A fake h3 server on 127.0.0.1, ported from the Rust tests: the S3 calls of the store contract on
// one in-memory bucket, its listings held on the wait headers and carrying the bodies
// `x-herald-inline-bytes` asks for, lifecycle rules that expire the keys tagged with each retention
// the tests use, and every request recorded.
import { createHash } from "node:crypto";
import { createServer, type IncomingHttpHeaders, type Server } from "node:http";
import type { AddressInfo } from "node:net";

const BUCKET = "h3";
/** The retentions, in days, the bucket's lifecycle rules expire. */
const EXPIRIES = [1, 30];
/** The budget of one answer's bodies, 1 MiB. */
const INLINE_BUDGET = 1 << 20;

/** A quoted digest of the bytes, as S3 answers an ETag. */
function etagOf(data: Uint8Array): string {
  return `"${createHash("md5").update(data).digest("hex")}"`;
}

/** A listing as the fake received it. */
export interface Listed {
  readonly prefix: string;
  readonly headers: IncomingHttpHeaders;
  /** Held on its wait etag, then answered with another page: a change ended the wait. */
  readonly woken: boolean;
  /** The bodies it carried. */
  readonly inlined: number;
  /** The listing etag it answered. */
  readonly etag: string;
}

/** How a listing asking for bodies is answered: with those that fit in `inlineBudget`, 501 as a
 * server whose settings state no budget, as a listing without the header, as a server without the
 * extension, with a count one more than the bodies, or with an empty body written `<HeraldBody/>`. */
export type Inline = "answered" | "refused" | "unknown" | "miscounted" | "self-closing";

function xmlEscape(text: string): string {
  return text
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
}

function error(status: number, code: string): [number, string] {
  return [status, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>${code}</Code></Error>`];
}

/** The headers `SignedHeaders` of the request's SigV4 `authorization` names. */
export function signedHeaders(headers: IncomingHttpHeaders): string[] {
  const signed = /SignedHeaders=([^,]+)/.exec(headers.authorization ?? "")?.[1];
  if (signed === undefined) throw new Error(`no SignedHeaders in ${headers.authorization}`);
  return signed.split(";");
}

/** The access key id the request's SigV4 `authorization` names. */
export function accessKeyId(headers: IncomingHttpHeaders): string | undefined {
  return /Credential=([^/]+)\//.exec(headers.authorization ?? "")?.[1];
}

export class FakeH3 {
  readonly objects = new Map<string, Uint8Array>();
  readonly listed: Listed[] = [];
  /** Every request, in the order received. */
  readonly requests: IncomingHttpHeaders[] = [];
  /** The method of every request, in the order received. */
  readonly methods: string[] = [];
  /** How many listings were held so far. */
  holds = 0;
  /** Answers waiting listings without their etag, as a server whose listings cannot wait. */
  omitEtag = false;
  inline: Inline = "answered";
  /** The body bytes one listing carries at most: 0 carries empty bodies alone. */
  inlineBudget = INLINE_BUDGET;
  /** The longest a listing is held, in seconds, as a server that ends a wait early. */
  maxHold = 20;
  /** The retentions, in days, the bucket's lifecycle rules expire. */
  expiries: readonly number[] = EXPIRIES;
  readonly #server: Server;
  #changed = Promise.withResolvers<void>();

  private constructor(server: Server) {
    this.#server = server;
  }

  static async start(): Promise<FakeH3> {
    const server = createServer();
    const h3 = new FakeH3(server);
    server.on("request", (request, response) => {
      const chunks: Buffer[] = [];
      request.on("data", (chunk: Buffer) => chunks.push(chunk));
      request.on("end", () => {
        h3.#handle(
          request.method ?? "",
          request.url ?? "/",
          request.headers,
          Buffer.concat(chunks),
        ).then(([status, body, headers]) => {
          response.writeHead(status, headers);
          response.end(body);
        });
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    return h3;
  }

  url(namespace: string): string {
    const { port } = this.#server.address() as AddressInfo;
    return `h3+http://127.0.0.1:${port}/${BUCKET}/${namespace}?region=us-east-1`;
  }

  async close(): Promise<void> {
    this.#server.closeAllConnections();
    await new Promise((resolve) => this.#server.close(resolve));
  }

  #change(): void {
    this.#changed.resolve();
    this.#changed = Promise.withResolvers<void>();
  }

  async #handle(
    method: string,
    url: string,
    headers: IncomingHttpHeaders,
    body: Buffer,
  ): Promise<[number, string | Uint8Array, Record<string, string>?]> {
    this.requests.push(headers);
    this.methods.push(method);
    const parsed = new URL(url, "http://h3");
    const path = decodeURIComponent(parsed.pathname);
    if (!path.startsWith(`/${BUCKET}`)) return error(404, "NoSuchBucket");
    const key = path.slice(BUCKET.length + 2);
    if (method === "GET" && key === "" && parsed.searchParams.get("list-type") === "2") {
      return this.#list(headers, parsed.searchParams);
    }
    if (method === "GET" && key === "" && parsed.searchParams.has("lifecycle")) {
      return [200, this.#lifecycle()];
    }
    if (method === "PUT" && key !== "") {
      if (headers["if-none-match"] === "*" && this.objects.has(key)) {
        return error(412, "PreconditionFailed");
      }
      const matching = headers["if-match"];
      if (matching !== undefined) {
        const held = this.objects.get(key);
        if (held === undefined) return error(404, "NoSuchKey");
        if (etagOf(held) !== matching) return error(412, "PreconditionFailed");
      }
      const data = new Uint8Array(body);
      this.objects.set(key, data);
      this.#change();
      return [200, "", { etag: etagOf(data) }];
    }
    if (method === "GET" && key !== "") {
      const bytes = this.objects.get(key);
      return bytes === undefined ? error(404, "NoSuchKey") : [200, bytes, { etag: etagOf(bytes) }];
    }
    if (method === "DELETE" && key !== "") {
      this.objects.delete(key);
      this.#change();
      return [204, ""];
    }
    return error(400, "InvalidRequest");
  }

  #lifecycle(): string {
    const rules = this.expiries.map(
      (d) =>
        `<Rule><ID>substantial-expire-${d}d</ID><Filter><Tag><Key>substantial-retention</Key>` +
        `<Value>${d}d</Value></Tag></Filter><Status>Enabled</Status>` +
        `<Expiration><Days>${d}</Days></Expiration></Rule>`,
    );
    return (
      '<?xml version="1.0" encoding="UTF-8"?>' +
      '<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
      `${rules.join("")}</LifecycleConfiguration>`
    );
  }

  #page(prefix: string, after: string, maxKeys: number): [string[], boolean] {
    const keys = [...this.objects.keys()]
      .filter((k) => k.startsWith(prefix) && k > after)
      .sort()
      .slice(0, maxKeys + 1);
    return [keys.slice(0, maxKeys), keys.length > maxKeys];
  }

  async #list(
    headers: IncomingHttpHeaders,
    query: URLSearchParams,
  ): Promise<[number, string, Record<string, string>]> {
    const prefix = query.get("prefix") ?? "";
    const after = query.get("start-after") ?? "";
    const maxKeys = Number(query.get("max-keys") ?? 1000);
    const seconds = headers["x-herald-wait-seconds"];
    const waitEtag = headers["x-herald-wait-etag"];
    const asked = headers["x-herald-inline-bytes"] as string | undefined;
    if (asked !== undefined) {
      if (!signedHeaders(headers).includes("x-herald-inline-bytes")) throw new Error("unsigned");
      if (this.inline === "refused") return [...error(501, "NotImplemented"), {}];
    }
    const known = this.inline !== "refused" && this.inline !== "unknown";
    const inline = asked !== undefined && known ? Number(asked) : undefined;
    const deadline = performance.now() + Math.min(Number(seconds ?? 0), this.maxHold) * 1000;
    let held = false;
    let keys: string[];
    let truncated: boolean;
    let etag: string;
    for (;;) {
      const changed = this.#changed.promise;
      [keys, truncated] = this.#page(prefix, after, maxKeys);
      // Over the objects' ETags too, so a rewrite of a listed key, a head's cas, changes it.
      const listed = keys.map((k) => [k, etagOf(this.objects.get(k) as Uint8Array)]);
      etag = createHash("sha256")
        .update(JSON.stringify([listed, truncated]))
        .digest("hex");
      const left = deadline - performance.now();
      if (seconds === undefined || waitEtag !== etag || left <= 0) break;
      if (!held) {
        held = true;
        this.holds += 1;
      }
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([changed, new Promise((resolve) => (timer = setTimeout(resolve, left)))]);
      clearTimeout(timer);
    }
    let xml =
      '<?xml version="1.0" encoding="UTF-8"?>' +
      '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">' +
      `<Name>${BUCKET}</Name><Prefix>${xmlEscape(prefix)}</Prefix><KeyCount>${keys.length}` +
      `</KeyCount><MaxKeys>${maxKeys}</MaxKeys><IsTruncated>${truncated}</IsTruncated>`;
    // The page and its bodies from one state, in page order while each fits in what the budget
    // leaves.
    let [left, past, inlined] = [this.inlineBudget, false, 0];
    for (const key of keys) {
      const data = this.objects.get(key) as Uint8Array;
      xml += `<Contents><Key>${xmlEscape(key)}</Key><ETag>${xmlEscape(etagOf(data))}</ETag>`;
      xml += `<Size>${data.length}</Size>`;
      if (inline !== undefined && data.length <= inline) {
        past ||= data.length > left;
        if (!past) {
          left -= data.length;
          inlined += 1;
          const body = Buffer.from(data).toString("base64");
          xml += "<HeraldVersionId>1</HeraldVersionId>";
          const empty = body === "" && this.inline === "self-closing";
          xml += empty ? "<HeraldBody/>" : `<HeraldBody>${body}</HeraldBody>`;
        }
      }
      xml += "</Contents>";
    }
    xml += "</ListBucketResult>";
    this.listed.push({ prefix, headers, woken: held && waitEtag !== etag, inlined, etag });
    const answer: Record<string, string> = {};
    if (seconds !== undefined && !this.omitEtag) answer["x-herald-listing-etag"] = etag;
    if (inline !== undefined) {
      answer["x-herald-inline-count"] = String(inlined + (this.inline === "miscounted" ? 1 : 0));
    }
    return [200, xml, answer];
  }
}
