// What scripts of JavaScript take for granted beside the language: the names of the web.
((natives) => {
  "use strict";
  const { encode, decode, address, changed, pairs, query, digested, fill } = natives;
  const usv = (value) => `${value}`.toWellFormed();
  const bytesOf = (value) => {
    if (value instanceof ArrayBuffer) return new Uint8Array(value);
    return ArrayBuffer.isView(value) ? new Uint8Array(value.buffer, value.byteOffset, value.byteLength) : null;
  };
  const bytesIn = (value, what) => {
    const bytes = bytesOf(value);
    if (!bytes) throw new TypeError(`${what} takes an ArrayBuffer or a view of one`);
    return bytes;
  };

  class TextEncoder {
    get encoding() {
      return "utf-8";
    }
    encode(text = "") {
      return encode(usv(text));
    }
    encodeInto(text, into) {
      let read = 0, written = 0;
      for (const character of usv(text)) {
        const bytes = encode(character);
        if (written + bytes.length > into.length) break;
        into.set(bytes, written);
        read += character.length;
        written += bytes.length;
      }
      return { read, written };
    }
  }

  class TextDecoder {
    #fatal;
    #ignoreBOM;
    // The bytes of a character cut at the end of the last part, and whether the text began.
    #left = null;
    #began = false;
    constructor(label = "utf-8", { fatal = false, ignoreBOM = false } = {}) {
      if (!/^\s*(utf-?8|unicode-1-1-utf-8)\s*$/i.test(label)) throw new RangeError(`TextDecoder reads utf-8 alone, not ${label}`);
      this.#fatal = Boolean(fatal);
      this.#ignoreBOM = Boolean(ignoreBOM);
    }
    get encoding() {
      return "utf-8";
    }
    get fatal() {
      return this.#fatal;
    }
    get ignoreBOM() {
      return this.#ignoreBOM;
    }
    decode(input = new Uint8Array(), { stream = false } = {}) {
      let bytes = bytesIn(input, "decode");
      if (this.#left) {
        const all = new Uint8Array(this.#left.length + bytes.length);
        all.set(this.#left);
        all.set(bytes, this.#left.length);
        bytes = all;
        this.#left = null;
      }
      const [text, took] = decode(bytes, this.#fatal, stream);
      if (took < bytes.length) this.#left = bytes.slice(took);
      const first = !this.#began && !this.#ignoreBOM && text.startsWith("\ufeff");
      this.#began = Boolean(stream) && (this.#began || text !== "");
      return first ? text.slice(1) : text;
    }
  }

  // The names and the values that a list of pairs, a map or an object gives.
  const given = (init) => {
    if (typeof init[Symbol.iterator] !== "function") return Object.entries(init);
    return Array.from(init, (pair) => {
      const both = Array.from(pair);
      if (both.length !== 2) throw new TypeError("each item is a name and its value");
      return both;
    });
  };

  let read, watch;
  class URLSearchParams {
    #all = [];
    #changed = null;
    static {
      read = (params, text) => {
        const flat = pairs(text);
        params.#all = Array.from({ length: flat.length / 2 }, (_, i) => [flat[2 * i], flat[2 * i + 1]]);
      };
      watch = (params, f) => {
        params.#changed = f;
      };
    }
    constructor(init = "") {
      if (typeof init === "object" && init !== null) this.#all = given(init).map(([name, value]) => [usv(name), usv(value)]);
      else read(this, usv(init));
    }
    get size() {
      return this.#all.length;
    }
    append(name, value) {
      this.#all.push([usv(name), usv(value)]);
      this.#changed?.();
    }
    #is(name, value) {
      const [n, v] = [usv(name), value === undefined ? undefined : usv(value)];
      return (pair) => pair[0] === n && (v === undefined || pair[1] === v);
    }
    delete(name, value) {
      const is = this.#is(name, value);
      this.#all = this.#all.filter((pair) => !is(pair));
      this.#changed?.();
    }
    get(name) {
      return this.#all.find(this.#is(name))?.[1] ?? null;
    }
    getAll(name) {
      return this.#all.filter(this.#is(name)).map((pair) => pair[1]);
    }
    has(name, value) {
      return this.#all.some(this.#is(name, value));
    }
    set(name, value) {
      const is = this.#is(name), first = this.#all.findIndex(is), pair = [usv(name), usv(value)];
      if (first < 0) this.#all.push(pair);
      else this.#all = this.#all.flatMap((one, i) => (i === first ? [pair] : is(one) ? [] : [one]));
      this.#changed?.();
    }
    sort() {
      this.#all.sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
      this.#changed?.();
    }
    forEach(f, self) {
      for (const [name, value] of this) f.call(self, value, name, this);
    }
    *entries() {
      for (let i = 0; i < this.#all.length; i++) yield [...this.#all[i]];
    }
    *keys() {
      for (const [name] of this) yield name;
    }
    *values() {
      for (const [, value] of this) yield value;
    }
    [Symbol.iterator]() {
      return this.entries();
    }
    toString() {
      return query(this.#all.flat());
    }
  }

  // The order in which `web.c` gives the parts of an address, the origin last.
  const PARTS = ["href", "protocol", "username", "password", "host", "hostname", "port", "pathname", "search", "hash"];
  const SEARCH = PARTS.indexOf("search");
  class URL {
    #parts;
    #params = null;
    constructor(url, base) {
      this.#parts = address(usv(url), base === undefined ? undefined : usv(base));
      if (!this.#parts) throw new TypeError(`Invalid URL: ${url}`);
    }
    static canParse(url, base) {
      return URL.parse(url, base) !== null;
    }
    static parse(url, base) {
      try {
        return new URL(url, base);
      } catch {
        return null;
      }
    }
    static {
      PARTS.forEach((name, i) => {
        const get = function () {
          return this.#parts[i];
        };
        const set = function (value) {
          const parts = changed(this.#parts[0], i, usv(value));
          if (!parts) throw new TypeError(`Invalid URL: ${value}`);
          this.#parts = parts;
          if (this.#params) read(this.#params, this.search);
        };
        Object.defineProperty(this.prototype, name, { get, set, enumerable: true, configurable: true });
      });
    }
    get origin() {
      return this.#parts[PARTS.length];
    }
    get searchParams() {
      if (!this.#params) {
        this.#params = new URLSearchParams(this.search);
        watch(this.#params, () => {
          this.#parts = changed(this.#parts[0], SEARCH, `${this.#params}`);
        });
      }
      return this.#params;
    }
    toString() {
      return this.href;
    }
    toJSON() {
      return this.href;
    }
  }

  const headerName = (name) => {
    if (!/^[!#$%&'*+\-.^_`|~\w]+$/.test(name)) throw new TypeError(`${name} is no name of a header`);
    return `${name}`.toLowerCase();
  };
  const headerValue = (value) => {
    if (/[\0\r\n]/.test(`${value}`.trim())) throw new TypeError("the value of a header is one line");
    return `${value}`.trim();
  };
  class Headers {
    #all = new Map();
    constructor(init = {}) {
      for (const [name, value] of given(init)) this.append(name, value);
    }
    append(name, value) {
      const had = this.get(name);
      this.set(name, had === null ? value : `${had}, ${headerValue(value)}`);
    }
    delete(name) {
      this.#all.delete(headerName(name));
    }
    get(name) {
      return this.#all.get(headerName(name)) ?? null;
    }
    has(name) {
      return this.#all.has(headerName(name));
    }
    set(name, value) {
      this.#all.set(headerName(name), headerValue(value));
    }
    forEach(f, self) {
      for (const [name, value] of this) f.call(self, value, name, this);
    }
    entries() {
      return [...this.#all].sort(([a], [b]) => (a < b ? -1 : 1)).values();
    }
    keys() {
      return [...this.#all.keys()].sort().values();
    }
    values() {
      return Array.from(this, ([, value]) => value).values();
    }
    [Symbol.iterator]() {
      return this.entries();
    }
  }

  // A body as a text or as bytes, and its type.
  const bodyOf = (body) => {
    if (body === null || body === undefined) return [null, null];
    if (body instanceof URLSearchParams) return [`${body}`, "application/x-www-form-urlencoded;charset=UTF-8"];
    const bytes = bytesOf(body);
    if (bytes) return [bytes.slice(), null];
    if (typeof body === "object") throw new TypeError("a body is a text, bytes or a URLSearchParams: write an object with JSON.stringify");
    return [usv(body), "text/plain;charset=UTF-8"];
  };
  const withType = (headers, type) => {
    if (type && !headers.has("content-type")) headers.set("content-type", type);
    return headers;
  };

  let answered;
  class Response {
    #body;
    #used = false;
    #status;
    #statusText;
    #headers;
    #url = "";
    #redirected = false;
    static {
      answered = (url, redirected, { status, headers, body }) => {
        const content = typeof body?.base64 === "string" ? Uint8Array.fromBase64(body.base64) : body;
        const response = new Response(null, { status, headers: headers ?? {} });
        response.#body = bodyOf(content)[0];
        response.#url = url;
        response.#redirected = redirected;
        return response;
      };
    }
    constructor(body, init) {
      const { status = 200, statusText = "", headers = {} } = init ?? {};
      if (!Number.isInteger(status) || status < 200 || status > 599) throw new RangeError(`${status} is no status of a response`);
      const [content, type] = bodyOf(body);
      this.#body = content;
      this.#status = status;
      this.#statusText = usv(statusText);
      this.#headers = withType(new Headers(headers), type);
    }
    static json(value, init = {}) {
      const headers = withType(new Headers(init.headers), "application/json");
      return new Response(JSON.stringify(value), { ...init, headers });
    }
    get status() {
      return this.#status;
    }
    get statusText() {
      return this.#statusText;
    }
    get ok() {
      return this.#status < 300;
    }
    get headers() {
      return this.#headers;
    }
    get url() {
      return this.#url;
    }
    get redirected() {
      return this.#redirected;
    }
    get bodyUsed() {
      return this.#used;
    }
    get body() {
      if (this.#body === null) return null;
      throw new TypeError("a script reads a body whole, with text(), json(), bytes() or arrayBuffer()");
    }
    clone() {
      if (this.#used) throw new TypeError("the body was read already");
      const copy = new Response(null, { status: this.#status, statusText: this.#statusText, headers: this.#headers });
      copy.#body = this.#body;
      copy.#url = this.#url;
      copy.#redirected = this.#redirected;
      return copy;
    }
    #take() {
      if (this.#used) throw new TypeError("the body was read already");
      this.#used = this.#body !== null;
      return this.#body ?? "";
    }
    async text() {
      const body = this.#take();
      return new TextDecoder().decode(typeof body === "string" ? encode(body) : body);
    }
    async json() {
      return JSON.parse(await this.text());
    }
    async bytes() {
      const body = this.#take();
      return typeof body === "string" ? encode(body) : body.slice();
    }
    async arrayBuffer() {
      return (await this.bytes()).buffer;
    }
  }

  // The body of a request as it crosses: a text, or `{ base64 }`.
  const crossing = (body) => {
    if (body === null || typeof body === "string") return body;
    try {
      return new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(body);
    } catch {
      return { base64: body.toBase64() };
    }
  };
  const MOST_REDIRECTS = 20;
  // What a redirect leaves behind: at another origin, and with a body that it drops.
  const ORIGINS_OWN = ["authorization", "cookie", "host", "proxy-authorization"];
  const BODYS_OWN = ["content-encoding", "content-language", "content-length", "content-location", "content-type", "transfer-encoding"];
  // `fetch` over the call `http`, `null` where the embedder does not give it. Each redirect is a call of its
  // own, which the embedder may refuse.
  // § one hkmgvk9k6@vq2kq
  const fetching = (http) =>
    async function fetch(input, init) {
      const { method = "GET", headers = {}, body = null, redirect = "follow" } = init ?? {};
      if (!http) throw new TypeError("fetch needs the call `http`, which the embedder does not give");
      let url = new URL(input), verb = `${method}`.toUpperCase(), [content, type] = bodyOf(body);
      if (content !== null && (verb === "GET" || verb === "HEAD")) throw new TypeError(`a request ${verb} has no body`);
      const sent = withType(new Headers(headers), type);
      for (let redirects = 0; ; redirects++) {
        url.hash = "";
        const answer = await http({ method: verb, url: url.href, headers: [...sent], body: crossing(content) });
        if (typeof answer?.status !== "number") throw new TypeError("the embedder's answer is no response");
        const response = answered(url.href, redirects > 0, answer), to = response.headers.get("location");
        if (redirect === "manual" || to === null || ![301, 302, 303, 307, 308].includes(response.status)) return response;
        if (redirect === "error") throw new TypeError(`${url} redirects to ${to}`);
        if (redirects === MOST_REDIRECTS) throw new TypeError(`${input} redirects more than ${MOST_REDIRECTS} times`);
        const next = new URL(to, url);
        if (next.origin !== url.origin) for (const name of ORIGINS_OWN) sent.delete(name);
        if (response.status === 303 ? verb !== "HEAD" : response.status < 303 && verb === "POST") {
          [verb, content] = ["GET", null];
          for (const name of BODYS_OWN) sent.delete(name);
        }
        url = next;
      }
    };

  const DIGESTS = { "SHA-1": 1, "SHA-256": 256, "SHA-384": 384, "SHA-512": 512 };
  const crypto = {
    getRandomValues(array) {
      if (!ArrayBuffer.isView(array) || !/^(Big)?(Int|Uint)/.test(array[Symbol.toStringTag])) throw new TypeError("getRandomValues takes an array of integers");
      if (array.byteLength > 65536) throw new RangeError("getRandomValues gives 65536 bytes at the most");
      fill(bytesOf(array));
      return array;
    },
    randomUUID() {
      const bytes = crypto.getRandomValues(new Uint8Array(16));
      bytes[6] = (bytes[6] & 0x0f) | 0x40;
      bytes[8] = (bytes[8] & 0x3f) | 0x80;
      return bytes.toHex().replace(/^(.{8})(.{4})(.{4})(.{4})/, "$1-$2-$3-$4-");
    },
    subtle: {
      async digest(algorithm, data) {
        const name = `${algorithm?.name ?? algorithm}`.toUpperCase();
        if (!Object.hasOwn(DIGESTS, name)) throw new TypeError(`digest gives ${Object.keys(DIGESTS).join(", ")}, not ${name}`);
        return digested(DIGESTS[name], bytesIn(data, "digest"));
      },
    },
  };
  return {
    // § one gng59xsjz.a@t1gc3
    globals: { crypto, Headers, Response, TextDecoder, TextEncoder, URL, URLSearchParams },
    fetching,
    // What JSON would write as an empty object.
    unwritten: [Headers, Response, TextDecoder, TextEncoder, URLSearchParams],
  };
})
