// The values a store wrote last, so that the next write of a key sends only what changed.
import { Buffer } from "node:buffer";

/** A value is compared, and sent, by parts of this size. */
export const PART_BYTES = 1024;
/** The most bytes of values a store keeps. */
const KEPT_BYTES = 64 * 1024 * 1024;

/** The parts of a value by number, one empty part for an empty value, without those `over`
 * holds. Each is a view of `data`. */
export function changed(data: Uint8Array, over: Uint8Array | undefined): [number, Uint8Array][] {
  const parts: [number, Uint8Array][] = [];
  const count = Math.max(1, Math.ceil(data.length / PART_BYTES));
  for (let n = 0; n < count; n++) {
    const part = data.subarray(n * PART_BYTES, (n + 1) * PART_BYTES);
    const held = over?.subarray(n * PART_BYTES, (n + 1) * PART_BYTES);
    if (held === undefined || Buffer.compare(part, held) !== 0) parts.push([n, part]);
  }
  return parts;
}

/** What `changed` answers as ranges, each at its offset, those that touch joined. */
export function ranges(data: Uint8Array, over: Uint8Array): [number, Uint8Array][] {
  const found: [number, Uint8Array][] = [];
  for (const [n, part] of changed(data, over)) {
    const at = n * PART_BYTES;
    const last = found.at(-1);
    if (last !== undefined && last[0] + last[1].length === at) {
      last[1] = data.subarray(last[0], at + part.length);
    } else {
      found.push([at, part]);
    }
  }
  return found;
}

/** The last values a store wrote, each under its ETag: an ETag names one value for good, so one
 * kept is never wrong, only of no use once another write replaced it. */
export class Kept {
  readonly #most: number;
  // A map gives its keys in the order they were set: the one written longest ago first.
  readonly #values = new Map<string, { etag: string; data: Uint8Array }>();
  #bytes = 0;

  constructor(most: number = KEPT_BYTES) {
    this.#most = most;
  }

  /** How many values are kept, and their bytes. */
  get size(): { values: number; bytes: number } {
    return { values: this.#values.size, bytes: this.#bytes };
  }

  get(key: string, etag: string): Uint8Array | undefined {
    const kept = this.#values.get(key);
    return kept?.etag === etag ? kept.data : undefined;
  }

  /** `data` is kept as it is: the caller hands over bytes nothing changes afterwards. */
  wrote(key: string, etag: string, data: Uint8Array, expiry: number | undefined): void {
    this.drop(key);
    // A value that expires is a run's last, and one of a single part is sent whole anyway.
    if (expiry !== undefined || data.length <= PART_BYTES) return;
    this.#values.set(key, { etag, data });
    this.#bytes += data.length;
    // § one ksfa1x0et.a@717y5
    for (const [oldest, { data: dropped }] of this.#values) {
      if (this.#bytes <= this.#most) break;
      this.#values.delete(oldest);
      this.#bytes -= dropped.length;
    }
  }

  drop(key: string): void {
    const kept = this.#values.get(key);
    if (kept === undefined) return;
    this.#values.delete(key);
    this.#bytes -= kept.data.length;
  }
}
