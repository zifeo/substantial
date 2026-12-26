// The values a store keeps to send only what changed.
import assert from "node:assert/strict";
import { test } from "node:test";
import { changed, Kept, PART_BYTES } from "../src/stores/kept.ts";

test("a value is compared by parts", () => {
  const old = new Uint8Array(2500).fill(7);
  const grown = new Uint8Array(2600).fill(9);
  grown.set(old);
  grown[1100] = 8;
  assert.deepEqual(changed(grown, old), [
    [1, grown.subarray(1024, 2048)],
    [2, grown.subarray(2048)],
  ]);
  assert.deepEqual(changed(old, old), []);
  assert.equal(changed(old, undefined).length, 3);
  assert.deepEqual(changed(old.subarray(0, 2000), old), [[1, old.subarray(1024, 2000)]]);
  assert.deepEqual(changed(new Uint8Array(), undefined), [[0, new Uint8Array()]]);
  assert.equal(changed(grown.subarray(0, 2048), old).length, 1);
});

test("a store keeps a bounded size of the values it wrote", () => {
  const kept = new Kept(10_000);
  const wrote = (key: string, etag: string, size: number, expiry?: number) =>
    kept.wrote(key, etag, new Uint8Array(size), expiry);
  wrote("a", "1", 6000);
  wrote("b", "1", 4000);
  wrote("a", "2", 5000);
  assert.equal(kept.get("a", "1"), undefined);
  assert.ok(kept.get("a", "2"));
  wrote("c", "1", 2000);
  assert.equal(kept.get("b", "1"), undefined, "the one written longest ago");
  assert.ok(kept.get("a", "2") && kept.get("c", "1"));
  assert.deepEqual(kept.size, { values: 2, bytes: 7000 });
  wrote("c", "2", 2000, 1);
  wrote("d", "1", PART_BYTES);
  assert.equal(kept.get("c", "2"), undefined, "a value that expires is a run's last");
  assert.equal(kept.get("d", "1"), undefined, "one part is sent whole anyway");
  wrote("e", "1", 10_001);
  assert.deepEqual(kept.size, { values: 0, bytes: 0 });
});
