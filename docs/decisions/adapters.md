# Store adapters

Each store meets [the store contract](store.md) its own way (I-16, I-26). This note holds what a user or an operator relies on per store: how a URL names it, how credentials reach it, and the mechanism each adapter uses to make its create exclusive and durable. The mechanisms are laws because the contract rests on them and they are easy to simplify away: `O_EXCL` looks equivalent to `link()` but is not reliable on NFS (I-26, per-store table), and a Redis `SET NX` is acknowledged before any disk sees it (I-26 "Durability"). The URL table, the status codes of each store and the timeouts of each request are in the reference (I-16, I-26).

## Naming a store

A store is its URL, and the URL with `credentials` is all that defines it (I-16). The TLS libraries still read the variables of their certificate authorities, as the reference lists, and which other variables an adapter's libraries may read is not decided yet.

**§ <a id="e9ern38bz">e9ern38bz</a> A store is named by its URL alone, its scheme picking the adapter, and the URL with `credentials` define it: no profile or configuration file is read.**

- (a) An unknown scheme raises `ConfigError` naming the supported ones.

- (b) Every part the URL table shows is required, and an unknown query parameter raises `ConfigError`.

- (c) `credentials` is required by `s3://` and `b3://`, and refused by `memory://` and `file:` with `ConfigError`.

- (d) `memory://<ns>` names one namespace shared by every `Substantial` of the process that opens that name.

- (e) Each component of an `s3://` or `b3://` namespace, as the URL writes it, matches `[A-Za-z0-9._-]+`, `.` and `..` excepted, and any other raises `ConfigError`.

Temporary keys from a role or a web identity expire. Refreshing before expiry rather than after a refused request keeps requests from failing at every rotation (I-16, the credentials provider). The margin is in the reference.

**§ <a id="kesrnhfsp">kesrnhfsp</a> A credentials provider is called at open, and again before a request made shortly before the last keys' `expires_at`, so keys are refreshed before they expire, and keys without one are never refreshed.**

- (a) A provider that raises fails that request as a store failure, and the next request calls it again.

- (b) `"env"` reads the store's standard variables, and a missing one raises `ConfigError` at open.

- (c) On a Redis store a password provider is called at the first connection, and again by any connection opened shortly before the last password's `expires_at`, and connections already open keep theirs.

## File system

The laws of the `file:` store are in [their own note](adapters/file.md): versions written by `link()`, a tombstone for a delete, and what a sweep removes.

## S3

**§ <a id="gvqb04830">gvqb04830</a> The S3 adapter creates with a conditional `PutObject`, `If-None-Match: *`, so the store itself refuses a second create of a key.**

- (a) A missing key is `NoSuchKey` only: a missing bucket is a store failure.

- (b) A request that hangs is an ambiguous outcome, not a stuck worker: an attempt times out after 5 s to connect and 60 s in all, which a waiting listing of at most 20 s fits with 40 s to spare.

- (c) ~~On `h3://` a waiting listing sends `x-substantial-wait-seconds` and the previous etag, and an answer without `x-substantial-listing-etag` is a store failure.~~

- (d) On `b3://` a waiting listing sends `x-b3-wait-seconds` and the previous etag in `x-b3-wait-etag`, and an answer without `x-b3-listing-etag` is a store failure.

A listing followed by a get of each key it lists costs a round trip per key, and each get reads a state the listing did not see. A b3 server answers a listing that asks for them with the bodies of its objects of at most the asked size, read from the state of its page, each with the version the entry names, so the ETag the entry lists is the one a GetObject of it answers and a later cas can name it. It leaves an entry without a body when the object is larger, its caller may not read it, its version is gone, or the answer's budget is spent, so a reader still gets each key it found no body for. The asked size is the largest a server inlines, 64 KiB: a smaller one would only send more gets. A server whose settings predate the extension answers 501, and one that does not know it answers the listing alone, without its count.

**§ <a id="x24qvbnpt">x24qvbnpt</a><a id="m7564v31h"></a><a id="yqchtxhbj"></a> On `b3://` a waiting listing that asks for its keys' values sends `x-b3-inline-bytes: 65536`, signed, and takes each body its page carries as the value of its entry's key, with the ETag the entry lists.**

- (a) An answer without `x-b3-inline-count` carries no value, and one whose count differs from the bodies its document holds is a store failure.

- (b) A 501 to a listing that asks for values is sent again without asking, and the store asks no more while it is open.

A head is rewritten at every commit, and only if it is still the value its writer read, so S3 replaces it with a conditional write. The tag rides on the same request, so setting the expiry costs nothing more.

**§ <a id="c4fyc3wyk">c4fyc3wyk</a> The S3 adapter replaces a key with a `PutObject` carrying `If-Match: <etag>`, and carries a write's expiry of D days as the tag `substantial-retention=<D>d` on the same request.**

- (a) A 412 and a 404 `NoSuchKey` answer mismatch, and a 409 `ConditionalRequestConflict` is sent again as the same request.

- (b) The ETag is the one S3 answers with the object, passed on as it came.

A run's history lives in the store alone, so an object deleted or overwritten by a mistake, an operator, a tool or a store that ignores a condition would lose a run. Bucket versioning kept the previous version of every object for that. The head layout needs none: earlier runs live in their archives, an ambiguous write is resolved by comparing bytes, and the probe of `create` and `open` refuses a store that ignores a condition. Versioning is the only undo of an operator's mistake, and it keeps a version per commit, so it is the operator's choice, with the lifecycle rules of I-16 bounding what it keeps.

**§ <a id="ckxxjdr5z">ckxxjdr5z</a><a id="x79k6r9e5"></a> An S3 store, `s3://` as `b3://`, works the same on a bucket whose versioning is enabled, suspended or never enabled, and its adapter reads no versioning.**

S3 removes a key only through a lifecycle rule of its bucket, and a key tagged with a retention no rule expires would be kept forever, its id refused to a new start forever. A worker cannot write the rules, which are the operator's, so it refuses to start rather than run what never expires.

**§ <a id="cfdckf61n">cfdckf61n</a> An S3 store's expiry check raises `ConfigError` for each expiry in days that no enabled lifecycle rule of the bucket expires after those days on the namespace's prefix with the tag `substantial-retention=<D>d`, giving the JSON of the missing rules.**

- (a) Reading the rules needs `s3:GetLifecycleConfiguration`, and a refusal of it raises `ConfigError` naming that permission.

- (b) ~~A worker runs the check before it serves anything, with its own retention and every retention of its workflows, and a check that fails kills it with that `ConfigError`.~~

A `create` or an `open` that a crash stops in the middle of its probes leaves its two probe keys, which only their expiry of 1 day removes ([mgfgmd25p.g](core/history.md#mgfgmd25p)): without a rule for 1 day they would stay, two small objects per crash that nothing lists, so the worker checks that rule too, whether or not a workflow keeps its runs 1 day.

- (c) A worker runs the check before it serves anything, with its own retention, every retention of its workflows and the 1 day of the probe keys, and a check that fails kills it with that `ConfigError`.

An S3 directory bucket lists its keys in an order of its own, not in byte order, so a listing after `start_after` would skip keys ([dfd6vt90h.b](store.md#dfd6vt90h)).

**§ <a id="h1b3afst6">h1b3afst6</a> An S3 store is a general purpose bucket: a bucket whose name ends with `--x-s3`, a directory bucket, raises `ConfigError` at open.**

## Redis

Redis acknowledges a write before any disk sees it, and a failover promotes a replica that may not hold it. Either would let a second create of one segment succeed. So a create is acknowledged only once it is fsynced on the primary and on every replica required, and every read waits for a fence to be fsynced, so what a client saw never comes back changed after a failover (I-26 "Durability", "Reads and deletes").

**§ <a id="htbc4k715">htbc4k715</a> A Redis create is acknowledged only once `WAITAOF` reports the primary and `replicas` replicas fsynced it, and a `WAITAOF` short of that count is an ambiguous create.**

- (a) Every `get` and `list` sends a fence with its command, and a `delete` writes one when the key is missing; each then sends `WAITAOF` on the same connection and answers once its write is fsynced on the primary and the replicas.

- (b) AOF off, a `maxmemory-policy` other than `noeviction`, a server without `WAITAOF`, a URL scheme that does not match the server's mode, and a replica named by `redis://` raise `ConfigError` at open.

- (c) On Sentinel and Cluster `replicas` is only `all`, and a primary with no replica online acknowledges no create.

- (d) Every key of a namespace carries the hash tag `{<ns>}`, so a namespace lives on one slot.

- (e) ~~A create and a delete are the scripts `redis/create.lua` and `redis/delete.lua`, shared by every host, and each writes the fence when it finds the key already there or already gone, so the `WAITAOF` after it covers another writer's create or delete not yet fsynced.~~

- (f) A create, a compare-and-set and a delete are the scripts `redis/create.lua`, `redis/cas.lua` and `redis/delete.lua`, shared by every host, and each writes the fence when it finds the key already there, changed or already gone, so the `WAITAOF` after it covers another writer's write not yet fsynced.

- (g) A compare-and-set is acknowledged as a create is, and a `WAITAOF` short of the count after a write is an ambiguous compare-and-set.

A server that starts reads its AOF before it serves, and reports it off meanwhile: Valkey 9.2 answers `role:master`, `loading:1` and `aof_enabled:0`, for seconds when it holds much.

- (h) While a server reports that it loads its data, the store asks it again, as during a failover.

Lua offers one digest, `redis.sha1hex`, so the ETag a client names is the SHA-1 of the value, which it computes from what `GET` answered. Redis runs one script at a time, so hashing a value in the script holds every other client for as long: 3 ms on Valkey 9.2 for a head of 800 KB, old value and new one hashed, against 0.6 ms without. Each write therefore names the SHA-1 of its value, the scripts keep it, and a compare-and-set reads the one kept. It hashes the value held only when that one is missing or is not the ETag named, so a value another version of the scripts wrote is still compared with what it is.

**§ <a id="rz3se15bd">rz3se15bd</a> A Redis compare-and-set writes the value only if the SHA-1 in hex of the value the key holds is the ETag named.**

Redis expires keys itself, exactly, by the server's clock, so no worker's clock is involved. It expires an object, not its member of the index `list` reads, so the scripts remove those members as they go.

**§ <a id="hxvcx7f2a">hxvcx7f2a</a> A Redis write carrying an expiry sets it with `PX` on the object and records the instant in the namespace's sorted set `{<ns>}:e`, and every create and compare-and-set removes from the index the members of up to 16 keys whose instant passed.**

A `result` wait holds a waiting listing of one key, its chain's head, which every commit rewrites in place, so an etag of a page's keys alone would never change for it. Lua cannot read an object's digest without its bytes, so the scripts keep each key's ETag beside the index, and a waiting listing reads them with its page.

**§ <a id="bdh1dmwjr">bdh1dmwjr</a> A Redis waiting listing's etag is a digest of its page's keys, of each key's ETag and of whether more keys follow, so a page changes when a key under it is added, removed or rewritten.**

- (a) The scripts keep each key's ETag in the namespace's hash `{<ns>}:t`: a create and a compare-and-set write it, and a delete and the removal of an expired key's members remove it.

## Waits for an end

A client that waits for the end of a run holds a waiting listing of its chain's head, which every commit rewrites ([y025f8qen](clients.md#y025f8qen)). An end alone gives a head an expiry, which Redis and SQL stores keep beside the value, so they can hold the listing until the end with no read of the head. A Redis store reads the expiry before the fence of its page, as a failover may take back an end not yet copied, and the same end written again would look unchanged. A `b3://` server answers at every rewrite.

**§ <a id="h66mjjpt2">h66mjjpt2</a> On a Redis or a SQL store, a waiting listing of one key asked to wait for its end answers once the key carries an expiry or is gone, and otherwise at the end of its wait, with the etag the key then has.**

## SQL

The SQLite and Postgres stores are in [their own note](adapters/sql.md), and so is [what a Redis or a SQL store sends of a value it wrote](adapters/kept-values.md).
