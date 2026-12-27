# SQL stores

Many services that would use Substantial already run a Postgres, and one more store to operate, a bucket or a Redis, is a reason not to. A single machine that has neither has SQLite in its language already. Both are also what other durable execution libraries store their runs in, so a SQL store lets Substantial be compared with them on equal ground ([the comparison](../comparison.md)).

Three choices frame these stores. The target is SQL, SQLite and Postgres together, rather than Postgres alone, so that one set of statements serves a machine alone and a fleet. Every store shares as much as possible, the core and the structure of the data the same as on S3, so that a defect is fixed once and a run behaves the same wherever it is kept. A SQL store may be somewhat slower for it. Every host has these stores, with the same statements, in `sql/`. The measurements come from a throwaway adapter in Python, which passed the store contract and every test of the Python host that runs on a real store, on both databases.

## One adapter, the same objects

A layout made for SQL, a row per step, would write less and read better in a console. It would also be a second protocol: its own commit point, its own recovery, its own conformance tests, and a namespace that cannot be reasoned about as the others are. So the core keeps deciding the same operations on the same objects ([karttrcdb](../store.md#karttrcdb)), and SQL is one more way to hold them.

**§ <a id="fzg7hw4g5">fzg7hw4g5</a> A SQL store holds the objects of a namespace, with the keys and bytes the core gives every store, and performs each store operation as one transaction.**

- (a) Postgres and SQLite hold them in the same tables.

A value takes several rows, so a statement that waited for another may see rows of two moments. On Postgres a create that waited for a delete of its key was answered `created` while a get found nothing, and a delete that waited for a compare-and-set left behind the row it had just added.

- (b) A write, a delete and the sweep change the parts of a key as they stand once they hold that key.

ETags are compared by the database, which holds the value: a digest would have to be computed again, and two writes of the same bytes would share it. An ETag drawn at random for each write also refuses a stale write to a key deleted and created again.

**§ <a id="kaatapbd5">kaatapbd5</a> Each write of a SQL store gives its key a new random ETag, and a compare-and-set replaces the value only in the transaction that finds the ETag named still current.**

## A commit writes what changed

A head holds its run whole, so each commit hands the store the whole head again. On S3 a request costs the same whatever its size. A database writes every byte to its log: with the head in one value, a run of 100 steps of 2 KB each wrote 11.2 MB of Postgres log, growing with the square of its steps, against 0.35 MB for DBOS. Yet a commit changes little of a head: its length at the front, and about the bytes of its new segment at the end, 206 KB in all over the 10.2 MB of those 101 heads.

The adapter can use that without reading what the bytes mean: it cuts a value in parts of one size, and the database writes the parts that differ from those it holds. With parts of 1 KiB the same run wrote 365 KB, and 653 KB with 2 KiB, 1.6 MB with 8 KiB. What follows the segments in a head, its inbox and its published values, moves with each new segment and is written again, so a run that publishes much gains less. A somewhat slower SQL store is the price of the shared structure, a log that grows with the square of a run is not. A store also sends only the parts that differ where it knows them ([ksfa1x0et](kept-values.md#ksfa1x0et)).

SQLite holds in a row of a table without row ids about a quarter of a page at most, so a part of 1 KiB took a page of 4 KiB to itself. In a table with row ids three parts share a page: a loop of 150 turns, compressed at each, went from 537 to 164 MB, for 118 MB of values.

**§ <a id="d4bn4dmmm">d4bn4dmmm</a> A SQL store cuts each value in parts of 1 KiB, and a write to a key stores the parts that differ from those the key holds.**

- (a) A get answers the parts and the ETag of one write, read from one snapshot of the database.

## Naming the database

A store is its URL ([e9ern38bz](../adapters.md#e9ern38bz)). A database may be shared with the application, so the tables live in a schema of their own. What the adapter cannot know is in the URL: whether the server has a synchronous standby to wait for, and how many connections it may take ([x2qrbh9jk.b](../store.md#x2qrbh9jk)).

**§ <a id="e5qjazjc1">e5qjazjc1</a> A SQL store is named by one of these URLs, its driver an optional dependency of each host where its language ships none.**

| | URL | the namespace is |
|---|---|---|
| (a) | `sqlite:<path>` | the database file |
| (b) | `postgres://<host>:<port>/<database>/<ns>?tls=<on or off>&standby=<sync or none>&connections=<from 2>` | `<ns>`, in the schema `substantial` of the database |

- (c) `sqlite:` refuses `credentials` with `ConfigError`, and `postgres://` requires them: `"env"` for `PGUSER` and `PGPASSWORD`, a password with its user name, or a provider of both, called as a Redis store's is ([kesrnhfsp.c](../adapters.md#kesrnhfsp)).

The user of a service is often not allowed to create tables, so the adapter gives the statements to whoever is, as the S3 adapter gives the lifecycle rules. The exploration met the other case too: tables left by an earlier version of the adapter failed each operation with an obscure type error.

**§ <a id="xe9hw90a2">xe9hw90a2</a> Opening a SQL store creates its tables where they are missing and checks their version.**

- (a) If tables are missing and the role may not create them, then open raises `ConfigError` holding the SQL statements that do.

- (b) If the tables are of another version, then open raises `ConfigError` naming both versions.

## Durability on Postgres

Postgres shows a commit to other sessions once it is durable, on its disk and, with synchronous replication, on the standby. The exploration froze a standby: the create waited, and another reader saw nothing until the standby came back. While that wait holds, a read needs no fence, unlike Redis, where `WAITAOF` in a script answers before the write is on disk and each operation takes a second round trip, the price of its durability. After a `kill -9` of the server under concurrent compare-and-sets, every write acknowledged was there.

The wait for the standby can still be cut short: by an administrator, by the driver, which cancels a statement past its timeout, or by a restart of the primary. The commit is then visible on the primary alone. The exploration reproduced it: a create timed out with its standby gone, and the get that resolves an ambiguous create found its bytes, so the adapter would have acknowledged a write a failover loses. Whatever a get saw comes before a write sent after it in the server's log, so once the standby has that write, it has what the get saw. A plain read may still see such a commit before the standby has it.

A failover to a standby that copies asynchronously loses acknowledged writes too, which the store contract refuses ([dfd6vt90h](../store.md#dfd6vt90h)); the server cannot tell the adapter how a managed service replicates below it, so the URL says what the operator set up.

**§ <a id="fzk991nvt">fzk991nvt</a> A Postgres store acknowledges a write once its commit is durable on the primary and, with `standby=sync`, on a synchronous standby.**

- (a) The adapter sets `synchronous_commit` to `on` for its sessions, whatever the default of the server.

- (b) If the server runs with `fsync` off, is a standby, keeps the database in an encoding other than UTF-8, or names no synchronous standby while the URL says `standby=sync`, then open raises `ConfigError`.

- (c) With `standby=sync`, the get that resolves an ambiguous write, and a write that changed nothing, answer once the standby acknowledged a write the adapter sent after them on the same connection.

- (d) If the server warns that a write's wait for the standby was cancelled, or names no synchronous standby once the write committed, then the write is ambiguous under `standby=sync`.

## Durability on SQLite

SQLite is for one machine: its locks and its shared memory are not reliable over a network file system. On macOS a sync reaches the disk only with `fullfsync`. In Node the driver is synchronous, so a wait for the lock inside it would stop the renewal of the leases.

**§ <a id="nw02xt8fk">nw02xt8fk</a> A SQLite store acknowledges a write once its commit is synced to a local disk, in write-ahead log mode with `synchronous` at `FULL`, and serves the processes of one machine.**

- (a) While another process holds the write lock, a write waits for it up to the timeout of an attempt, and the host's other work goes on meanwhile.

- (b) On macOS the adapter turns `fullfsync` on.

## Waiting listings

Postgres can tell a listing that waits. A `NOTIFY` in the transaction of the write takes a lock of the whole server until the commit is on disk, so commits go one at a time: 772 compare-and-sets a second from 32 writers, against 2,498 with the keys told just after the commit, several at once, in a transaction that does not wait for the disk. DBOS found the same and does the same ([its account](https://dbos.dev/blog/postgres-listen-notify-scalability)). A notification lost in a crash costs latency alone, as a waiting listing lists again at the end of its wait.

**§ <a id="wg77e5gqn">wg77e5gqn</a> The listings of a Postgres store wait: after a write commits, the adapter notifies the key in a transaction of its own, grouping the keys written meanwhile, and a listing that waits on a prefix of a key notified lists again.**

- (a) When the adapter loses the connection it listens on, every waiting listing lists again once it listens anew.

A pooler that lends a server session for one transaction at a time, as PgBouncer in transaction mode, takes the `LISTEN` and delivers nothing: every wait would last to its end, and nothing would say why. A refusal at open says it at once. A connection to Postgres beside the pooler the application uses works; PgBouncer in session mode keeps one server session per client, which `LISTEN` needs, but has not been tested. A store that polls behind such a pooler could be added later, slower to react, without changing what is stored.

- (b) If a notification the adapter sends itself does not come back at open, then open raises `ConfigError` naming the pooler as the likely cause.

SQLite has no notification, but one integer tells that another connection wrote, read without touching the disk. The exploration read it every 20 ms.

**§ <a id="gb6a2evtg">gb6a2evtg</a> The listings of a SQLite store wait: a write of the same store wakes them, and while one waits the adapter reads `data_version` every 20 ms and wakes them when it changed.**

## Expiry

A database expires nothing by itself. Removing expired keys inside the writes, as on Redis, would delete up to thousands of rows within a user's commit, since each key is a whole value. The file store already sweeps at open and then daily ([qf98sbvzj.a](file.md#qf98sbvzj)), within the 2 days the contract gives ([r4rsq6spn](../store.md#r4rsq6spn)), so a SQL store does the same.

**§ <a id="xkscr444q">xkscr444q</a> A SQL store answers a key as missing from the instant its expiry passes, and a sweep at open and then daily removes the expired keys of its namespace.**

- (a) The instant is judged by the clock of the database server on Postgres, and by the machine's on SQLite.

- (b) A sweep removes each key in a transaction of its own and leaves a key another transaction is writing, and sweeps of several processes may run at once.

## Open questions

- With 60 clients waiting on `result`, the runs of a Postgres store took 1.3 to 1.5 times longer, each client reading the head again at every commit. A listing that carries the head, as on `b3://` ([x24qvbnpt](../adapters.md#x24qvbnpt)), saves one of the two reads, but four rounds showed no clear gain.
- Starting a run in the application's own transaction, so that the run exists if and only if the application's rows do, is possible on this store alone. It would be a verb the other stores do not have. It is left aside, so that every store keeps the same verbs.
