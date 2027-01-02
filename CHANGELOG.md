# Changelog

All notable changes to [Substantial](https://github.com/zifeo/substantial) are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Release notes are also published on [GitHub Releases](https://github.com/zifeo/substantial/releases).

## [Unreleased]

## [0.9.1] - 2027-01-02

Substantial 0.9.1 keeps waiting runs small and fixes a run that could stay asleep. Upgrade every worker of a namespace together: a 0.9.0 worker cannot go on with a run that started a poll under 0.9.1. The namespace stays.

### Added

- In TypeScript, `c.poll` takes a `signal`, an `AbortSignal`. Once it aborts, as for the branch of a race that lost, the poll makes no more tries.

### Changed

- `c.poll` records its answer alone, in Rust, Python and TypeScript: a try that returns nothing adds nothing to the history, so a run that waits for hours stays as small as after its first try. What each try cost still counts. In `history`, a poll is the event `poll` then its step, and all its tries share one step key. A poll in progress at the upgrade ends as it began. `poll_step` and the `poll` of scripts record each try, as before.
- The archive of a run that continued as new holds what the run recorded, without the message ids, digests and published values that its chain carries on. An actor of one run a message kept 4.8 MB for 300 messages and keeps 0.17 MB. Archives already written stay as they are until they expire.
- A poll given up, as the branch of a race that lost, makes no more tries once it is cancelled in Python or dropped in Rust.

### Fixed

- A run could stay asleep until its next message when two workers served it as it continued as new and the one that continued it stopped at once: the other had deleted the next run's first wakeup.

## [0.9.0] - 2027-01-02

Substantial 0.9.0 routes workflows by name and adds durable entities. Guestbox gains a shared filesystem for its interpreters. Upgrading requires a fresh namespace and rebuilt WebAssembly workflow components. See [Deploying workflow changes](https://github.com/zifeo/substantial/blob/v0.9.0/README.md#deploying-workflow-changes) before switching workers.

### Added

- Rust, Python and TypeScript clients can bind an entity to a business key, read committed state and retry commands with the same request ID to recover their reply.
- Entities have explicit lifetimes, revision checks, snapshots and closure. Bounded retries carry their original request time.
- Workflows can publish typed values and limit a message wait by inactivity and a deadline. Clients can follow changes from a saved cursor.
- Guestbox exposes its Rust runtime and session interfaces for embedders, including clock updates between turns.
- Script workers infer scalar step signatures from Rust, check results before recording success and verify them again on replay.
- The `guestbox-fs` crate and the Guestbox development SDKs share a working copy across a shell, JavaScript, Python and Luau. Files load on demand, including binary files. The host can register each interpreter as a shell command.
- The TypeScript development package runs guests in a worker with cancellation and a deadline. On Node it also supports a sampled CPU limit.

### Changed

- **Breaking change for every namespace.** Workflow names now select the code to run. Storage layout 4 and snapshot format 2 omit the old routing fields. Drain old runs with the previous release or transfer business state explicitly to a fresh namespace. Both `create` and `open` refuse layout 3. Editing the marker alone can route old runs to incompatible code.
- Remove `version`, `with_version`, `RunInfo.version` and loop or schedule `upgrade` options. Give incompatible workflows different names and use `continue_as_new` for an explicit handoff. Schedule revisions still order configuration changes.
- Recompile Wasm workflow components for `substantial:wasm@0.2.0`. Child starts, continuations, compression and scheduling use the new signatures. Rust `iterate` and `schedule` now return futures directly. Calls with `.await` stay the same.
- Step names ending in `.undo` are reserved for compensation. For example, a saga that rolls back `charge` records its compensation as `charge.undo`. A user step with that name could collide with the compensation. Check existing workflows before upgrading. Use a distinct name such as `refund` for an independent step before starting new runs. Existing compensation callbacks keep their names.

### Fixed

- Python preserves workflow and step options when a decorator is called directly.
- The hosts validate patch identifiers separately from step names and reject invalid values before storing them.
- Fixed edge cases in heartbeat timeouts, compensation arguments and concurrent file store updates.

[0.9.0]: https://github.com/zifeo/substantial/compare/v0.8.1...v0.9.0

## [0.8.1] - 2026-12-30

Substantial 0.8.1 checks the types of a script of Lua before it runs, puts the types of a script where its editor reads them, and gives Guestbox the version of Substantial.

### Added

- Each GitHub release holds the engines of Guestbox as files, with their notices, the types that an editor reads for a script, and the digest of every file.
- `luau::Kit::check_types` gives the mistakes in the types of a script of Lua and of its modules, by the definitions of its kit, without running it. It needs the new feature `luau-types`.
- `Kit::write_types` writes the definitions of a kit beside its scripts, under the name that the editor of their language reads, with the settings by which it checks them.
- Guestbox checks the types of a script with `Checker`, within bounds, for any program that embeds it. Luau's own checker is its first, with the feature `luau-types`.

### Changed

- Guestbox and its engines have the version of Substantial, in place of one of their own.

### Fixed

- `definitions()` of a kit of JavaScript or Python types `c.patched` as a value, which it is, and `c.cost` as a call to wait for. A Python script written by those types failed on `await c.patched(..)`.
- The definitions take scripts that are right and that they refused: in Lua, a list that starts empty in the state of `c:iterate`, an error read after `pcall`, and a function without a value given to `c:saga`, `c:all`, `c:race`, `c:poll`, `c:schedule` or `c:handle`; in JavaScript, the same list; in Python, `asyncio.timeout(days(2))`.

[0.8.1]: https://github.com/zifeo/substantial/compare/v0.8.0...v0.8.1

## [0.8.0] - 2026-12-29

Substantial 0.8.0 runs workflows written as scripts in JavaScript and Python beside Lua, all in a sandbox of WebAssembly, and fixes runs that a large result, a retry or a passed budget could block or repeat.

### Added

- In Rust, workflows written as scripts of JavaScript and of Python, with the features `javascript-runner` and `python-runner`: `javascript::Kit` and `python::Kit` are `luau::Kit` for their language, whose scripts have the verbs under the names of the TypeScript and Python hosts. JavaScript runs on QuickJS-NG, Python on CPython with its standard library.
- [Guestbox](https://github.com/zifeo/substantial/tree/main/guestbox), the sandbox the scripts run in, is a crate of its own, for any program that runs scripts it did not write, in JavaScript, Python, Luau or a shell.

### Changed

- Luau scripts run inside WebAssembly instead of in the program, so a flaw of Luau's engine stays in the memory of the script. `luau-runner` no longer needs a C++ compiler. A script and its runs go on unchanged.
- The words of some errors of a Luau script change, such as those of a table that no walk can order. A table with weak references is refused as `setmetatable` makes it, and no longer as the script loads.

### Fixed

- A result, or the input or state of a continuation, past the 64 MiB of a value blocks the run once the steps that ended are recorded, as any bug does. They ran again at each try.
- `retry` refuses a failed run whose undos ran before a bug parted them from its end, or because its budget was passed, as it refuses one that ran them in one go. The retry was accepted, then blocked for good.
- A run whose budget was passed while a step of another branch still ran no longer blocks with `NonDeterminism` when it is replayed after a crash. This holds for budgets passed from this version on.
- A step that ended while a send or a `result` was still being read, right before a bug, does not run again.
- An import stopped halfway no longer lets the pointer of a run that lives here expire, and the next one deletes what the copy it replaced left.

[0.8.0]: https://github.com/zifeo/substantial/compare/v0.7.0...v0.8.0

## [0.7.0] - 2026-12-28

Substantial 0.7.0 stores runs in SQLite and Postgres in every host, makes fewer and smaller store requests, tells a client why a run is blocked, and makes a Rust program almost half as large.

### Added

- SQLite and Postgres stores in every host, `sqlite:<path>` and `postgres://<host>:<port>/<database>/<ns>?tls=<on or off>&standby=<sync or none>&connections=<n>`: the same objects and the same behaviour as on every other store, their listings waiting. They need the `postgres` extra in Python, the `sqlite` and `postgres` features in Rust, and `pg` for Postgres in TypeScript. A pooler that shares sessions between clients, as PgBouncer in transaction mode, raises `ConfigError`.
- `result(raise_on_block=True)`, in TypeScript `{ raiseOnBlock: true }` and in Rust `.raise_on_block()`, raises `RunBlocked` once a bug of its code blocks the run, with the error and when the run is tried again. Without it, `result` waits for the fix as before.
- In Rust, workflows written as Lua scripts and run from their source by Luau, with the feature `luau-runner`: `luau::Kit` gives scripts steps with their undo, functions and modules, within a memory and a processor time, and every error names the script's line. The feature needs a C++ compiler and adds 2.1 MB to a stripped program.
- A Wasm workflow has the verbs of the Rust host: children and chains, `wait_until`, handlers, loops and continuations, sagas and rollback with the `undo` of its steps, `poll_step`, schedules, `cost`, and in its steps `charge` and `heartbeat`, with `heartbeat_timeout` and a retry's `deadline`. The world is `substantial:wasm@0.1.1`: a module compiled for 0.1.0 runs as before, and one built with this SDK needs a worker of this release.
- In Rust, `c.poll_step(call)` polls a step declared with `#[step]`, so that the source of a poll builds natively and to Wasm.
- `c.child(chain)` gives a run the handle of a child that an earlier run of its chain started, so a loop awaits, cancels or messages after a compression a child it started before.
- `run.changes(cursor)` gives the events a chain recorded since a cursor, through its compressions, retries and resets, and names the runs past their retention.
- `run.snapshot()` gives a run at rest, its messages and the children it waits on as one JSON text, and `sub.import(text)`, `import_` in Python, goes on with it in another namespace or over the copy it came from. Where the two went separate ways it raises `ImportRefused`, which names the event where they part.
- `worker.settle()` serves everything that can be done now, and names the runs another worker holds.
- In Rust, `run.try_with(workflow)` tells whether new code replays a run's history with the same calls and the same values, without running a step or writing.

### Changed

- **Before upgrading, a Redis user restricted by ACL** must be allowed `STRLEN`, `SETRANGE` and `ZMSCORE` on the keys of the namespace: without them its commits and `result` fail.
- `result` reads a run's end, not each of its commits, on Redis stores and on the SQL stores: a client waiting on a run of 100 steps of 2 KB reads 0.2 MB instead of 10.7. On every store, a run that a worker of the same `Substantial` ends returns at once, instead of at the next poll.
- A run lists its messages at most once a second while it commits steps, instead of after each: a run of 10 fast steps makes 13 billed requests on S3 instead of 22. A message or a cancel sent to a run of fast steps may reach it up to a second later, and not at all if the run ends within that second; a run that suspends reads its messages first. Steps slower than a second change nothing.
- A Redis compare-and-set no longer hashes the value in the server, which held every other client meanwhile, and sends only what changed since the value the same worker wrote last: a commit of a run of 800 KB takes 6 ms instead of 16, and adds 4 KB to the server's log instead of the whole run. A store keeps up to 64 MiB of the values it wrote in memory for it.
- The Python host calls the core about four times faster, which takes less processor time for each step on every store. It needs wasmtime 20 or later, instead of 7.
- **Breaking:** Rust's `Error::WaitTimeout` holds `blocked`, the error that blocks the run a `result` waited for: match it as `Error::WaitTimeout { .. }`. In Python and TypeScript `WaitTimeout` has the same `blocked`, and its message names the error.
- **Breaking:** Rust's `Error` has new variants, `RunBlocked`, `NotAtRest` and `ImportRefused`, and may gain others in a later release: a `match` over it needs an arm `_`.
- The history of a Wasm workflow holds the arguments of each step, `args` in `history`: they count in its size.
- Before copying runs with `snapshot` and `import`, upgrade every worker of the namespace: an older one that writes a run drops what a later import of it compares.
- **Breaking:** in a Wasm workflow, `RunEnded` and `RunNotFound`, of a `c.send` for one, are variants of `Error` of their own: code that matched them as `Error::Raised` no longer catches them.
- **Breaking:** a Wasm workflow whose input is a scalar, a string or a sequence does not compile, as in the Rust host: its runs could not start.
- Python and TypeScript refuse a text cut inside an emoji, which a Rust run could not read. It was recorded, and shown as `$invalid`.
- Cloudflare R2 is no longer listed among the S3 stores: it documents no object tag, which every expiry needs.
- The `code_time` of a Wasm workflow counts processor time instead of the clock's, as a Lua script's does: a busy machine no longer blocks a run whose code is within its bound, and a loop of calls that record nothing, such as a start its host refuses, no longer escapes it.
- A bug of a workflow's code blocks its run once the steps that ended before it are recorded, undos included. They ran again at each try, every minute or more often in a script, until the fix: a charge right before an exception was sent again each time, and the undos of a saga too, after which the fixed code went on as if nothing was undone. A fix keeps those steps, as any recorded one; where a saga ran its undos, the fixed code must still leave it by a failure, or the run stays blocked with `NonDeterminism`.
- **Breaking:** in TypeScript, a message and an input, of `start`, a child or `continueAsNew`, refuse a number from 2^53 up to 1e21, or its negative, such as `1e16` or a time in nanoseconds, with `InvalidArgument`: give it as a string. JSON writes it as an integer past 2^53 - 1, and a Python run that carried it on blocked, as did a Rust one that read it as an integer or gave it to a child. A run in progress whose code sends one, or starts a child or continues with one, blocks at its next replay on this release: let it end before upgrading. Step values, published values and results still hold such numbers.
- A Rust program built without the `wasm-runner` feature no longer holds a compiler: a small one takes 8.1 MB instead of 13.8. The core is still compiled when the program is built. Where that compiled core does not load, the program raises an `Error::Module` that names the cause, the platform and what to do, instead of compiling the core at start.
- The Rust crate needs wasmtime 52.0.1 or later, which fixes three advisories of 52.0.0.
- The oldest versions of Rust and of its dependencies that the Rust crates declare are ones their tests pass on: `serde_json` 1.0.105, `serde` 1.0.229, `tokio` 1.51 and `anyhow` 1.0.103 among them. Several crates were declared older than the other dependencies already required.

### Fixed

- In Rust, a workflow whose code passes more than about a hundred values through channels of tokio between two verbs goes on. Its run waited without end.
- In a Wasm workflow, a `Permanent` error returned through `anyhow` is final, as in the Rust host. The step was tried again.
- In a Wasm workflow, a duration that is not a whole number of milliseconds, once taken to the microsecond, raises `InvalidArgument`, as in every host. It was cut to the millisecond below.
- A message no longer goes to a `receive` that the code gave up, dropped by `select!` in Rust or cancelled in Python: it was lost, in the loop the documentation gave as an example. In TypeScript, where a promise cannot be dropped, the reference says how to write that loop. A run in progress that lost a message so is blocked with `NonDeterminism`: cancel it, then reset it to the event before the message with `retry(keep=n)`.
- A saga that goes on after the one around it failed, as beside a step that failed in `Promise.all` or `gather`, ends as any other. Its run was tried again without end, its steps repeated and no block told.
- A saga that fails undoes the steps ended in the sagas still open inside it. They were left done.
- `sleep_until` a time before 1970 fires at once, as any time that has passed, and a sleep past the year 9999 ends then. The run was tried again without end.
- A state of `iterate` that is no JSON object, as a variant without fields of an enum, blocks a Rust run with `NotCompressible` at a compression. It was tried again without end, its steps repeated.
- In Python, an error whose text holds what is not Unicode, as a file name may, is recorded, that part escaped. The step was tried again without end.
- A run failed by `Fail("StepFailed", ..)` is read by its clients and its parent, without a cause.
- Two steps of one name in `export!` do not compile. The first ran in place of the second.
- A Wasm workflow that calls `patched` loads. The runner refused its module with a `ConfigError`.
- A changed workflow that ends before the history of its run does blocks it with `NonDeterminism`, as any call the history does not hold. The run read as suspended while its worker tried it again without end, its log alone telling why.
- In Rust, a message that its handler cannot take blocks the run when it came before `c.handle`, as when it comes after. It ended the run failed for good, or was passed over by code that ignored the error of `c.handle`.
- A drain serves the children its runs create, whatever its `within` and its `concurrency`. With one run at a time, as in the `script` preset under `drain(0)`, a child was left to the next drain.
- Calls made together are answered in the order the code made them, the first time as at every replay. When one of them had its answer at once and another read the store first, such as `result` of a chain already awaited beside a `send`, the first time answered them in another order: two steps started right after them under one name could give each other's value at the next replay, without an error. Two `result` of a chain that does not exist, or one with a timeout beside one of the same ended chain, made together, blocked the run.
- A step in flight when its run passes its budget gives its value at a replay as it did the first time. The replay raised `BudgetExceeded` in its place.
- A message whose entry a crash left behind is not delivered again to the next run of a chain that continued after `dedup_window`.
- A message that a run consumed and that its code did not read before it continued as new goes to the next run, for the latest 1,000 of them within 4 MiB. It was lost, when a `receive` came only in a later turn of an `iterate` that had compressed meanwhile.
- A worker slow to finish a continuation no longer deletes the marker by which `runs` lists the next run, which stayed unlisted while it waited on messages.
- In Rust, a workflow suspended in a `wait_until`, or with a handler, whose closure holds a child or its context, no longer leaves its replay in memory at each wakeup.
- `create` and `open` no longer refuse a sound store, with "the store accepted two creates", when the connection drops while they probe it.
- A Redis Sentinel or cluster store no longer fails with a `ConfigError` on "no AOF" when it meets a former primary that is loading its new primary's data: it asks again for the primary.
- A Redis store no longer fails with a `ConfigError` on "no AOF" when it meets a server that has just started and still reads its data: it asks again.
- In Rust, a `rediss://` URL no longer panics in a crate built with the `redis` feature and without `s3`.
- `history` gives every double of a value as it was recorded: about one in five came back as its neighbor, `12.393315929284109` for `12.393315929284107`, in every host. So did the values a Wasm workflow in Rust reads, its input, messages and step values: build it again on this release. The Rust crate asks for exact doubles itself, instead of relying on a dependency that does.
- In Python and Rust, `start`, a child's start and `continue_as_new` refuse an input holding a double from 2^53 up to 1e21, such as `1e16`, with `InvalidArgument`: canonical JSON writes it as an integer past 2^53 - 1, and the run blocked at the first call that carried it on.
- A `file:` store keeps the value of each key's latest version alone, not those of the last ten minutes: a run given 100 messages of 1 KB takes 0.13 MB instead of 6.1. Processes of 0.6.2 and of this release may share a directory.
- Each `create` and `open` of a `file:` store left four files for ten minutes or more: it now leaves none.
- The TypeScript stores copy the bytes of a Node `Buffer` they are given, which its owner may write again before the store sent them.

[0.7.0]: https://github.com/zifeo/substantial/compare/v0.6.2...v0.7.0

## [0.6.2] - 2026-12-23

Substantial 0.6.2 ships the TypeScript host on npm with what 0.6.1 brought to crates.io and PyPI.

### Fixed

- The TypeScript host of 0.6.1 did not reach npm, whose release step failed: 0.6.2 is its first release there after 0.6.0. The Rust crates and the Python host are those of 0.6.1.

[0.6.2]: https://github.com/zifeo/substantial/compare/v0.6.1...v0.6.2

## [0.6.1] - 2026-12-21

Substantial 0.6.1 upgrades the dependencies of every host, supports Python up to 3.15, and ships the TypeScript host on npm.

### Changed

- The Rust crate is built on wasmtime 52, which needs Rust 1.98 or later, and on `serde_jcs` 1.0, and needs `aws-sdk-s3` 1.166, `aws-credential-types` 1.4 and `redis` 1.8.5 or later. A program that gives the Wasm runner its own wasmtime types needs wasmtime 52 too, or the one `substantial::wasm::wasmtime` re-exports.
- The Python host supports Python 3.12 to 3.15.
- The TypeScript host is published on npm as `substantial`, and no longer on JSR: install it with `npm install substantial` or `deno add npm:substantial`, and import from `substantial` instead of `@substantial/substantial`.

[0.6.1]: https://github.com/zifeo/substantial/compare/v0.6.0...v0.6.1

## [0.6.0] - 2026-12-13

Substantial 0.6.0 interrupts a step attempt when its run is cancelled, starts a worker again when its loop dies, and lets a Rust crate that only uses memory and directory stores leave the AWS SDK out of its build.

### Added

- A cancel interrupts the step attempt its run is in, in every host: the attempt is abandoned as past its timeout, its outcome never recorded, and its call raises `Cancelled`; an undo in flight still runs to its end. The worker learns of it from the listings it already makes, within `max_idle`, at once on a store whose listings wait, and the run consumes it before its messages not yet handed to the replay. A step its runtime cannot stop, a thread, ends at its next `heartbeat()`, which raises the new `Abandoned` once its attempt is abandoned, by a cancel, its timeout or the worker leaving.
- The `s3` feature of the Rust crate, one of its default features, holds the `s3://` and `b3://` stores and the AWS SDK they are built on, so nothing changes with the default features. A crate that only uses memory or directory stores sets `default-features = false` and builds neither the SDK nor its dependencies; built without it, an `s3://` or `b3://` URL raises `ConfigError` stating that the crate was built without the `s3` feature.

### Changed

- **Breaking:** Rust's `s::heartbeat()` returns `Result<()>`, an `Error::Abandoned` once its attempt is abandoned: call it as `s::heartbeat()?`.
- **Breaking:** a cancel's due entry carries a tag of its own in its key, which a worker of a release before 0.6.0 does not read: a cancel sent while such a worker drives its run is lost if that worker ends the run. Stop every worker of an earlier release on a namespace before a client or a worker of 0.6.0 sends cancels there.
- A worker at its `concurrency`, or draining with runs in progress, lists each workflow it serves once per `max_idle`, as an idle one does, so that a cancel reaches its steps in flight; it starts no run from those listings.
- A worker whose loop dies once it has answered a scan or begun a replay starts a new loop at once under a new id, in every host, instead of staying dead; the runs it held are taken over after their lease expires, as after a crash. Each death still logs its error and fails the `result` waits in progress. A loop that dies before that, such as on a `ConfigError` at start, leaves the worker dead, and only then is `error` set and `alive` false, so a readiness probe reading them passes across a restart.

[0.6.0]: https://github.com/zifeo/substantial/compare/v0.5.1...v0.6.0

## [0.5.1] - 2026-12-09

Substantial 0.5.1 lets a run that waits on its children linger in its worker, resumed at its next wakeup with no read of its head and no replay, and creates a run started beside its worker with that worker's lease.

### Added

- Linger: a workflow's `linger`, or a worker's, keeps a suspended run's code paused and its lease in its worker for that long, so its next wakeup within it, such as a child's end, resumes the code with no read of its head and no replay; `lingering` bounds the runs a worker keeps so, 1,000 by default. A run started through the `Substantial` of a worker that serves it, and a child its worker serves, are created with that worker's lease when it has room under `concurrency`, so a job start takes 6 sequential writes and no read. `run.holder()` names the worker holding a run, by `worker.id`.

### Fixed

- A Redis store that finds its Sentinel or Cluster primary with no replica online, or short of a `WAITAOF`, asks again which node is the primary and counts its replicas at its next attempt. It kept that primary and its count for up to 10 s, so its retries failed on the old count even once the replicas were back, or after a failover had promoted another node.

### Changed

- A Rust client's refused Redis password raises a `StoreError` that carries the server's `WRONGPASS` answer, from the Redis client 1.8.4 on, instead of `Password authentication failed`.

[0.5.1]: https://github.com/zifeo/substantial/compare/v0.5.0...v0.5.1

## [0.5.0] - 2026-12-03

Substantial 0.5.0 makes the three hosts decide alike: a duration, a namespace or a key one host took and another refused, or read otherwise, is now refused by all of them, and `h3://` result waits read the head from their listing.

### Added

- On `h3://`, a `result` wait reads each commit of the chain's head from the listing it holds, which carries the head's body up to 64 KiB, instead of a GET after each listing.

### Changed

- **Breaking:** a duration that, taken to the microsecond, is not a whole number of milliseconds raises `InvalidArgument` wherever it is given, to a verb, a retry policy, a setting or a client wait, instead of being truncated (Python, Rust) or rounded (TypeScript). In Python, a duration of NaN or infinity raises `InvalidArgument`.
- **Breaking:** each component of an `s3://` or `h3://` namespace, as the URL writes it, matches `[A-Za-z0-9._-]+`, `.` and `..` excepted, and any other raises `ConfigError`: hosts encoded such components differently, so one URL named different prefixes.
- **Breaking:** the key given to `publish` is checked as other keys, raising `InvalidArgument` that states the rule, and Rust's `Workflow::new` and `Workflow::without_input` panic on a name outside the rules instead of failing at start.
- A Redis `db` or `replicas` past 4294967295 raises `ConfigError` in Python and TypeScript, as in Rust.

### Fixed

- Python opens as many Redis connections as it needs: redis-py 8 capped its pool at 100 and failed past it.
- TypeScript's S3 client no longer reads `~/.aws/config` or `AWS_CONFIG_FILE`, which could add an app id to its user agent.
- TypeScript's `result(timeout=)` raises `WaitTimeout` at the deadline, abandoning the read in flight and its retries, and tells the observer nothing of the operations it abandoned.
- After a continuation of `iterate`, TypeScript starts the loop from the carried state alone, instead of merging it into the initial one, and Python rebuilds the nested dataclasses of a dataclass state.
- TypeScript tells a replay that blocks as `Replay` with `end = "blocked"`, as Python and Rust do.
- Rust raises `InvalidArgument` for an initial `iterate` state that is not JSON, as Python and TypeScript do.

[0.5.0]: https://github.com/zifeo/substantial/compare/v0.4.1...v0.5.0

## [0.4.1] - 2026-11-23

### Fixed

- Opening a Redis store during a Sentinel or Cluster failover no longer fails with `ConfigError` "has no WAITAOF" when the primary is demoted between the connection's checks: the node is checked again, and a replica is a failover in progress that the store retries.

[0.4.1]: https://github.com/zifeo/substantial/compare/v0.4.0...v0.4.1

## [0.4.0] - 2026-11-23

Substantial 0.4.0 keeps each chain in one object, its head, rewritten at every commit, and lets the store expire ended runs. It does not read the namespaces of 0.3: start it on a new namespace.

### Added

- Blocked runs: a run whose code lets out an error that is not a recorded outcome, or whose history no longer matches its code, is blocked instead of failed. Nothing is recorded, the worker logs a warning and tries the run again with a backoff, 1 s to 1 min in `script` and 10 s to 10 min in `service`, until a deploy fixes or rolls back the code. `status` reads `blocked`, and `runs` lists the run as waiting on `blocked` with its error.
- `s.Fail(type, message)` (Rust `s::Error::fail`, TypeScript `s.Fail`) ends a run failed on purpose.
- History limits: a run whose history passes 128 MiB or 100,000 events, whose replay consumes more than 10,000 messages, or whose continuation would carry more than 100,000 message ids, ends failed with the new `HistoryTooLarge`, and a commit past 80 % of a limit logs a warning once.
- `c.patched(id)` tells a run that reaches a change with the new code from one that replays a history recorded before it, in every host and in Wasm workflows.
- `c.iterate(..., upgrade=True)` and `c.schedule(upgrade=True)` continue a loop at its next boundary into the highest version of its workflow the worker serves, and `sub.schedule` with a newer version moves the running schedule instead of raising `RunExists`.
- `c.start(..., abandon=True)` (TypeScript `{ abandon: true }`, Rust `.abandon()`) starts a child that goes on after its parent ends.
- `sub.start(..., message=)` sends a message to the chain once the run is created or found.
- `run.retry(keep=n)` resets an ended run, completed, failed or cancelled, to its first `n` events and runs the code live from there.
- `Retry(deadline=)`: no attempt of a step starts once its deadline passed since the first attempt started.
- A worker whose clock is behind a run's last segment by more than `claim_skew` leaves the run to another worker and logs an error.
- The observe events `Blocked`, `NearLimit` and `Skewed`, and the `Replay` end `blocked`. `Skewed` names the chain in `run` and its current run in `current`.
- Heartbeats: `s.heartbeat()` inside a step, with a `heartbeat_timeout` on the step or its workflow, past which the attempt times out with `StepTimeout`.
- `s.testing.replay` replays recorded runs of a store against new code without writing to it, and reports each run as matched, diverged or ended.
- `history()` holds `patched` events, and a `step_retry` event says `deadline` when the deadline stopped the retries.
- The store contract has six operations in every adapter of every host: an exclusive create, a compare-and-set naming an ETag, a get answering the ETag, a list, a delete, and an expiry in whole days that every write carries.
- `Substantial.create` and `open` probe the store: a second create of a key must answer `exists`, a compare-and-set naming an ETag the key never had must answer `mismatch`, and so must one naming the ETag of a deleted key. A store failing a probe is refused with `ConfigError`. Each `create` and `open` probes keys of its own, `probe/<id>/` under a random lowercase ULID, written with an expiry of 1 day and deleted after the probes, so processes opening one namespace at once never refuse a healthy store.
- Every run stays readable by its id while it is kept: `status`, `result` and `history` of a run its chain continued read its archive, and those of a later run go through its pointer to its chain.
- A child's end or a cancel that reaches a chain past its retention, or a run that took its id since, is ignored without harm: a chain consumes the end only of a child it started and whose end it has not consumed, and a parent's cancel reaches only a live child whose head names it. A run that took an expired parent's id and starts the same child adopts it and gets its end, even when the child ended before.
- A divergence blocks the run whatever the code does with it: code that catches it, an `except Exception` or a `catch` that then raises `Fail`, still leaves the run blocked, not failed.
- On `s3://` and `h3://`, a worker checks at start that the bucket has a lifecycle rule for its retention, for each of its workflows' and for 1 day, the expiry of the probe keys a crash during `create` or `open` leaves, and dies with a `ConfigError` holding the JSON of the missing rule. The check needs `s3:GetLifecycleConfiguration`, and adding the rule `s3:PutLifecycleConfiguration`.
- The price `cas`, 5,000,000 nano-USD per 1,000 requests in the AWS table as a PUT, required with the other prices; the budget meter `cas`; and `cas` in `Cost` and its meters.

### Changed

- Errors that are not a recorded outcome block the run instead of failing it: `NonDeterminism`, a user exception, a result, message or loop state JSON cannot hold (`InvalidArgument`, `MessageDecode`, `NotCompressible`), a result or a continuation's input or state past 64 MiB (`ValueTooLarge`), a `ConfigError` of a schedule, and a Wasm workflow that traps. A run fails only with `Fail`, `StepFailed`, `BudgetExceeded`, `RolledBack`, `UndoFailed`, `HistoryTooLarge`, `RunFailed`, `WaitTimeout`, `RunNotFound` or `RunEnded`.
- Rust: an `anyhow` error a workflow returns blocks its run, `Error::failed` is renamed `Error::fail`, and `Retry` gains the field `deadline`, so a struct literal of it needs `deadline: None`.
- A Wasm workflow's unmatched failure of type `Json`, `InvalidArgument` or `NonDeterminism` blocks its run, and any other ends it failed as `Fail`.
- A continuation that names its own workflow with a version continues into that version.
- A run's end, completed or failed as well as cancelled, cancels its children still running but those started with `abandon`, with the reason `the parent run <run> completed` or `the parent run <run> failed`.
- A worker leases a run only as its replay is about to start its first step attempt: a wakeup that runs no step writes no lease, and a run in such a replay reads `suspended` or `pending`, not `running`.
- A commit sends its independent creates and deletes together, which saves round trips, not operations.
- `Substantial.create` and `open` refuse an S3 directory bucket with `ConfigError`, as its listings are not in byte order. Bucket versioning is optional on `s3://` and `h3://`: the adapters read no versioning, and the reference gives the lifecycle rules that bound what a versioned bucket keeps.
- **Breaking:** the store layout 3, the head layout. A chain's current run lives whole in one object, its head, rewritten by a compare-and-set at every commit; a continuation archives the run before and points the next run's id to its chain; a lease lives in the head; a message is an entry of its chain's queue holding its body, due at once whatever its sender's clock; published values live in the head, readable once the commit that recorded them lands. A namespace of Substantial 0.3, of layout 2, is refused with `ConfigError` and never read: there is no migration.
- **Breaking:** the store removes an ended run by expiry, at least its retention after its own end, whatever its children do, and at most 2 days after that, and no worker collects anything. On `s3://` and `h3://` each retention in use needs a lifecycle `Expiration` rule filtered by the namespace's prefix and the tag `substantial-retention=<d>d`.
- **Breaking:** `retention` is whole days from 1 to 36,500, 30 in both presets: Python `retention=30`, TypeScript `retention: 30`, Rust `.set("retention", "30d")` and `Workflow::with_retention(30)`. Any other value raises `ConfigError`.
- **Breaking:** the tombstone is gone. An id is refused to a new start exactly while its run is kept, and starts a new run once the run was removed. `RunExists` and `RunNotFound` lose `collected` and `until`, and a `RunNotFound` failure's details hold only `run`.
- **Breaking:** the settings `snapshot_every`, `tombstone`, `retention_min` and `recheck` are gone.
- **Breaking:** the file store keeps a key as a directory of numbered versions, each with a 24-byte header holding its expiry and its key's incarnation, written by `link()` alone in every host, so the three hosts share one directory and a directory written by 0.3 is not read.
- **Breaking:** `h3://` sends `x-herald-wait-seconds` and `x-herald-wait-etag`, and reads `x-herald-listing-etag`: a server that answers only the `x-substantial-*` names fails every waiting listing.
- Runs make fewer requests: a commit is one compare-and-set of the head, a wakeup reads one object or none on the worker that wrote the head last, and an end leaves no entry to collect. A budget in requests counts the `cas` requests among them.
- The Redis failover tests drive the writers by counts of acknowledged creates, not durations, and check that creates are acknowledged again after the promotion, on a cluster once the killed node rejoins.
- A waiting `result` on `h3://` and Redis holds a waiting listing of its chain's head, which returns as soon as the head is rewritten: a Redis page's etag covers each key's ETag, kept in the namespace's hash `{<ns>}:t`.

### Removed

- The coverage workflow.

[0.4.0]: https://github.com/zifeo/substantial/compare/v0.3.0...v0.4.0

## [0.3.0] - 2026-11-21

Wasm workflows on the Rust worker, and every host refusing what another would read otherwise. See the [README](https://github.com/zifeo/substantial/blob/v0.3.0/README.md).

### Added

- Wasm workflows: a workflow compiled to a WebAssembly component of the world `substantial:wasm/module` (`wit/workflow.wit`) runs on a Rust worker, which loads it from its bytes, when it starts or later, so its code ships without a rebuild of the worker. The Rust crate's `wasm-runner` feature loads and replays it with wasmtime, under `substantial::wasm`, and the crate `substantial` itself, built for `wasm32-unknown-unknown`, writes it with the API of the Rust host: `#[s::workflow]`, `#[s::step]`, `s::export!`, `c.sleep`, `c.receive`, `c.send`, so one source builds both as a native workflow and as a Wasm workflow. A Wasm workflow has no network, clock or filesystem: its workflow code calls only Substantial's verbs, and its steps only the interfaces the embedder adds, sync or async. An embedder may also call exports of its own beside the workflow, run a module its own workflow chooses with `Module::run`, and gives each module its bounds: a memory per instance and a time for its workflow code between two waits, past which it traps with `WasmTrap`.

### Changed

- Every host refuses a value JSON cannot hold as it is instead of writing it as another value: Python a dict key that is not a string and a tuple, which it wrote as a list, TypeScript a `Date`, a `Map` or any object that is not plain, `undefined` inside an object or an array and a hole of a sparse array, before any `toJSON`, and Rust a NaN or an infinity.
- A client's `send` refuses a message name starting with `substantial.`, as a workflow's does, and every host refuses a step name starting with `substantial.`.
- `sub.schedule` sends its config with the id `schedule-<revision>-<digest>`, and a run that receives two configs of one revision fails with `ConfigError` instead of dropping the second.
- Rust fails a run whose message handler panics with `MessageDecode`, as Python and TypeScript do for a handler that raises.
- TypeScript stops a diverged replay's attempts, as Rust and Python do, and prints its end warning without a `substantial: ` prefix.
- Rust's ULIDs carry past the random bits of a millisecond into its time, as Python's and TypeScript's do, instead of panicking.
- Substantial runs on Linux and macOS, and on Windows through WSL. The Rust crate no longer compiles for native Windows, as a worker listens to SIGTERM.
- Python and Rust refuse an integer past 2^53 - 1 in every value, as in inputs, since TypeScript would read it rounded.
- Rust raises `InvalidArgument` for a message or a published value JSON cannot hold, and fails a run whose loop state does not serialize with the new `NotCompressible` variant, as Python and TypeScript do.
- `receive` and `handle` refuse a message name outside the naming rules with `InvalidArgument` stating the rule, in every host, and Rust checks an inline step's name against the full rule.
- A Python message handler that returns an awaitable fails the run with `MessageDecode`, as a TypeScript one returning a promise does.
- Every host refuses a duration past 2^53 - 1 milliseconds with `InvalidArgument`, as TypeScript did: in Rust, a longer sleep or timeout stopped the worker instead of failing its run.

[0.3.0]: https://github.com/zifeo/substantial/compare/v0.2.0...v0.3.0

## [0.2.0] - 2026-11-17

A new version, not compatible with 0.1.0: a Rust core in WebAssembly with Rust, Python and TypeScript hosts. See the [README](https://github.com/zifeo/substantial/blob/v0.2.0/README.md).

### Added

- Durable workflows over memory, file, S3 and Redis stores.
- Live runs, history and retry.
- Cost, charges and budgets.
- Observe events.
- Awaiting any chain, child cancel, receive with timeout, and polling.
- Schedules with backfill, and draining workers.

### Changed

- The store layout 2 is not compatible with the namespaces of 0.2.0-beta.1 and 0.2.0-beta.2: drain them with the old version and start on a new namespace (see [docs/interfaces.md](https://github.com/zifeo/substantial/blob/v0.2.0/docs/interfaces.md)).

[0.2.0]: https://github.com/zifeo/substantial/compare/v0.1.0...v0.2.0

## [0.2.0-beta.1] - 2026-11-02

A new version, not compatible with 0.1.0, for Rust, Python and TypeScript. See the [README](https://github.com/zifeo/substantial/blob/v0.2.0-beta.1/README.md).

[0.2.0-beta.1]: https://github.com/zifeo/substantial/releases/tag/v0.2.0-beta.1

## [0.1.0] - 2025-01-05

### Added

- Utilities on the `Context` object ([#10](https://github.com/zifeo/substantial/pull/10)).
- Advanced filters ([#11](https://github.com/zifeo/substantial/pull/11)).

[0.1.0]: https://github.com/zifeo/substantial/compare/v0.0.1...v0.1.0

## [0.0.1] - 2024-10-26

[0.0.1]: https://github.com/zifeo/substantial/releases/tag/v0.0.1
