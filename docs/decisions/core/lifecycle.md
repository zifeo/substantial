# A run's lifecycle

This is the path of a run through the store, as the core plans it: start, due entry, scan, lease, replay, commit, effects, suspension, wakeup, end and expiry ([Architecture](../../architecture.md#how-it-works)). The host performs each operation, runs the code and keeps time; which operation comes next is the core's, the same for every host ([one-core](../hosts.md)).

## Start

A start is durable when it returns and deduplicated by the id the caller picks, so a webhook route is idempotent as long as its provider retries until it gets a 2xx and its ids are stable ([Integration](../../integration.md#what-start-and-send-guarantee), "Durable", "Deduplicated"; I-17).

**§ <a id="jbkv4v0we">jbkv4v0we</a><a id="ct862686r"></a> A start creates the chain's head `runs/<id>` by an exclusive create, then its due entry, so when it returns both exist in the store.**

- (a) ~~A start whose id was already started for the same workflow, version, input and budget returns that run while it is kept, and creates its due entry again, so a start that stopped halfway is completed.~~

- (b) ~~A start whose id was started with another workflow, version, input or budget raises `RunExists`.~~

- (c) ~~From a chain's collection and for its tombstone after, a start of its id raises `RunExists` whatever the input, with `collected` and `until`, and withdraws the `start` it created.~~

- (d) ~~A start whose id was already started for the same workflow, version, input and budget returns that run while it is kept, and creates its due entry again while no worker has committed for it, so a start that stopped halfway is completed.~~

- (e) The id of a chain's first run stays taken while the chain lives, and a start of an id whose run was removed starts a new run.

- (f) A start whose id was started with another workflow, input or budget raises `RunExists`.

- (g) A start whose id was already started for the same workflow, input and budget returns that run while it is kept, and creates its due entry again while no worker has committed for it, so a start that stopped halfway is completed.

## The queue

There is no broker, no server and no queue service: a wakeup is an empty key sorting by time under its workflow, a message a key holding its body, and the workers serving a workflow share its due entries, nothing splitting them ahead, each listing all of them, the chain's head deciding which replay stands ([Architecture](../../architecture.md#several-workers)). A chain keeps its key through its continuations, so its entries are named by the chain, not by the run.

Its keys, and how the workers serving a workflow list them, are in [d9vmk6y6y](lifecycle/queue.md#d9vmk6y6y).

**§ <a id="qsw5w98x3">qsw5w98x3</a> An idle worker scans every workflow it serves once per `max_idle`, its first idle wait a phase drawn below `max_idle` from its seed, so workers started together do not list in step.**

- (a) A wakeup the worker saw come due, a timer or a retry, starts a scan at its time.

- (b) ~~A collection or a tombstone's end sets no timer: the first scan after it is due serves it.~~

- (c) On a store whose listings wait, the worker also holds a waiting listing per workflow, which returns as soon as an entry lands, and still lists once per `max_idle`.

- (d) **Retired.**

## Leases and takeover

A lease keeps two workers from doing the same work, but it is not a lock: the commit point is the write of the chain's head ([Commit](commit.md)), so a paused worker that wakes past its lease loses its commit.

Where the lease lives, and when a crashed worker's runs are taken over, are in [bwqm3kjas](lifecycle/leases.md#bwqm3kjas).

**§ <a id="rb377j7db">rb377j7db</a> An agent replays at most `concurrency` runs at once, and due runs wait while every replay slot of every worker is taken.**

It bounds replays, not steps: a replay's steps all run (Integration, "It bounds replays, not steps").

**§ <a id="ywes67t3h">ywes67t3h</a><a id="bv0addfga"></a> An agent told to shut down starts no new replay, and the runs it leaves keep their wakeups for another worker, their leases cleared.**

## Draining

A service whose runs are all on a schedule, or that tolerates minutes of delay, can do without a worker running all the time: a CronJob starts a pod every few minutes, whose worker drains what is due ([Integration](../../integration.md#a-worker-run-by-a-kubernetes-cronjob); I-18).

**§ <a id="m2284agp0">m2284agp0</a><a id="d0pe2x8ey"></a> A draining agent scans every workflow it serves once, takes only entries due by its horizon, and stops once no run is in hand, no scan is in flight, and no wakeup it listed or created, nor the end of a skipped run's lease, comes by the horizon.**

- (a) It serves the children and messages its own runs create, and the runs of a crashed worker whose lease expires by then.

- (b) Its listings are its scans alone, so between two drains a namespace costs nothing.

- (c) A run due after the horizon is left to the next drain.

- (d) When nothing else is left by its horizon, it lets its lingering runs go, their leases cleared, and stops.

## Replay and commit

**§ <a id="t916k65mb">t916k65mb</a> A store operation of a worker that still fails after its adapter's retries is issued again up to `op_retries` times, then the replay is dropped and the due entry stays for a later wakeup.**

- (a) The dropped replay's lease is cleared, yet the run is tried again only once `claim_ttl` passed, not at the worker's next scan.

**§ <a id="wkryj60b0">wkryj60b0</a> With `commit_every` 0, a step's outcome is committed before the next step starts or the run waits, and a step before a suspension or the end lands in that commit.**

Its successor is [f91jrjyjy.b](#f91jrjyjy).

## Ends and chains

A run's history grows with every step, and every wakeup reads and replays it, so a loop continues as a new run of its chain carrying only its state (I-12). A chain is a run and every run it continued into, under its first run's id.

What a continuation carries ([er426j04s](lifecycle/chains.md#er426j04s)), how every run is read by its id ([fw4aw2ath](lifecycle/chains.md#fw4aw2ath)) and how an end reaches the runs awaiting it ([b671y1g4v](lifecycle/chains.md#b671y1g4v)) are in [Chains, reads by id and ends](lifecycle/chains.md).

## Cancellation

A cancellation is visible to the code, which may catch it and still run steps or a rollback, and undos are never cancelled, so a rollback or a saga goes on to its end (I-13).

**§ <a id="vmk2ydwta">vmk2ydwta</a> A cancel is the message `substantial.cancel`, and the run raises `Cancelled` at every call it is blocked on, then ends cancelled whatever its code does after.**

- (a) ~~A run that never waits, a loop of steps, sees the cancellation after its next step is recorded.~~

- (b) A step waiting for its retry raises `Cancelled`, and undos run to their end.

- (c) A cancel that reaches the replay in which a timer fires wins, and the run ends cancelled.

- (d) ~~A step attempt already running when the cancel lands runs to its end: its outcome is recorded and returned to the code.~~

A step left to run after a cancel keeps its worker busy for a result no one wants, such as a long transcription on a GPU, so a cancel interrupts it, an extension of the calls a cancel already resolves rather than a change of them. A cancel's due entry is tagged apart from other messages, so a worker learns of it from the listings it already makes, a full worker's included. A worker at its `concurrency` lists only the first page of due entries, so a cancel behind a longer backlog reaches its run when the run's step ends or a slot frees.

- (e) ~~A cancel reaches a run whose replay is in progress at its worker's next listing of the run's workflow, within `max_idle`, or at its next commit if sooner, unless more than a page of due entries sorts ahead of it on a worker at its `concurrency`.~~

- (f) A step attempt running when a cancel reaches its replay is abandoned, its outcome never recorded, and its call raises `Cancelled`; an undo in flight runs to its end.

- (g) A cancel that reaches a replay in progress is consumed before the run's messages not yet handed to that replay, even ones sent before it.

Commits that follow each other faster than one a second share one look at the run's messages ([bte3wkz77](messages.md#bte3wkz77)), so a cancel waits for that look rather than for the next commit.

- (h) A cancel reaches a run whose replay is in progress at its worker's next listing of the run's workflow, within `max_idle`, or at the first commit a second after the last look at its messages if sooner, unless more than a page of due entries sorts ahead of it on a worker at its `concurrency`.

A child left running by a parent that ended keeps working, and spending, for a result no one awaits, so every end cancels the children still running. A child that must outlive its parent, a job a request only kicks off, says so where it is started.

**§ <a id="fca4h4ker">fca4h4ker</a> A run that ends, completed, failed or cancelled, cancels its children still running but those started with `abandon`, and a child its parent does not cancel goes on after its parent ends; a blocked run has not ended.**

- (a) **Retired.**

- (b) The cancel's reason is the parent's own for a cancelled parent, else `the parent run <run> completed` or `the parent run <run> failed`.

## Retry

After fixing the code or once an outage is over, a failed chain is run again with its recorded steps kept, and a step whose effect was half done keeps its idempotency key (I-17 "`retry` runs a failed chain again").

**§ <a id="vb6krfmej">vb6krfmej</a> `retry` starts a new run of a failed chain that replays the failed run's history without its failure: recorded steps return their values, the failed step runs again from its first attempt, and its `start` names the first run of its line of retries, whose step keys it keeps.**

- (a) Only a chain whose last run failed, neither by a `rollback` nor after a saga ran undos, is retried; one that completed, was cancelled or has not ended raises `InvalidArgument`.

- (b) Retries of one failed run, concurrent or repeated, start one run, and a second retry with another budget raises `InvalidArgument`.

- (c) ~~The retry runs the failed run's workflow version and has no parent.~~

- (d) A chain its retention removed raises `RunNotFound`.

A run whose failure ran undos is refused: the retry would give back the recorded results of steps whose effects were undone, and running them again would reuse their step keys (I-17).

- (e) The retry runs the failed run's workflow and has no parent.

## Status

**§ <a id="f91jrjyjy">f91jrjyjy</a><a id="gt35c42xy"></a> ~~`status` is `pending` while no replay committed and no lease is held, `running` while a worker holds a live lease, `suspended` while the run waits on time or messages, then the run's end, and an ended run never reads `running`.~~**

- (a) ~~A run that continues as new reads as its own state until its end is written, then the chain reads as its next run.~~

- (b) ~~A run a worker took reads `suspended`, not `pending`, even when its first replay recorded nothing.~~

Struck for [b72fmqrm4](#b72fmqrm4): a lingering run holds a live lease while it waits.

**§ <a id="b72fmqrm4">b72fmqrm4</a> `status` is `pending` while no replay committed and no lease is held, `running` while a worker holds a live lease to run the run's steps, `suspended` while the run waits on time or messages, lingering or not, then the run's end, and an ended run never reads `running`.**

- (a) A run that continues as new reads as its own state until its end is written, then the chain reads as its next run.

- (b) A run a worker took reads `suspended`, not `pending`, even when its first replay recorded nothing.

Between two commits of a running replay a run may read `suspended` for a moment (I-17).

**§ <a id="hnjtggsx7">hnjtggsx7</a> A `result` wait polls its chain's head, one get per poll, through every continuation, until the head holds the chain's end.**

- (a) A wait whose chain's head is removed raises `RunNotFound`, so a wait on a chain its retention removed ends.

**§ <a id="aje6w67f3">aje6w67f3</a> `runs` lists a workflow's queue, `blocked/`, `due/` and `rest/`, and reads the head of each chain it finds once, so it lists each live run once, by its earliest wakeup, with what it waits on, and skips a chain that ended or was removed.**

An entry or a marker may outlive its run's end, left by a crash or a lost race, so `runs` reads each chain's head before it lists the run (I-17).

## Expiry

The store removes an ended run by an expiry written with it, so no worker collects anything ([Expiry](lifecycle/expiry.md)).

How long a run is kept is [a1ys7at7p](lifecycle/expiry.md#a1ys7at7p), and what a removed chain answers [qkh68yrf1](lifecycle/expiry.md#qkh68yrf1).

An id is refused exactly while its run is kept ([jbkv4v0we](#jbkv4v0we)), so no tombstone is needed.
