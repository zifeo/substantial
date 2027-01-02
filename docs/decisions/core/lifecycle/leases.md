# Leases and takeover

Part of [a run's lifecycle](../lifecycle.md). A lease keeps two workers from doing the same work, but it is not a lock: the commit point is the write of the chain's head ([Commit](../commit.md)), so a paused worker that wakes past its lease loses its commit.

**§ <a id="bwqm3kjas">bwqm3kjas</a> A worker's lease on a run lives in the chain's head.**

- (a) The runs of a worker that crashed are taken over within `claim_ttl` plus `claim_skew` of its last lease or renewal, by the workers serving them.

A replay whose lease was taken over is stopped; from a host it reads as a replay whose commit lost ([Commit](../commit.md)).

A job started and run by one process, a parent and its child served by the same worker, spends two of its sequential writes on leases. A head created for a run its creator's worker takes at once carries that lease from its creation; a head created for a run no worker takes at once carries none, so no worker waits on a lease nobody uses.

**§ <a id="zt6k8eyhy">zt6k8eyhy</a> A run whose head is created where a worker takes it at once carries that worker's lease from its creation, and its first step takes no lease of its own.**

- (a) ~~A worker takes a run at once when it serves the run's workflow and version, is not leaving, and has room for it under `concurrency`.~~

- (b) The heads a worker creates for children by its own runs' effects, and the head a `start` creates through the `Substantial` of a worker that takes the run at once, carry that worker's lease.

A pipeline parent woken by each child's end reads its head, takes a lease, replays its whole history and commits each time. When a deployment routes every wakeup of a chain to one process, that process can keep the run's code paused in memory between wakeups instead. The lease stays a hint and the due entries and rest markers stay as they are, so a crash loses only what is in memory.

- (c) A worker takes a run at once when it serves the run's workflow, is not leaving, and has room for it under `concurrency`.

**§ <a id="nq3jsk76s">nq3jsk76s</a> While a run lingers, for its workflow's `linger` after each suspension, its worker keeps its lease and its paused code, and resumes that code at the run's next wakeup without reading its head, writing a lease or replaying its history.**

- (a) A worker keeps at most `lingering` runs lingering, and lets the run lingering longest go first.

- (b) When a run's `linger` ends, when its worker leaves, and when its worker's drain ends, the worker lets the run go, its lease cleared.

- (c) While a run lingers, a worker that finds one of its wakeups leaves it until the lease expires or its worker lets it go.

- (d) If another writer changed the head of a lingering run, then its worker drops the paused code and the run is read again at its next wakeup.

`run.holder()` tells a deployment where to route a run's wakeups.

**§ <a id="e7ebw8rxp">e7ebw8rxp</a> `run.holder()` names the worker whose lease on the chain's head is live, by the `id` of that worker, else none.**
