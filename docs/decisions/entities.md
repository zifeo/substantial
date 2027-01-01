# Entities

An approval belongs to the revision a reviewer saw. Two reviewers in different processes must agree on the current revision and on the effect of retrying a request whose answer was lost. A workflow can finish while the repository still exists.

**§ <a id="wsaa51a3v">wsaa51a3v</a> An entity keeps its identity and state across clients and runs by namespace, entity name and business key.**

A status page needs a view of a single committed revision, even while a command prepares a change.

**§ <a id="vdxb2d0qh">vdxb2d0qh</a> A query reads one committed state, or the initial state before the first command, and leaves the entity unchanged.**

A command computes a proposed change locally. It may compute again after contention, so external actions belong in steps.

**§ <a id="y8tgynm7h">y8tgynm7h</a> Successful commands on one entity take effect in a single order, each committing its state and reply together, independently of other keys.**

After a lost reply the caller must be able to recover it without applying the command twice, including after later changes.

**§ <a id="yds1jy3mw">yds1jy3mw</a> A repeated request ID on the same entity returns the original reply for the same command and input and rejects a different command or input.**

- (a) Where replies have a retry window, recovery requires a request ID still within that window.

- (b) The original input includes any revision precondition.

A reviewer may spend time considering a revision while another writer replaces it.

**§ <a id="ew6qe0x4m">ew6qe0x4m</a> A command conditional on a revision can first take effect only on that revision. A retry with the original precondition recovers its committed reply even after later changes.**

- (a) Where replies have a retry window, the original precondition allows recovery only while the request ID is valid.

Readers need to inspect a finished object while late writers must leave it alone.

**§ <a id="sk2fjszdq">sk2fjszdq</a> A closed entity remains readable during retention and accepts only replays of commands already committed.**

A caller may lose a reply just before its record expires. An old operation must never turn into a fresh write when its receipt disappears.

**§ <a id="hq7qdncxv">hq7qdncxv</a> For an entity with bounded replies, the request ID fixes the start of its retry window. After that window a repeat is rejected even when its receipt is gone.**

A change to a deployment must not shorten an existing object's life.

**§ <a id="wbcq2mqag">wbcq2mqag</a> The first commit fixes the lifetime of the entity. Only successful new commands renew its idle period. After that period it is closed for the chosen retention.**

Stores count expiry in whole days. The live object's expiry must fit even when nobody returns to observe closure.

**§ <a id="a8nspca1x">a8nspca1x</a> A finite entity lifetime uses positive whole days for its periods, with at most 36,500 days of idle time and retention combined.**
