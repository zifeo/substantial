# The commit point

The store is the only shared thing: no broker, no server, no queue service, and clients and workers use six operations, an exclusive create, a compare-and-set naming an ETag, a get answering the ETag, a list, a delete, and an expiry every write carries ([karttrcdb](../store.md#karttrcdb)). A chain is one object, its head, holding its current run whole, and Substantial replaces an object only by a compare-and-set naming the ETag it read ([kkad6aqxp](../store.md#kkad6aqxp); I-26 "A replace names what it replaces"). So a replay commits by writing the head with its segment: of two workers racing on a run, the first write wins and the other drops its work ([Architecture](../../architecture.md#how-it-works)).

**§ <a id="rnx5b50bn">rnx5b50bn</a> A replay commits what it recorded by a compare-and-set of its chain's head with its segment appended, naming the ETag of the head it read, and of two replays of one run the first write wins.**

- (a) **Retired.**

- (b) A lease only avoids duplicate work: the write of the head, not the lease, decides which replay's work stands.

- (c) The replay whose write lost is told to drop its work.

A worker may crash after a segment, before its effects ([Architecture](../../architecture.md#when-something-goes-wrong)).

How the core completes a commit's effects after a crash is its own; what a host and a user rely on is that none is lost or done twice.

**§ <a id="t8dqzpsm2">t8dqzpsm2</a> Every effect a commit records happens once, whatever worker or crash follows the commit.**

A blocked run waits for a deploy, so it must be found without reading its history: `runs` lists the queue's marker ([hzew2nw4v](../clients.md#hzew2nw4v)).

**§ <a id="s8czpwhjh">s8czpwhjh</a> A blocked run's error and next try are kept in its head and in its queue's marker `queues/<workflow>/blocked/<chain>`, and the run's next replay that does not block clears both.**
