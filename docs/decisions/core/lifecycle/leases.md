# Leases and takeover

Part of [a run's lifecycle](../lifecycle.md). A lease keeps two workers from doing the same work, but it is not a lock: the commit point is the write of the chain's head ([Commit](../commit.md)), so a paused worker that wakes past its lease loses its commit.

**§ <a id="bwqm3kjas">bwqm3kjas</a> A worker's lease on a run lives in the chain's head.**

- (a) The runs of a worker that crashed are taken over within `claim_ttl` plus `claim_skew` of its last lease or renewal, by the workers serving them.

A replay whose lease was taken over is stopped; from a host it reads as a replay whose commit lost ([Commit](../commit.md)).
