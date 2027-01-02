# Chains, reads by id and ends

Part of [a run's lifecycle](../lifecycle.md). A chain is a run and every run it continued into, under its first run's id (I-12). Its current run lives whole in its head, the one object of the chain every commit rewrites.

A chain is one head, rewritten at every commit, so a continuation replaces the run the head holds by the next one in the commit that ends it, and what the run before had not consumed goes on with the chain.

**§ <a id="er426j04s">er426j04s</a> A run that continues as new carries to the next run the messages it has not consumed and the runs awaiting its chain.**

- (a) ~~Naming the run's own workflow with a version continues into that version, and continuing as itself keeps the run's version; another workflow runs with the version it was declared with, or none.~~

- (b) A message that the run consumed and that its code did not read, as no `receive` took it and no handler is bound to its name, goes to the next run too, in its order, up to a bound past which only the latest do.

A chain whose code never reads a name would otherwise carry every message ever sent under it, and each of its runs would consume them all again until it passed a limit of its history.

Every run must stay readable by its id for as long as it is kept, and a chain read without a listing, whatever it continued: the head holds the current run, a later run's id points to its chain while it is current, and a run another replaced is read from its archive.

- (c) The next run follows the workflow name supplied at continuation, or keeps the current name when the caller omits it.

**§ <a id="fw4aw2ath">fw4aw2ath</a> Every run is read by its id without a listing: a chain from its head in one get, a later run through its pointer to its chain's head while it is current, and a run another replaced from its archive.**

**§ <a id="b671y1g4v">b671y1g4v</a> A run's end reaches every run awaiting its chain, and its parent, as a message.**

- (a) A run awaiting a chain registers under it, `watch/<chain>/<its own chain>`, and an end written before or after the wait reaches it once and is recorded, so a replay never reads it again.
