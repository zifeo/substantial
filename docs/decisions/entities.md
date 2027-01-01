# Entities

An approval belongs to the revision a reviewer saw. Two reviewers in different processes must agree on the current revision and on the effect of retrying a request whose answer was lost. A workflow can finish while the repository still exists.

**§ <a id="wsaa51a3v">wsaa51a3v</a> An entity keeps its identity and state across clients and runs by namespace, entity name and business key.**

A status page needs a view of a single committed revision, even while a command prepares a change.

**§ <a id="vdxb2d0qh">vdxb2d0qh</a> A query reads one committed state, or the initial state before the first command, and leaves the entity unchanged.**

A command computes a proposed change locally. It may compute again after contention, so external actions belong in steps.

**§ <a id="y8tgynm7h">y8tgynm7h</a> Successful commands on one entity take effect in a single order, each committing its state and reply together, independently of other keys.**

After a lost reply the caller must be able to recover it without applying the command twice, including after later changes.

**§ <a id="yds1jy3mw">yds1jy3mw</a> A repeated request ID on the same entity returns the original reply for the same command and input and rejects a different command or input.**
