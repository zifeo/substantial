# Following and copying a chain

A program that shows a run, or that lends it to another machine, needs what the run recorded, and needs it from the store alone: the worker that wrote it may be gone. A chain's current run is whole in its head, and the runs before it in their archives ([fw4aw2ath](core/lifecycle/chains.md#fw4aw2ath)). The core reads both, so every host gives the same answer (I-17).

## Following

A viewer that asks for the whole history at every refresh reads it all again, and a history that only grows by its end does not need it. But a chain's history does more than grow: a compression replaces the run by another one, a retry or a reset takes back what a run did, and old runs expire. A viewer that is not told keeps showing what no longer stands.

**§ <a id="jgb487yzp">jgb487yzp</a> `changes` gives the events a chain recorded since a cursor, in the order recorded and through its compressions, so that a view built change by change is the one built at once.**

- (a) A cursor of another chain, or that no call gave, raises `InvalidArgument`.

- (b) After a retry or a reset, the changes start with the history that the new run replays, which stands in place of the events of the run before.

- (c) Where runs since the cursor are not in the store, the changes name the runs around the gap and start with the oldest run there.

The cursor is plain text that names a place in the chain, so a viewer keeps it as it likes, and nothing is written in the store for it.

## Copying

A run started on one machine may have to go on elsewhere: a laptop to a server, or a namespace to another. Its store is not what must be copied: leases, queues and etags belong to the place, and other chains are nobody's business. What a chain is, is its start, what it recorded, what it published, the messages it has not read, and the children whose end it has not consumed, each a chain of its own.

**§ <a id="r65wf3qc1">r65wf3qc1</a> A snapshot is one JSON text, versioned and readable, that holds a chain at rest and its children whose end it has not consumed, and nothing of the place it was taken from.**

- (a) A chain that a worker holds, or one of these children, is refused with `NotAtRest`, which names it: what the worker does next would be lost.

Two copies may both go on, and nothing in either store can prevent it. What must never happen is that one silently erases what the other did. So an import asks whether the snapshot goes on from what is there, which both histories tell without a third party: each segment carries a digest of all that came before it in the chain.

**§ <a id="j7fdqke17">j7fdqke17</a> An import writes a snapshot where its chain is not, or in place of a copy that it goes on from, and refuses any other with `ImportRefused`, which names where the two part and changes no run.**

- (a) A text changed since the snapshot was taken is refused with `InvalidArgument`: a run goes on from what its code did, not from what someone wrote.

- (b) The messages that the copy replaced has not read are kept, and those of the snapshot are added.

- (c) An import that stopped halfway is finished by doing it again.

- (d) A copy that a worker holds is refused with `NotAtRest`, whatever the snapshot.

- (e) An end that the snapshot brings is told to the parent and to the runs that await the chain where it is imported.

- (f) A child whose end the copy read elsewhere is cancelled where it is imported, if it still runs there and was not started with `abandon`: nothing awaits it anymore.

Two copies that part before either was compressed are compared event by event, their times included: two copies that did the same work each did it. Once a compression put their events in archives, the digests tell the run where they part and not the event. Every commit writes the digests of the earlier runs, so a head keeps those of its latest 64 runs, whole for the last one and for the others within 8 KB. Of a run past that it keeps the first, the last, and those of the points where an import wrote the chain, which the copy it came from still stands at: a run that moved comes back however far it went. A copy that follows a chain from afar, by an import now and then, is refused once it stands in a run that is no longer whole, as nothing tells anymore that the snapshot goes on from it.

## Trying new code

A person who corrects the code of a waiting run wants to know, before a worker replays it, whether the run accepts it. A replay compares only what identifies a call, as its outcome is recorded whatever it was given ([core history](core/history.md)). Someone who changed an argument wants to hear of it. How a run ended comes from the code that ended it, and is not compared.

**§ <a id="ct30ppb06">ct30ppb06</a> In Rust, `try_with` replays the last run of a chain with another code of its workflow, runs no step and writes nothing, and says whether that code makes the calls recorded with the values recorded.**

- (a) The input of a child, a message and a published value are compared, and so are the arguments of a step where the history holds them: those of a script and of a Wasm workflow, which cross as JSON. The host's own steps close over theirs, which it does not see.

- (b) Code of another workflow is refused with `InvalidArgument`.

A reader may disconnect between deliveries or see a reset after an end.

**§ <a id="cbry7zn19">cbry7zn19</a> A watcher follows changes from the supplied cursor until stopped, passing on every page with events, a rewind or a gap and skipping empty pages.**
