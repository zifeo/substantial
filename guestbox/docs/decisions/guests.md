# The guests

A guest is a language's engine compiled to WebAssembly, with a prelude of ours. [What Guestbox promises](promises.md) is kept by two parties, the guest and the host around it.

**§ <a id="a7c11rtj9">a7c11rtj9</a> Every guest answers the same contract, so a host written for one runs them all, and a language is added by its guest alone.**

**§ <a id="gng59xsjz">gng59xsjz</a> A script is written in its language as people know it: a guest is the reference engine of that language or a complete one, with its standard library.**

- (a) A script of JavaScript also finds the names of the web that its authors take for granted: addresses, texts and bytes, random values and digests, headers and responses.

**§ <a id="ar0x136wt">ar0x136wt</a> Every guest is built from released sources named by their digests, and the same sources give the same bytes on the same system.**

- (a) The build refuses a source whose digest is another.

- (b) The build refuses a guest whose digest is not the one recorded, where its compiler gives the same bytes on every system, so a change of engine is a change someone reviewed.

A program is often built on another machine than the ones it runs on, whose processors may know fewer instructions.

**§ <a id="vn4ytbqm6">vn4ytbqm6</a> An embedder may compile a guest on one machine for another, down to the least processor it names, and a machine that lacks what the guest was compiled for refuses to load it.**

An engine starts slowly: CPython takes some 200 ms. Each guest is therefore started once at its build and its memory written back into the module, so an instance begins with the engine and its library loaded.

**§ <a id="rajfbdzkq">rajfbdzkq</a> An embedder may give a guest a prelude in the script's language, which turns the bare calls into the functions its scripts see. The prelude is loaded once, before any script, and each script starts from what it left.**

A prelude is a convenience and no barrier. A script may find its way to the bare calls behind it, so the embedder refuses there what a script must not do.

## What a script of Luau meets

Luau walks a table by the places its keys have in memory, others in each run, and shows the address of what has no text. A table is both its list and its object, and an empty one is neither.

**§ <a id="p1qc187cw">p1qc187cw</a> A walk of a table gives its keys in an order of their own, numbers then texts, whatever the table held before, and is an error for a table that has a table, a function or another object as a key.**

**§ <a id="c6z2qbtq0">c6z2qbtq0</a> The text of a table or a function is its type, so that no script reads an address.**

- (a) A table with weak references, whose entries go as memory is collected, is refused.

**§ <a id="qtna1qrs3">qtna1qrs3</a> A table crosses as the list or the object it is, and one that is both, or a list with a hole, is refused.**

- (a) An empty table is a list, unless it was read from a JSON object or made by `object()`.

- (b) A null is `nil`, and `null` inside a list.

## An upgrade

Python orders a set of objects by their addresses, which a new build moves. A script that walks a set of tasks may then make its calls in another order, and an embedder who replays histories would see a script that changed its mind.

**§ <a id="encdn95s8">encdn95s8</a> The order in which a script meets the elements of a set of its own objects depends on the script alone, so a new build of a guest keeps it.**
