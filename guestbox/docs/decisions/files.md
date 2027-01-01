# A working copy

**§ <a id="bxfh6cg5v">bxfh6cg5v</a> An embedder can give several guests one working copy of a tree. A listing needs no file contents. Opening a file fetches its bytes on demand, including bytes that are not text. Edits are visible to those guests and leave the original tree intact.**

A review can inspect a few files of a large project. Supplying a different copy to each tool would lose edits between two commands. A replay starts from the same revision with a fresh working copy.
