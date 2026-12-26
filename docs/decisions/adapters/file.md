# File store

A directory holds a namespace for development, for CI and for one machine, and processes of the three hosts may share it. It meets [the store contract](../store.md) with files and `link()` alone, and leaves nothing behind that no operation needs.

**§ <a id="c7pz5rk26">c7pz5rk26</a> The file store creates a key by writing a temporary file in `<root>/.tmp/`, fsyncing it, `link()`ing it to the key and fsyncing the directory, so a create is exclusive on NFS too, where `O_EXCL` is not reliable.**

- (a) ~~Parent directories are created and fsynced before the link and never removed, so no `rmdir` races a `link`.~~

A namespace must stop growing, and every hint, due entry and message is a key deleted soon after it is written, so a directory a key leaves behind must go too. An `rmdir` fails while its directory holds anything, so it never takes a version linked into it, and a write whose link finds its directory gone makes it again: the race the clause above avoided is now harmless.

- (b) Parent directories are created and fsynced before the link, and removed by `rmdir` only once empty, so a write whose directory a sweep removed makes it again and links anew.

A replace must be linearizable with every other write of its key, in every host: Node offers no `flock`, and `flock` is not reliable on NFS, while `link()` is exclusive on both. So a key is a directory of numbered versions, and a write links the version after the one it read: of two writers that read one version, the link of one finds the other's number taken. The names are a dot and 20 digits, never a key component, so a key's directory may also hold the keys under it, as layout 2's do.

A key deleted must leave nothing behind, so its directory goes, and a key created again numbers its versions from 0. A core may hold an ETag for hours, through a long step, so a number alone could name a version of the key created again. Each create draws a random incarnation, which every version carries and every ETag names.

**§ <a id="j4b9rkhg8">j4b9rkhg8</a> The file store keeps a key as a directory of numbered versions and writes each by `link()`ing a fsynced temporary file to the number after the version it read, so a link refused because that number exists is the conditional write.**

A delete that unlinked the versions would race a write that read the latest one: its link would land after the delete and bring the key back. A delete is a write too, so the same link orders them: whichever links the next number first wins, and the other finds it taken.

- (a) A delete, and the sweep of a key past its expiry, write a tombstone as the next version, so a later compare-and-set naming an earlier version finds that number taken.

The versions a write supersedes must go, or a key grows with every commit. They go late, so that the latest version and every one written during a listing stay listed or found by name, and lowest first, so that a version still there proves none above it was removed: a write that finds its predecessor there and its successor absent knows no later version exists, and cannot link into a gap below the latest. A read or a write that took longer than the delay could miss that, so it starts again.

- (b) A version is removed only once its successor was written 10 minutes before, the lowest first, and an operation whose reads are that old reads again.

- (c) A get reads the latest version listed, then each next one it finds by name, and lists again when the version it reads was removed.

- (d) Each create draws a random 128-bit incarnation, which every version of that key carries, and an ETag is the incarnation and the version number, so a compare-and-set naming another incarnation answers mismatch.

What the delay of (b) protects is the name of a version and its header, which tell an operation in flight that a later version exists: its value is of no use once superseded. A run's head is rewritten whole at each commit, so the values kept for the delay grew with the square of its commits, 6.1 MB for 0.12 MB of live values after 100 messages of 1 KB. A read that meets a value being emptied still finds the next version there, and reads that one. The file is emptied in place: written again under its name, it could bring back a version another writer just removed.

- (e) A write empties the versions below its own once its link is durable, their names and headers kept until (b) removes them, so a key holds the value of its latest version alone.

The expiry and the incarnation travel with the value in one file, written before the link, so a reader never sees a value with another write's header. A file's time would not do: a copy or a restore resets it, which would expire data at once.

**§ <a id="qf98sbvzj">qf98sbvzj</a> The file store starts each version's file with a 24-byte header, its expiry instant in milliseconds since the epoch, 0 for none and -1 for a tombstone, then its key's incarnation, and answers a key whose latest version is past its expiry, or a tombstone, as missing.**

- (a) A sweep at open and then daily writes a tombstone over every key past its expiry and removes the versions superseded long enough, and sweeps of several processes may run at once.

A tombstone only refuses a stale write until the key is created again or its directory goes: once it goes, the incarnation refuses it. So a tombstone goes once it has been the latest version for the same delay as a superseded one.

**§ <a id="w8a4smsae">w8a4smsae</a> The sweep removes the directory of a key whose only version is a tombstone written 10 minutes before, the tombstone first, so a key deleted or expired leaves nothing in the namespace.**

- (a) Each parent directory left empty is removed after it, up to the root, the deepest first.

An opener probes the store under an id of its own ([mgfgmd25p.e](../core/history.md#mgfgmd25p)), so no other operation can be in flight on its keys and none is created again: their tombstones protect nothing, and a program run a hundred times in ten minutes would leave four hundred files.

- (b) A delete of a probe key removes its versions and its directory at once.
