# Sending what changed

Each commit of a run rewrites its head whole ([karttrcdb](../store.md#karttrcdb)), though it changes little of it: a length at its front, and the new segment at its end. A worker writes the same head many times in a row, each time over the value it wrote itself, so an adapter that remembers that value can compare the two before it sends anything. Over a run of 800 steps of 2 KB each, a compare-and-set that sent the whole head grew from 2 to 36 ms on Postgres, while the median commit changed 4 parts of 1 KiB; the run took 5.0 s instead of 16.6 once it sent those alone. On Redis, a compare-and-set of a head of 800 KB took 6 ms instead of 16, and the server's log grew by 4 KB instead of the whole head.

Nothing of the contract moves. The database or the script still checks the ETag before it writes, and an ETag names one value for good, a digest of it on Redis and drawn at random on SQL ([kaatapbd5](sql.md#kaatapbd5)). A value kept is therefore never wrong, only useless once another writer replaced it, and the objects stored are the same bytes.

S3 and the file store replace an object whole, and S3 bills a request whatever its size, so they have nothing to gain.

**§ <a id="ksfa1x0et">ksfa1x0et</a> When a compare-and-set names the ETag of a value a Redis or SQL store wrote and still holds in memory, the store sends the parts of 1 KiB that differ from that value, and any other write sends the whole value.**

A run suspended for months would hold its head in the memory of the worker that last served it, so the memory is bounded. A value written with an expiry is a run's last, and one of a single part gains nothing.

- (a) A store holds at most 64 MiB of the values it wrote, each longer than a part and written without an expiry, and drops the one written longest ago first.

SQL writes each part to its row ([d4bn4dmmm](sql.md#d4bn4dmmm)). Redis holds the value in one string, which `SETRANGE` changes in place and cannot shorten. It would also write into a key that is gone, filling it with zeros, so the script checks what it writes onto. All its checks come before its first write: a user whose ACL refuses a command of it leaves the key as it was.

**§ <a id="naqfm5qr4">naqfm5qr4</a> The script of a Redis compare-and-set writes the parts sent only onto a value that has the ETag and the length named and no expiry, and otherwise writes nothing and has the store send the whole value.**

- (a) A Redis store sends whole a value shorter than the one it replaces, and one written with an expiry.
