"""The values a store wrote last, so that the next write of a key sends only what changed."""

from __future__ import annotations

from collections import OrderedDict

# A value is compared, and sent, by parts of this size.
PART_BYTES = 1024
# The most bytes of values a store keeps.
KEPT_BYTES = 64 << 20


def changed(data: bytes, over: bytes | None) -> list[tuple[int, bytes]]:
    """The parts of a value by number, one empty part for an empty value, without those `over`
    holds."""
    parts = [data[i : i + PART_BYTES] for i in range(0, len(data), PART_BYTES)] or [b""]
    return [
        (n, part)
        for n, part in enumerate(parts)
        if over is None or part != over[n * PART_BYTES : (n + 1) * PART_BYTES]
    ]


def ranges(data: bytes, over: bytes) -> list[tuple[int, bytes]]:
    """What `changed` answers as ranges, each at its offset, those that touch joined."""
    found: list[tuple[int, bytes]] = []
    for n, part in changed(data, over):
        at = n * PART_BYTES
        if found and found[-1][0] + len(found[-1][1]) == at:
            found[-1] = (found[-1][0], found[-1][1] + part)
        else:
            found.append((at, part))
    return found


class Kept:
    """The last values a store wrote, each under its ETag: an ETag names one value for good, so
    one kept is never wrong, only of no use once another write replaced it."""

    def __init__(self) -> None:
        self._values: OrderedDict[str, tuple[str, bytes]] = OrderedDict()
        self._bytes = 0

    def get(self, key: str, etag: str) -> bytes | None:
        kept = self._values.get(key)
        return kept[1] if kept is not None and kept[0] == etag else None

    def wrote(self, key: str, etag: str, data: bytes, expiry: int | None) -> None:
        self.drop(key)
        # A value that expires is a run's last, and one of a single part is sent whole anyway.
        if expiry is not None or len(data) <= PART_BYTES:
            return
        self._values[key] = (etag, data)
        self._bytes += len(data)
        # § one ksfa1x0et.a@97nc9
        while self._bytes > KEPT_BYTES:
            _, (_, dropped) = self._values.popitem(last=False)
            self._bytes -= len(dropped)

    def drop(self, key: str) -> None:
        kept = self._values.pop(key, None)
        if kept is not None:
            self._bytes -= len(kept[1])
