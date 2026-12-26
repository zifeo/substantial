"""What the SQLite and the Postgres stores share: an object is a row naming its ETag, and its
bytes cut in parts, of which a write stores those that changed."""

from __future__ import annotations

import asyncio
import importlib.metadata
import logging
import uuid
from abc import ABC, abstractmethod
from collections.abc import Sequence
from dataclasses import dataclass

from substantial.errors import ConfigError, ModuleError
from substantial.stores import retry
from substantial.stores.base import (
    DAY_MS,
    Capabilities,
    Cas,
    Create,
    Created,
    Listing,
    ListWait,
    Object,
    Written,
    check_all_days,
    check_days,
)
from substantial.stores.kept import PART_BYTES, Kept, changed
from substantial.stores.retry import STORE_RETRY, Fault
from substantial.stores.waiting import Waiters, list_waiting

log = logging.getLogger("substantial")
# The version of the tables this adapter reads and writes.
TABLES_VERSION = 1
ATTEMPT_TIMEOUT = 60.0
# No key holds this code point, so every key under a prefix sorts before the prefix and it.
_LAST = "\U0010ffff"


def statements(name: str) -> dict[str, str]:
    """The statements of a file of `sql/`, as the installed distribution ships it, by name."""
    try:
        dist = importlib.metadata.distribution("substantial")
        text = dist.locate_file(f"substantial/sql/{name}").read_text()
    except (importlib.metadata.PackageNotFoundError, OSError) as e:
        raise ModuleError(f"the statements {name} are missing from the distribution: {e}") from e
    found: dict[str, list[str]] = {}
    lines: list[str] = []
    for line in text.splitlines():
        if line.startswith("-- name: "):
            lines = found.setdefault(line.removeprefix("-- name: "), [])
        elif not line.startswith("--"):
            lines.append(line)
    return {name: "\n".join(lines).strip() for name, lines in found.items()}


def check_version(where: str, version: int) -> None:
    """Refuses the tables of another version."""
    # § xe9hw90a2.b@547s5
    if version != TABLES_VERSION:
        raise ConfigError(
            f"{where} has tables of version {version}, and this version of Substantial reads "
            f"version {TABLES_VERSION}"
        )


@dataclass(frozen=True)
class Parts:
    """What a write stores of a value: parts of it by number, and how many the whole has."""

    changed: list[tuple[int, bytes]]
    count: int


class SqlStore(ABC):
    """The operations of a SQL store over one attempt of each, which a dialect performs as one
    transaction and fails with a `Fault`."""

    capabilities = Capabilities(wait=True)
    _waiters: Waiters

    def __init__(self) -> None:
        # When the last sweep began, on the event loop's clock.
        self._swept: float | None = None
        self._sweeping: asyncio.Task | None = None
        self._kept = Kept()

    @abstractmethod
    async def _write(
        self, key: str, parts: Parts, etag: str, expiry: int | None, named: str | None
    ) -> bool:
        """Writes the value under `etag`, whether it did: over the ETag `named`, whose value has
        the parts left out, or a missing key for `None`, with every part."""

    async def _store(
        self, key: str, data: bytes, expiry: int | None, named: str | None
    ) -> str | None:
        """Writes the value, and answers its new ETag if it did."""
        # § one kaatapbd5@mq869
        etag = uuid.uuid4().hex
        over = None if named is None else self._kept.get(key, named)
        # § one d4bn4dmmm@wdfmp
        parts = Parts(changed(data, over), max(1, -(-len(data) // PART_BYTES)))
        if not await self._write(key, parts, etag, expiry, named):
            self._kept.drop(key)
            return None
        self._kept.wrote(key, etag, data, expiry)
        return etag

    @abstractmethod
    async def _get(self, key: str, *, resolving: bool) -> Object | None:
        """`resolving` marks the get that resolves an ambiguous write."""

    @abstractmethod
    async def _page(
        self, prefix: str, after: str, below: str, most: int
    ) -> list[tuple[str, str, bool]]:
        """The keys, their ETags, and whether each expires."""

    @abstractmethod
    async def _delete(self, key: str) -> None: ...

    @abstractmethod
    async def _sweep_one(self) -> bool:
        """Removes one expired key, whether it found one."""

    def _sweep_when_due(self) -> None:
        """Starts a sweep at open and then daily."""
        # § xkscr444q@rb29x
        now = asyncio.get_running_loop().time()
        if self._swept is not None and now - self._swept < DAY_MS / 1000:
            return
        self._swept = now
        self._sweeping = asyncio.create_task(self._sweep())

    async def _sweep(self) -> None:
        # § xkscr444q.b@ajhn4
        try:
            while await self._sweep_one():
                pass
        except Fault as e:
            log.warning("the sweep of a SQL store failed: %s", e)

    async def _stop_sweep(self) -> None:
        if self._sweeping is not None:
            self._sweeping.cancel()
            await asyncio.gather(self._sweeping, return_exceptions=True)

    async def create(self, key: str, data: bytes, *, expiry: int | None) -> Create:
        check_days(expiry)
        self._sweep_when_due()
        data = bytes(data)

        async def create_once() -> Create:
            etag = await self._store(key, data, expiry, None)
            return "exists" if etag is None else Created(etag)

        return await retry.create(
            STORE_RETRY, data, create_once, lambda: self._get(key, resolving=True)
        )

    async def cas(self, key: str, data: bytes, etag: str, *, expiry: int | None) -> Cas:
        check_days(expiry)
        self._sweep_when_due()
        data = bytes(data)

        async def cas_once() -> Cas:
            new = await self._store(key, data, expiry, etag)
            return "mismatch" if new is None else Written(new)

        return await retry.cas(
            STORE_RETRY, data, etag, cas_once, lambda: self._get(key, resolving=True)
        )

    async def get(self, key: str) -> Object | None:
        self._sweep_when_due()
        return await retry.with_retry(STORE_RETRY, lambda: self._get(key, resolving=False))

    async def _list_once(
        self, prefix: str, start_after: str | None, max_keys: int, wait: ListWait | None
    ) -> Listing:
        after, below = start_after or "", prefix + _LAST
        if wait is None:
            found = await self._page(prefix, after, below, max_keys)
            return Listing(keys=[key for key, _, _ in found])

        async def page() -> tuple[list[str], list[bytes | None], bool, bool]:
            found = await self._page(prefix, after, below, max_keys + 1)
            listed = found[:max_keys]
            return (
                [key for key, _, _ in listed],
                [etag.encode() for _, etag, _ in listed],
                wait.ending and any(k == prefix and not expires for k, _, expires in listed),
                len(found) > max_keys,
            )

        return await list_waiting(self._waiters, prefix, wait, page)

    async def list(
        self, prefix: str, *, start_after: str | None, max_keys: int, wait: ListWait | None
    ) -> Listing:
        self._sweep_when_due()
        return await retry.with_retry(
            STORE_RETRY, lambda: self._list_once(prefix, start_after, max_keys, wait)
        )

    async def delete(self, key: str) -> None:
        self._sweep_when_due()
        self._kept.drop(key)
        await retry.with_retry(STORE_RETRY, lambda: self._delete(key))

    async def check_expiry(self, days: Sequence[int]) -> None:
        check_all_days(days)
