"""The listings that wait, shared by the stores that can tell a listing when a key changed."""

from __future__ import annotations

import asyncio
import hashlib
import logging
from collections.abc import Awaitable, Callable, Iterable

from substantial.errors import ConfigError
from substantial.stores.base import Listing, ListWait
from substantial.stores.retry import STORE_RETRY, Permanent, Transient

log = logging.getLogger("substantial")
CONNECT_TIMEOUT = 5.0
MAX_WAIT_SECONDS = 20


class Waiters:
    """The listings waiting, by the prefix they list."""

    def __init__(self) -> None:
        self._waiters: dict[str, set[asyncio.Event]] = {}

    def __bool__(self) -> bool:
        return bool(self._waiters)

    async def watch(self, prefix: str) -> asyncio.Event:
        """An event set once a key under `prefix` changes, from now on."""
        event = asyncio.Event()
        self._waiters.setdefault(prefix, set()).add(event)
        return event

    def unwatch(self, prefix: str, event: asyncio.Event) -> None:
        events = self._waiters.get(prefix)
        if events is not None:
            events.discard(event)
            if not events:
                del self._waiters[prefix]

    def wake(self, keys: Iterable[str] | None) -> None:
        """Wakes the listings one of `keys` concerns, or every one for `None`."""
        keys = None if keys is None else list(keys)
        for prefix, events in self._waiters.items():
            if keys is None or any(key.startswith(prefix) for key in keys):
                for event in events:
                    event.set()


class Subscription(Waiters):
    """The store's one subscription to the keys written in its namespace, demultiplexed to the
    listings that wait.

    `listen` subscribes, calls what it is given once subscribed, wakes the keys it hears of, and
    raises once the subscription is lost, `ConfigError` when the store cannot have one. A lost
    subscription wakes every listing waiting on it, so each lists again once subscribed anew: no
    notification is missed between a listing's page and its wait."""

    def __init__(self, channel: str, listen: Callable[[Callable[[], None]], Awaitable[None]]):
        super().__init__()
        self._channel = channel
        self._listen = listen
        self._ready = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._closed = False
        self._error = "not subscribed yet"
        self._refused: ConfigError | None = None
        self._subscribed_once = False

    async def watch(self, prefix: str) -> asyncio.Event:
        if self._closed:
            raise Permanent("the store is closed")
        if self._task is None:
            self._task = asyncio.create_task(self._run())
        try:
            async with asyncio.timeout(2 * CONNECT_TIMEOUT):
                await self._ready.wait()
        except TimeoutError:
            raise Transient(f"no subscription to {self._channel}: {self._error}") from None
        if self._refused is not None:
            raise self._refused
        return await super().watch(prefix)

    async def _run(self) -> None:
        delay = STORE_RETRY.initial.total_seconds()
        while True:
            try:
                await self._listen(self._ready.set)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                self._subscribed_once |= self._ready.is_set()
                # Of a store that once subscribed, it says where a failover is, not what the
                # store is.
                if isinstance(e, ConfigError) and not self._subscribed_once:
                    self._refused = e
                    self._ready.set()
                    return
                self._error = f"{type(e).__name__}: {e}"
                log.debug("subscription to %s lost: %s", self._channel, self._error)
            if self._ready.is_set():
                delay = STORE_RETRY.initial.total_seconds()
            self._ready.clear()
            self.wake(None)
            await asyncio.sleep(delay)
            delay = min(delay * 2, STORE_RETRY.max.total_seconds())

    async def close(self) -> None:
        self._closed = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)


def _page_etag(keys: list[str], etags: list[bytes | None], more: bool) -> str:
    """The etag of a waiting listing's page: its keys, their ETags, and whether more follow, so a
    page changes when a key under it is added, removed or rewritten."""
    digest = hashlib.sha256()
    for key, etag in zip(keys, etags, strict=True):
        for part in (key.encode(), etag or b""):
            digest.update(len(part).to_bytes(8, "big"))
            digest.update(part)
    digest.update(bytes([more]))
    return digest.hexdigest()[:16]


async def list_waiting(
    waiters: Waiters,
    prefix: str,
    wait: ListWait,
    page: Callable[[], Awaitable[tuple[list[str], list[bytes | None], bool, bool]]],
) -> Listing:
    """Answers `page`, its keys, their ETags, whether it waits for an end that has not come, and
    whether more follow, once it differs from the one `wait` names and that end came, or at the end
    of the wait."""
    if not 0 <= wait.seconds <= MAX_WAIT_SECONDS:
        raise Permanent(f"a waiting listing waits 0 to {MAX_WAIT_SECONDS} s, not {wait.seconds}")
    deadline = asyncio.get_running_loop().time() + wait.seconds
    while True:
        # Watching before listing: a key landing after the page wakes the wait.
        event = await waiters.watch(prefix) if wait.seconds else None
        try:
            keys, etags, live, more = await page()
            etag = _page_etag(keys, etags, more)
            # § h66mjjpt2@ej56n
            if event is None or (etag != wait.etag and not live):
                return Listing(keys=keys, etag=etag)
            # § end h66mjjpt2
            try:
                async with asyncio.timeout_at(deadline):
                    await event.wait()
            except TimeoutError:
                return Listing(keys=keys, etag=etag)
        finally:
            if event is not None:
                waiters.unwatch(prefix, event)
