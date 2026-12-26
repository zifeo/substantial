"""The Redis adapter, over redis-py, which the `redis` extra installs."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

from redis.asyncio import Redis
from redis.crc import key_slot
from redis.exceptions import AuthenticationError, NoPermissionError, RedisError, ResponseError

from substantial.errors import ConfigError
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
from substantial.stores.credentials import CredentialsArg, ProviderFailed
from substantial.stores.kept import Kept, ranges
from substantial.stores.redis import (
    ATTEMPT_TIMEOUT,
    RECOUNT_EVERY,
    WAITAOF_MS,
    RedisLocation,
)
from substantial.stores.redis_connect import (
    CAS,
    CREATE,
    DELETE,
    Connector,
    Primary,
)
from substantial.stores.redis_notify import Notifications
from substantial.stores.retry import STORE_RETRY, Ambiguous, Fault, Permanent, Transient
from substantial.stores.waiting import list_waiting


def _expiry_ms(expiry: int | None) -> int:
    """The expiry of a write in ms for the scripts, 0 for none."""
    # § hxvcx7f2a@6dcjs
    return 0 if expiry is None else expiry * DAY_MS


def _sha1_etag(data: bytes) -> str:
    """The ETag of a value: the digest the scripts keep, which `redis.sha1hex` computes too."""
    return hashlib.sha1(data).hexdigest()


# What `cas.lua` answers when it wrote nothing and needs the whole value.
SEND_WHOLE = 2


class RedisStore:
    """`redis://`, `redis+sentinel://` and `redis+cluster://`: the namespace `<ns>` is the hash
    tag of its keys, so they live on one slot. A key is the string `{<ns>}:o:<key>` and a member
    of the sorted set `{<ns>}:i`, its index, listed by lex range, its ETag the field of the key in
    the hash `{<ns>}:t`; every create, cas and delete publishes the key on `{<ns>}:c`, which
    waiting listings subscribe to.

    A create is the script `create.lua`, then `WAITAOF` on the same connection: acknowledged
    once fsynced on the primary and on `replicas`. The client's own retries are off:
    `STORE_RETRY` is the only retry."""

    capabilities = Capabilities(wait=True)

    def __init__(self, location: RedisLocation, credentials: CredentialsArg) -> None:
        if not isinstance(location, RedisLocation):
            raise ConfigError(f"a Redis store needs a RedisLocation, not {location!r}")
        self._location = location
        # § htbc4k715.d@3xn8k
        tag = f"{{{location.namespace}}}"
        # § end htbc4k715.d
        self._object = f"{tag}:o:".encode()
        self._index = f"{tag}:i"
        self._fence = f"{tag}:f"
        self._expiries = f"{tag}:e"
        self._etags = f"{tag}:t"
        self._channel = f"{tag}:c"
        self._kept = Kept()
        cluster = location.topology == "cluster"
        self._publish = "SPUBLISH" if cluster else "PUBLISH"
        self._connector = Connector(location, credentials, key_slot(self._index.encode()))
        self._current: Primary | None = None
        self._lock = asyncio.Lock()
        self._closed = False
        self._closing: set[asyncio.Task] = set()
        self._notifications = Notifications(
            self._primary,
            self._lost,
            lambda p: self._connector.client(p.where),
            self._channel,
            cluster,
        )

    async def _primary(self) -> Primary:
        async with self._lock:
            if self._closed:
                raise Permanent("the store is closed")
            if self._current is None:
                self._current = await self._connector.connect((CREATE, CAS, DELETE))
            return self._current

    def _lost(self, primary: Primary) -> None:
        """Forgets a primary after a failure on it, so the next attempt finds it again."""
        if self._current is primary:
            self._current = None
            task = asyncio.create_task(primary.client.aclose())
            self._closing.add(task)
            task.add_done_callback(self._closing.discard)

    async def _attempt[T](
        self, what: str, op: Callable[[Primary], Awaitable[T]], *, create: bool = False
    ) -> T:
        """One attempt: a failure without an answer is `Ambiguous` for a create and `Transient`
        otherwise, an error answer `Transient`, a refused password `Permanent`."""
        primary = None
        try:
            # Bounded too: a provider that never answers would hold the lock of every attempt.
            async with asyncio.timeout(ATTEMPT_TIMEOUT):
                primary = await self._primary()
            async with asyncio.timeout(ATTEMPT_TIMEOUT):
                return await op(primary)
        except Fault:
            # A primary found with no replica online or short of a WAITAOF may be failing over:
            # kept, the attempts left would fail on its count until the next recount.
            if primary is not None:
                self._lost(primary)
            raise
        except (RedisError, OSError, TimeoutError) as e:
            text = f"{what}: {type(e).__name__}: {e}"
            cause: BaseException | None = e
            while cause is not None:
                if isinstance(cause, ProviderFailed | AuthenticationError | NoPermissionError):
                    raise Permanent(text) from e
                cause = cause.__cause__
            if primary is not None:
                self._lost(primary)
            if isinstance(e, ResponseError) or primary is None or not create:
                raise Transient(text) from e
            raise Ambiguous(text) from e

    async def _durable(self, primary: Primary, conn: Redis, what: str, *, created: bool) -> None:
        """`WAITAOF` on the connection of the last write: one short of the primary and its
        replicas leaves that write, and those before it, not durable yet.

        A separate round trip: with the write in the same pipeline, replicas acknowledge their
        fsync only at their next second."""
        # § htbc4k715@kxxcz
        fault = Ambiguous if created else Transient
        try:
            replicas = await self._replicas(primary)
        except Transient as e:
            raise fault(f"{what}: {e}") from None
        # § one dfd6vt90h.e@0gemj
        try:
            waited: Any = await conn.execute_command("WAITAOF", 1, replicas, WAITAOF_MS)
            if waited[0] >= 1 and waited[1] >= replicas:
                return
        except ResponseError as e:
            waited = e
        if self._location.replicas is None:
            await self._count(primary)
        raise fault(f"{what}: WAITAOF 1 {replicas} answered {waited!r}")

    async def _replicas(self, primary: Primary) -> int:
        """The replicas a create waits for, counted again every `RECOUNT_EVERY` for `all`.

        On Sentinel and Cluster, a primary with no replica online acknowledges nothing: just
        promoted, its replicas still syncing, it could itself be replaced by one of them, which
        would lack what it acknowledged alone."""
        if self._location.replicas is not None:
            return self._location.replicas
        if asyncio.get_running_loop().time() - primary.counted_at >= RECOUNT_EVERY:
            await self._count(primary)
        if primary.replicas == 0 and self._location.topology != "standalone":
            # § htbc4k715.c@9e7e5
            raise Transient(f"{primary.where} has no replica online")
        return primary.replicas

    async def _count(self, primary: Primary) -> None:
        info = await primary.client.execute_command("INFO", "replication")
        primary.replicas = self._connector.replicas(info)
        primary.counted_at = asyncio.get_running_loop().time()

    def _key(self, key: str) -> bytes:
        return self._object + key.encode()

    async def _put(self, primary: Primary, key: str, data: bytes, expiry: int | None) -> Create:
        await self._replicas(primary)
        async with primary.client.client() as conn:
            keys = (self._key(key), self._index, self._fence, self._expiries, self._etags)
            etag = _sha1_etag(data)
            args = (key, data, self._channel, self._publish, _expiry_ms(expiry), etag)
            created = await conn.evalsha(CREATE.sha, 5, *keys, *args)
            outcome: Create = Created(etag) if created == 1 else "exists"
            await self._durable(primary, conn, f"create {key}", created=outcome != "exists")
        if created == 1:
            self._kept.wrote(key, etag, data, expiry)
        return outcome

    async def _put_if_match(
        self, primary: Primary, key: str, data: bytes, etag: str, expiry: int | None
    ) -> Cas:
        # § rz3se15bd@r9en1
        await self._replicas(primary)
        async with primary.client.client() as conn:
            keys = (self._key(key), self._index, self._fence, self._expiries, self._etags)
            new = _sha1_etag(data)
            head = (etag, _expiry_ms(expiry), self._channel, self._publish, new)
            written = SEND_WHOLE
            # § one ksfa1x0et@3jpyv
            over = self._kept.get(key, etag)
            # § one naqfm5qr4.a@m88vg
            if over is not None and expiry is None and len(data) >= len(over):
                sent = [x for found in ranges(data, over) for x in found]
                written = await conn.evalsha(CAS.sha, 5, *keys, key, b"", *head, len(over), *sent)
            if written == SEND_WHOLE:
                written = await conn.evalsha(CAS.sha, 5, *keys, key, data, *head)
            # § htbc4k715.g@dd1g2
            outcome: Cas = Written(new) if written == 1 else "mismatch"
            await self._durable(primary, conn, f"cas {key}", created=outcome != "mismatch")
        if written == 1:
            self._kept.wrote(key, new, data, expiry)
        else:
            self._kept.drop(key)
        return outcome

    async def _read(self, primary: Primary, what: str, *command: Any, resolving: bool) -> Any:
        """A read answered once what it saw is durable: a fence written after it on this
        connection, then fsynced, covers it, as the AOF and the replication stream are one ordered
        log. A key once read never disappears in a failover, nor does one once missing come back,
        as deletes wait for the same fsync. `resolving` marks the get that resolves an ambiguous
        create, ambiguous again when the fence falls short."""
        async with primary.client.client() as conn:
            # § htbc4k715.a@521pp
            pipe = conn.pipeline(transaction=False)
            pipe.execute_command(*command)
            pipe.execute_command("INCR", self._fence)
            found, _ = await pipe.execute()
            await self._durable(primary, conn, what, created=resolving)
            return found

    async def _page(self, primary: Primary, prefix: str, after: str | None, count: int) -> list:
        lower = b"[" + prefix.encode()
        if after is not None and after >= prefix:
            lower = b"(" + after.encode()
        # UTF-8 has no byte 0xff, so every key under the prefix sorts before this bound.
        upper = b"(" + prefix.encode() + b"\xff"
        command = ("ZRANGE", self._index, lower, upper, "BYLEX", "LIMIT", 0, count)
        members = await self._read(primary, f"list {prefix}", *command, resolving=False)
        return [m.decode() for m in members]

    async def _list_once(
        self, prefix: str, start_after: str | None, max_keys: int, wait: ListWait | None
    ) -> Listing:
        what = f"list {prefix}"
        if wait is None:
            keys = await self._attempt(what, lambda p: self._page(p, prefix, start_after, max_keys))
            return Listing(keys=keys)

        async def ended(primary: Primary) -> tuple[list[bytes | None], bool, list[str]]:
            # Read before the page, whose fence then covers them: an end a failover takes back is
            # never answered.
            etags, expires = await self._kept_of(primary, prefix)
            return etags, expires, await self._page(primary, prefix, start_after, max_keys + 1)

        async def page() -> tuple[list[str], list[bytes | None], bool, bool]:
            if wait.ending:
                etags, expires, found = await self._attempt(what, ended)
                live = found[:1] == [prefix] and not expires
            else:
                found = await self._attempt(
                    what, lambda p: self._page(p, prefix, start_after, max_keys + 1)
                )
                keys = found[:max_keys]
                etags = await self._attempt(what, lambda p: self._etags_of(p, keys))
                live = False
            keys = found[:max_keys]
            # Of a key gone since, none is listed.
            return keys, etags[: len(keys)], live, len(found) > max_keys

        return await list_waiting(self._notifications, prefix, wait, page)

    async def open(self) -> None:
        async def connected(_: Primary) -> None:
            pass

        await retry.with_retry(STORE_RETRY, lambda: self._attempt("connect", connected))

    async def _etags_of(self, primary: Primary, keys: list[str]) -> list[bytes | None]:
        if not keys:
            return []
        return await primary.client.hmget(self._etags, keys)

    async def _kept_of(self, primary: Primary, key: str) -> tuple[list[bytes | None], bool]:
        """The ETag of `key` the scripts keep, and whether it expires."""
        pipe = primary.client.pipeline(transaction=False)
        pipe.hmget(self._etags, [key])
        pipe.zmscore(self._expiries, [key])
        etags, [instant] = await pipe.execute()
        return etags, instant is not None

    async def create(self, key: str, data: bytes, *, expiry: int | None) -> Create:
        check_days(expiry)
        data = bytes(data)

        return await retry.create(
            STORE_RETRY,
            data,
            lambda: self._attempt(
                f"create {key}", lambda p: self._put(p, key, data, expiry), create=True
            ),
            lambda: self._attempt(f"get {key}", lambda p: self._get(p, key, resolving=True)),
        )

    async def cas(self, key: str, data: bytes, etag: str, *, expiry: int | None) -> Cas:
        check_days(expiry)
        data = bytes(data)
        return await retry.cas(
            STORE_RETRY,
            data,
            etag,
            lambda: self._attempt(
                f"cas {key}",
                lambda p: self._put_if_match(p, key, data, etag, expiry),
                create=True,
            ),
            lambda: self._attempt(f"get {key}", lambda p: self._get(p, key, resolving=True)),
        )

    async def check_expiry(self, days: Sequence[int]) -> None:
        check_all_days(days)

    async def _get(self, primary: Primary, key: str, *, resolving: bool) -> Object | None:
        what = f"get {key}"
        found = await self._read(primary, what, "GET", self._key(key), resolving=resolving)
        return None if found is None else Object(found, _sha1_etag(found))

    async def get(self, key: str) -> Object | None:
        return await retry.with_retry(
            STORE_RETRY,
            lambda: self._attempt(f"get {key}", lambda p: self._get(p, key, resolving=False)),
        )

    async def list(
        self, prefix: str, *, start_after: str | None, max_keys: int, wait: ListWait | None
    ) -> Listing:
        return await retry.with_retry(
            STORE_RETRY, lambda: self._list_once(prefix, start_after, max_keys, wait)
        )

    async def delete(self, key: str) -> None:
        self._kept.drop(key)

        async def remove(p: Primary) -> None:
            async with p.client.client() as conn:
                # § htbc4k715.a@0tpy5
                keys = (self._key(key), self._index, self._fence, self._expiries, self._etags)
                await conn.evalsha(DELETE.sha, 5, *keys, key, self._channel, self._publish)
                await self._durable(p, conn, f"delete {key}", created=False)

        await retry.with_retry(STORE_RETRY, lambda: self._attempt(f"delete {key}", remove))

    async def close(self) -> None:
        await self._notifications.close()
        async with self._lock:
            self._closed = True
            if self._current is not None:
                self._lost(self._current)
        await asyncio.gather(*self._closing, return_exceptions=True)
