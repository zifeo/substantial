"""The Postgres adapter, over asyncpg, which the `postgres` extra installs."""

from __future__ import annotations

import asyncio
import contextlib
import hashlib
import logging
import ssl
from collections.abc import Awaitable, Callable, Iterator
from typing import Any

import asyncpg

from substantial.errors import ConfigError
from substantial.stores import retry
from substantial.stores.base import Object
from substantial.stores.credentials import (
    CredentialsArg,
    Password,
    ProvidedPassword,
    ProviderFailed,
    resolve_login,
)
from substantial.stores.retry import STORE_RETRY, Ambiguous, Fault, Permanent, Transient
from substantial.stores.sql import PostgresLocation
from substantial.stores.sql_store import ATTEMPT_TIMEOUT, Parts, SqlStore, check_version, statements
from substantial.stores.waiting import CONNECT_TIMEOUT, Subscription

log = logging.getLogger("substantial")
SQL = statements("postgres.sql")
# A subscription is checked this often.
PING_EVERY = 10.0
# Postgres refuses a payload of 8000 bytes or more.
PAYLOAD_BYTES = 7999
FAILURES = (
    OSError,
    TimeoutError,
    asyncpg.PostgresError,
    asyncpg.InterfaceError,
    asyncpg.InternalClientError,
    ProviderFailed,
)
REFUSALS = (
    asyncpg.InvalidAuthorizationSpecificationError,
    asyncpg.InsufficientPrivilegeError,
    asyncpg.InvalidCatalogNameError,
    ProviderFailed,
)


def _pooled() -> contextlib.AbstractContextManager[None]:
    """For a call on a connection the server may have closed: the pool took it back at once, and
    asyncpg then refuses every call on it, which would hide the error of the statement."""
    return contextlib.suppress(asyncpg.InterfaceError)


class _Connection(asyncpg.Connection):
    """A pooled connection that keeps its session settings."""

    # silcrow:technical
    async def reset(self, *, timeout: float | None = None) -> None:
        """Nothing: the store's statements leave no state, and a reset costs a round trip."""


class PostgresStore(SqlStore):
    """`postgres://`: the objects of the namespace `<ns>` are the rows of that `ns` in the tables
    of the schema `substantial`. The client's own retries are off: `STORE_RETRY` is the only
    retry."""

    def __init__(self, location: PostgresLocation, credentials: CredentialsArg) -> None:
        super().__init__()
        if not isinstance(location, PostgresLocation):
            raise ConfigError(f"a Postgres store needs a PostgresLocation, not {location!r}")
        self._location = location
        self._where = f"{location.host}:{location.port}/{location.database}"
        login = resolve_login(credentials)
        self._login = login if isinstance(login, Password) else ProvidedPassword(login)
        self._tls = ssl.create_default_context() if location.tls else False
        digest = hashlib.sha256(location.namespace.encode()).hexdigest()
        self._channel = f"substantial_{digest[:32]}"
        self._pool: asyncpg.Pool | None = None
        self._lock = asyncio.Lock()
        self._closed = False
        self._written: set[str] = set()
        self._telling: asyncio.Task | None = None
        self._waiters: Subscription = Subscription(self._channel, self._listen)

    async def _connect(self, *_: Any, **__: Any) -> _Connection:
        """A session checked to keep what it acknowledges."""
        login = self._login if isinstance(self._login, Password) else await self._login.get()
        if login.username is None:
            raise ConfigError("the Password of a Postgres store needs a username")
        conn = await asyncpg.connect(
            host=self._location.host,
            port=self._location.port,
            user=login.username,
            password=login.password,
            database=self._location.database,
            ssl=self._tls,
            # Given, or `PGSSLNEGOTIATION` and `PGTARGETSESSIONATTRS` would change them.
            direct_tls=False,
            target_session_attrs="any",
            timeout=CONNECT_TIMEOUT,
            connection_class=_Connection,
        )
        try:
            # Not as startup parameters, which a pooler refuses.
            # § fzk991nvt.a@18anj
            session = await conn.fetchrow(SQL["session"], timeout=CONNECT_TIMEOUT)
            # § end fzk991nvt.a
            # § fzk991nvt.b@5j3fm
            if not session["fsync"]:
                raise ConfigError(f"{self._where} runs with fsync off, so a crash loses writes")
            if not session["utf8"]:
                raise ConfigError(
                    f"{self._where} has the encoding of another database than UTF-8, which keys "
                    "need: create it with ENCODING 'UTF8'"
                )
            if session["standby"]:
                raise ConfigError(f"{self._where} is a standby: name its primary")
            if self._location.standby and not session["synchronous"]:
                raise ConfigError(
                    f"{self._where} names no synchronous standby: set synchronous_standby_names, "
                    "or standby=none in the URL"
                )
            # § end fzk991nvt.b
        except BaseException:
            conn.terminate()
            raise
        return conn

    async def _connected(self) -> asyncpg.Pool:
        async with self._lock:
            if self._closed:
                raise Permanent("the store is closed")
            if self._pool is None:
                # One connection listens.
                # § x2qrbh9jk.b@4xe20
                pool = await asyncpg.create_pool(
                    connect=self._connect,
                    connection_class=_Connection,
                    min_size=1,
                    max_size=self._location.connections - 1,
                )
                # § end x2qrbh9jk.b
                try:
                    async with pool.acquire() as conn:
                        await self._tables(conn)
                except BaseException:
                    pool.terminate()
                    raise
                self._pool = pool
            return self._pool

    async def _tables(self, conn: asyncpg.Connection) -> None:
        # § xe9hw90a2@zmqnc
        try:
            if not await conn.fetchval(SQL["exists"]):
                async with conn.transaction():
                    await conn.execute(SQL["lock"])
                    if not await conn.fetchval(SQL["exists"]):
                        await conn.execute(SQL["schema"])
            version = await conn.fetchval(SQL["version"])
        except asyncpg.InsufficientPrivilegeError as e:
            # § xe9hw90a2.a@rn4ma
            raise ConfigError(
                f"{self._where} has no tables this role may use ({e}). Run these statements as a "
                "role that may create them, then grant this role USAGE on the schema and SELECT, "
                f"INSERT, UPDATE and DELETE on its tables:\n{SQL['schema']}"
            ) from e
        check_version(self._where, version)

    async def _attempt[T](
        self, what: str, op: Callable[[_Connection], Awaitable[T]], *, write: bool = False
    ) -> T:
        """One attempt: a write that failed once sent is `Ambiguous`, as its commit may stand."""
        fault = Transient
        conn = None
        pool = None
        try:
            async with asyncio.timeout(ATTEMPT_TIMEOUT):
                pool = await self._connected()
                conn = await pool.acquire()
            if write:
                fault = Ambiguous
            async with asyncio.timeout(ATTEMPT_TIMEOUT):
                return await op(conn)
        except ConfigError as e:
            # Of a server that passed the checks at open, it is a failover in progress.
            if self._pool is None:
                raise
            raise Transient(f"{what}: {e}") from e
        except REFUSALS as e:
            raise Permanent(f"{what}: {type(e).__name__}: {e}") from e
        except FAILURES as e:
            # Its answer may still come, so the connection serves nothing more.
            if conn is not None and not isinstance(e, asyncpg.PostgresError):
                with _pooled():
                    conn.terminate()
            raise fault(f"{what}: {type(e).__name__}: {e}") from e
        finally:
            if conn is not None:
                await pool.release(conn)

    async def _replicated[T](self, conn: _Connection, write: Awaitable[T]) -> T:
        """What `write` answers on `conn`, once its commit waited for the standby to the end."""
        if not self._location.standby:
            return await write
        warnings: list[Any] = []

        def warned(_: Any, message: Any) -> None:
            if message.sqlstate.startswith("01"):
                warnings.append(message)

        # § fzk991nvt.d@1nt1y
        conn.add_log_listener(warned)
        try:
            answer = await write
            if not await conn.fetchval(SQL["synchronous"]):
                raise Ambiguous(f"{self._where} names no synchronous standby any more")
        finally:
            with _pooled():
                conn.remove_log_listener(warned)
        if warnings:
            raise Ambiguous(f"{self._where} stopped waiting for its standby: {warnings[0]}")
        return answer

    async def _change(self, what: str, key: str, statement: str, *args: Any) -> bool:
        """A write of `key` in one statement, so one transaction, whether it changed it."""

        # § fzk991nvt@xkxrh
        async def change(conn: _Connection) -> bool:
            # silcrow:follow
            changed = await self._replicated(
                conn, conn.fetchval(statement, self._location.namespace, key, *args)
            )
            if changed:
                self._tell(key)
            else:
                # It wrote nothing, so waited for nothing, and what it found may be a write whose
                # own wait was cut short.
                await self._fence(conn)
            return changed

        try:
            return await self._attempt(f"{what} {key}", change, write=True)
        except (Ambiguous, asyncio.CancelledError):
            # It may have committed.
            self._tell(key)
            raise

    async def _fence(self, conn: _Connection) -> None:
        """Returns once the standby has every commit `conn` saw."""
        if self._location.standby:
            # § fzk991nvt.c@h81hc
            # silcrow:follow
            await self._replicated(conn, conn.fetchval(SQL["fence"]))

    async def open(self) -> None:
        async def subscribed() -> None:
            await self._attempt("connect", lambda conn: asyncio.sleep(0))
            self._waiters.unwatch("", await self._waiters.watch(""))

        await retry.with_retry(STORE_RETRY, subscribed)
        self._sweep_when_due()

    async def _write(
        self, key: str, parts: Parts, etag: str, expiry: int | None, named: str | None
    ) -> bool:
        numbers = [n for n, _ in parts.changed]
        data = [part for _, part in parts.changed]
        if named is None:
            return await self._change("create", key, SQL["create"], etag, expiry, data)
        return await self._change(
            "cas", key, SQL["cas"], etag, expiry, numbers, data, parts.count, named
        )

    async def _get(self, key: str, *, resolving: bool) -> Object | None:
        async def read(conn: _Connection) -> Object | None:
            found = await conn.fetchrow(SQL["get"], self._location.namespace, key)
            if resolving:
                await self._fence(conn)
            return None if found is None else Object(found["data"], found["etag"])

        return await self._attempt(f"get {key}", read, write=resolving)

    async def _page(
        self, prefix: str, after: str, below: str, most: int
    ) -> list[tuple[str, str, bool]]:
        row = (self._location.namespace, prefix, after, below, most)
        found = await self._attempt(f"list {prefix}", lambda conn: conn.fetch(SQL["list"], *row))
        return [(key, etag, expires) for key, etag, expires in found]

    async def _delete(self, key: str) -> None:
        await self._change("delete", key, SQL["delete"])

    async def _sweep_one(self) -> bool:
        return await self._attempt(
            "sweep", lambda conn: conn.fetchval(SQL["sweep"], self._location.namespace)
        )

    def _tell(self, key: str) -> None:
        """Notifies the listings that wait on `key`, with the keys written while it notified the
        last ones."""
        self._written.add(key)
        if self._telling is None or self._telling.done():
            self._telling = asyncio.create_task(self._notify())

    async def _notify(self) -> None:
        # § wg77e5gqn@9gw4k
        while self._written:
            keys, self._written = sorted(self._written), set()
            payloads = list(_payloads(keys))
            try:
                await self._attempt(
                    "notify", lambda conn, p=payloads: conn.fetch(SQL["notify"], self._channel, p)
                )
            except Fault as e:
                # The listings waiting on them list again at the end of their wait.
                log.debug("%s not notified: %s", keys, e)

    async def _listen(self, ready: Callable[[], None]) -> None:
        """Listens on the namespace's channel, ready once a notification came back: a pooler that
        shares a session between clients takes the `LISTEN` and delivers nothing."""
        heard = asyncio.Event()
        lost = asyncio.Event()

        def notified(_: Any, __: int, ___: str, payload: str) -> None:
            heard.set()
            self._waiters.wake(payload.split("\n"))

        async with asyncio.timeout(2 * CONNECT_TIMEOUT):
            await self._connected()
            conn = await self._connect()
        try:
            conn.add_termination_listener(lambda _: lost.set())
            await conn.add_listener(self._channel, notified)
            await self._attempt("notify", lambda c: c.fetch(SQL["notify"], self._channel, [""]))
            try:
                async with asyncio.timeout(CONNECT_TIMEOUT):
                    await heard.wait()
            except TimeoutError:
                # § wg77e5gqn.b@88j3a
                raise ConfigError(
                    f"{self._where} delivered no notification in {CONNECT_TIMEOUT} s: a pooler "
                    "that shares a session between clients, as PgBouncer in transaction mode, "
                    "cannot; pool by session, or connect to Postgres itself"
                ) from None
            ready()
            # § wg77e5gqn.a@yjtfw
            while not lost.is_set():
                try:
                    async with asyncio.timeout(PING_EVERY):
                        await lost.wait()
                except TimeoutError:
                    await conn.fetchval("SELECT 1", timeout=PING_EVERY)
            raise Transient("the listening connection was lost")
        finally:
            conn.terminate()

    async def close(self) -> None:
        await self._stop_sweep()
        if self._telling is not None:
            await asyncio.wait([self._telling], timeout=CONNECT_TIMEOUT)
            self._telling.cancel()
        await self._waiters.close()
        async with self._lock:
            self._closed = True
            if self._pool is not None:
                try:
                    async with asyncio.timeout(CONNECT_TIMEOUT):
                        await self._pool.close()
                except TimeoutError:
                    self._pool.terminate()


def _payloads(keys: list[str]) -> Iterator[str]:
    """`keys` one per line, in as few payloads as Postgres takes."""
    payload = ""
    for key in keys:
        if payload and len(payload.encode()) + 1 + len(key.encode()) > PAYLOAD_BYTES:
            yield payload
            payload = ""
        payload = f"{payload}\n{key}" if payload else key
    if payload:
        yield payload
