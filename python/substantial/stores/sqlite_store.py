"""The SQLite adapter, over the `sqlite3` of the standard library: the store of one machine."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

from substantial.errors import ConfigError
from substantial.stores import retry
from substantial.stores.base import DAY_MS, Object
from substantial.stores.memory import Clock, wall_clock
from substantial.stores.retry import STORE_RETRY, Ambiguous, Fault, Permanent, Transient
from substantial.stores.sql_store import ATTEMPT_TIMEOUT, Parts, SqlStore, check_version, statements
from substantial.stores.waiting import CONNECT_TIMEOUT, Waiters

log = logging.getLogger("substantial")
SQL = statements("sqlite.sql")
TABLES = {"version", "objects", "parts"}
# The database is the namespace.
NS = ""
# How often a write tries again while another process holds the lock.
BUSY_EVERY = 0.005
# How often a listing that waits looks for the writes of other processes.
CHANGED_EVERY = 0.02


class _Busy(Transient):
    """Another connection holds the write lock: nothing was done."""


class _Changes(Waiters):
    """The listings waiting on a SQLite store. A write of the store wakes them itself; those of
    another connection change `data_version`, read while a listing waits."""

    def __init__(self, version: Callable[[], asyncio.Future[int]]) -> None:
        super().__init__()
        self._version = version
        self._seen: int | None = None
        self._task: asyncio.Task | None = None

    async def _look(self) -> None:
        version = await self._version()
        if version != self._seen:
            self._seen = version
            self.wake(None)

    async def watch(self, prefix: str) -> asyncio.Event:
        # Read before the caller lists, so a write landing after its page is a change.
        await self._look()
        event = await super().watch(prefix)
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._poll())
        return event

    async def _poll(self) -> None:
        # § gb6a2evtg@pqcbx
        while self:
            await asyncio.sleep(CHANGED_EVERY)
            try:
                await self._look()
            except Transient as e:
                log.debug("data_version not read: %s", e)

    async def close(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)


class SqliteStore(SqlStore):
    """`sqlite:<path>`: the database file is the namespace. One connection, in a thread of its
    own, serves the store; a write that finds the lock taken leaves the thread and tries again."""

    def __init__(self, path: str, *, clock: Clock = wall_clock) -> None:
        super().__init__()
        self._path = path
        self._clock = clock
        self._db: sqlite3.Connection | None = None
        self._thread = ThreadPoolExecutor(1, thread_name_prefix="substantial-sqlite")
        self._closed = False
        self._waiters = _Changes(
            lambda: self._on_thread(lambda db: db.execute("PRAGMA data_version").fetchone()[0])
        )

    def _connect(self) -> sqlite3.Connection:
        # § nw02xt8fk@sz0rx
        try:
            db = sqlite3.connect(
                self._path, timeout=CONNECT_TIMEOUT, isolation_level=None, check_same_thread=False
            )
        except sqlite3.Error as e:
            raise ConfigError(f"cannot open {self._path}: {e}") from e
        try:
            mode = db.execute("PRAGMA journal_mode = WAL").fetchone()[0]
            if mode != "wal":
                raise ConfigError(f"{self._path} has no write-ahead log, its journal is {mode}")
            db.execute("PRAGMA synchronous = FULL")
            # § one nw02xt8fk.b@axh94
            db.execute("PRAGMA fullfsync = ON")
            db.execute("PRAGMA foreign_keys = ON")
            self._prepare(db)
            db.execute("PRAGMA busy_timeout = 0")
        except sqlite3.OperationalError as e:
            db.close()
            fault = _fault(e, f"open {self._path}")
            raise (ConfigError(str(fault)) if isinstance(fault, Permanent) else fault) from e
        except sqlite3.DatabaseError as e:
            db.close()
            raise ConfigError(f"{self._path} is not a SQLite database: {e}") from e
        except BaseException:
            db.close()
            raise
        return db

    def _prepare(self, db: sqlite3.Connection) -> None:
        # § xe9hw90a2@6rr2x
        db.execute("BEGIN IMMEDIATE")
        try:
            tables = {name for (name,) in db.execute(SQL["tables"])}
            if not tables:
                for statement in SQL["schema"].split(";"):
                    db.execute(statement)
            elif not tables >= TABLES:
                raise ConfigError(f"{self._path} holds other tables: name a file of its own")
            (version,) = db.execute(SQL["version"]).fetchone()
            check_version(self._path, version)
            db.execute("COMMIT")
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise

    async def _on_thread[T](self, f: Callable[[sqlite3.Connection], T]) -> T:
        def on_thread() -> T:
            if self._db is None:
                self._db = self._connect()
            try:
                return f(self._db)
            except sqlite3.Error as e:
                raise _fault(e, self._path) from e

        if self._closed:
            raise Permanent("the store is closed")
        return await asyncio.get_running_loop().run_in_executor(self._thread, on_thread)

    async def _transact(self, key: str | None, f: Callable[[sqlite3.Connection], bool]) -> bool:
        """`f` in one transaction, once no other process holds the write lock; whether it changed
        `key`, whose listings it wakes."""
        loop = asyncio.get_running_loop()

        def transact(db: sqlite3.Connection) -> bool:
            db.execute("BEGIN IMMEDIATE")
            try:
                changed = f(db)
                db.execute("COMMIT")
            except BaseException as e:
                if db.in_transaction:
                    db.execute("ROLLBACK")
                if not isinstance(e, sqlite3.Error):
                    raise
                raise Ambiguous(f"{self._path}: {e}") from e
            if changed and key is not None:
                # From the thread: a caller cancelled meanwhile would not do it.
                # § one gb6a2evtg@29fn4
                loop.call_soon_threadsafe(self._waiters.wake, [key])
            return changed

        # § nw02xt8fk.a@5ax23
        deadline = loop.time() + ATTEMPT_TIMEOUT
        while True:
            try:
                return await self._on_thread(transact)
            except _Busy:
                if loop.time() >= deadline:
                    raise
                await asyncio.sleep(BUSY_EVERY)

    async def open(self) -> None:
        await retry.with_retry(STORE_RETRY, lambda: self._on_thread(lambda db: None))
        self._sweep_when_due()

    async def _write(
        self, key: str, parts: Parts, etag: str, expiry: int | None, named: str | None
    ) -> bool:
        # § fzg7hw4g5@hckj2
        def write(db: sqlite3.Connection) -> bool:
            now = self._clock()
            row = (NS, key, etag, None if expiry is None else now + expiry * DAY_MS, now)
            if named is None:
                wrote = db.execute(SQL["create"], row).rowcount
            else:
                # § one kaatapbd5@n1tab
                wrote = db.execute(SQL["cas"], (*row, named)).rowcount
            if wrote:
                # § one d4bn4dmmm@cftsv
                db.executemany(SQL["part"], [(NS, key, n, part) for n, part in parts.changed])
                db.execute(SQL["cut"], (NS, key, parts.count))
            return wrote > 0

        return await self._transact(key, write)

    async def _get(self, key: str, *, resolving: bool) -> Object | None:
        # § d4bn4dmmm.a@71780
        rows = await self._on_thread(
            lambda db: db.execute(SQL["get"], (NS, key, self._clock())).fetchall()
        )
        return Object(b"".join(data for _, data in rows), rows[0][0]) if rows else None

    async def _page(
        self, prefix: str, after: str, below: str, most: int
    ) -> list[tuple[str, str, bool]]:
        row = (NS, prefix, after, below, most)
        return await self._on_thread(
            lambda db: db.execute(SQL["list"], (*row, self._clock())).fetchall()
        )

    async def _delete(self, key: str) -> None:
        await self._transact(key, lambda db: db.execute(SQL["delete"], (NS, key)).rowcount > 0)

    async def _sweep_one(self) -> bool:
        return await self._transact(
            None, lambda db: db.execute(SQL["sweep"], (NS, self._clock())).rowcount > 0
        )

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self._stop_sweep()
        await self._waiters.close()

        def close() -> None:
            if self._db is not None:
                self._db.close()

        await asyncio.get_running_loop().run_in_executor(self._thread, close)
        self._thread.shutdown()


def _fault(e: sqlite3.Error, what: str) -> Fault:
    """An error of a read, or of a write before its transaction began."""
    code = getattr(e, "sqlite_errorcode", sqlite3.SQLITE_ERROR) & 0xFF
    text = f"{what}: {e}"
    if code == sqlite3.SQLITE_BUSY:
        return _Busy(text)
    if code in (sqlite3.SQLITE_CANTOPEN, sqlite3.SQLITE_READONLY, sqlite3.SQLITE_NOTADB):
        return Permanent(text)
    return Transient(text)
