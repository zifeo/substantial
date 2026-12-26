"""The SQL stores: their URLs, their tables, and the races a value held in several rows opens."""

from __future__ import annotations

import asyncio
import os
import random
import secrets
import sqlite3
import subprocess
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import asyncpg
import pytest
from conftest import POSTGRES_URL, eventually, kind, reached, require_postgres, value
from test_store_contract import T0, Clock, etag, exact_expiry

from substantial.errors import ConfigError
from substantial.stores import ListWait, Password, Store, open_store
from substantial.stores.attempts import measured
from substantial.stores.base import DAY_MS, Created, Written
from substantial.stores.postgres_store import PAYLOAD_BYTES, PostgresStore, _payloads
from substantial.stores.postgres_store import SQL as POSTGRES
from substantial.stores.retry import Transient
from substantial.stores.sql import PostgresLocation
from substantial.stores.sql_store import Parts, SqlStore
from substantial.stores.sqlite_store import SqliteStore
from substantial.stores.waiting import Subscription

OK = "postgres://h:1/db/ns?tls=on&standby=sync&connections=2"
STANDBY = "substantial-postgres-39602"


@pytest.fixture
async def raw() -> AsyncIterator[asyncpg.Connection]:
    conn = await connect()
    yield conn
    await conn.close()


async def connect(database: str | None = None) -> asyncpg.Connection:
    at = PostgresLocation.parse(reached(POSTGRES_URL))
    return await asyncpg.connect(
        host=at.host,
        port=at.port,
        user=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
        database=database or at.database,
    )


@pytest.fixture
async def postgres() -> AsyncIterator[PostgresStore]:
    store = open_store(require_postgres(), "env")
    assert isinstance(store, PostgresStore)
    yield store
    await store.close()


@asynccontextmanager
async def fresh_database(admin: asyncpg.Connection, options: str = "") -> AsyncIterator[str]:
    name = f"test_{secrets.token_hex(6)}"
    await admin.execute(f"CREATE DATABASE {name} {options}")
    try:
        yield name
    finally:
        await admin.execute(f"DROP DATABASE {name} WITH (FORCE)")


def on_database(name: str) -> str:
    at = PostgresLocation.parse(reached(POSTGRES_URL))
    return f"postgres://{at.host}:{at.port}/{name}/ns?tls=off&standby=sync&connections=3"


def test_a_postgres_url_names_every_part() -> None:
    at = PostgresLocation.parse(OK)
    assert (at.host, at.port, at.database, at.namespace) == ("h", 1, "db", "ns")
    assert at.tls and at.standby and at.connections == 2
    assert PostgresLocation.parse(OK.replace("h:1", "[::1]:1")).host == "::1"
    for wrong, why in [
        (OK.replace("h:1", "h"), "host:port"),
        (OK.replace("h:1", "u:p@h:1"), "credentials"),
        (OK.replace("/ns", ""), "namespace"),
        (OK.replace("&standby=sync", ""), "standby is required"),
        (OK.replace("sync", "async"), "sync or none"),
        (OK.replace("tls=on", "tls=yes"), "on or off"),
        (OK.replace("connections=2", "connections=1"), "from 2"),
        (OK + "&db=1", "unknown query parameter db"),
        (OK + "&tls=on", "given twice"),
        (OK + "#x", "fragment"),
    ]:
        with pytest.raises(ConfigError, match=why):
            PostgresLocation.parse(wrong)


async def test_a_postgres_store_takes_a_user_and_its_password(monkeypatch) -> None:
    for refused in (None, "environment"):
        with pytest.raises(ConfigError, match="takes"):
            open_store(OK, refused)  # type: ignore[arg-type]
    monkeypatch.delenv("PGUSER")
    with pytest.raises(ConfigError, match="PGUSER"):
        open_store(OK, "env")
    url = require_postgres()
    with pytest.raises(ConfigError, match="username"):
        await open_store(url, Password("p")).open()
    asked = 0

    def provider() -> Password:
        nonlocal asked
        asked += 1
        return Password(os.environ["PGPASSWORD"], "substantial")

    store = open_store(url, provider)
    await store.open()
    assert asked == 1, "one password for every connection"
    await store.close()


def test_sqlite_takes_no_credentials(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="no credentials"):
        open_store(f"sqlite:{tmp_path}/x.db", "env")


async def test_postgres_writes_the_parts_that_differ(postgres: PostgresStore, raw) -> None:
    async def written() -> dict[int, str]:
        rows = await raw.fetch(
            "SELECT n, xmin::text FROM substantial.parts WHERE ns = $1 AND key = 'runs/h'",
            postgres._location.namespace,
        )
        return dict(rows)

    first = bytes(range(256)) * 40
    await postgres.create("runs/h", first, expiry=None)
    before = await written()
    assert len(before) == 10
    grown = first[:5000] + b"!" + first[5001:] + b"tail"
    read = await etag(postgres, "runs/h")
    assert isinstance(await postgres.cas("runs/h", grown, read, expiry=None), Written)
    after = await written()
    assert {n for n in after if after[n] != before.get(n)} == {4, 10}
    assert await value(postgres, "runs/h") == grown
    read = await etag(postgres, "runs/h")
    await postgres.cas("runs/h", first[:1500], read, expiry=None)
    assert sorted(await written()) == [0, 1]
    assert await value(postgres, "runs/h") == first[:1500]


async def test_sqlite_writes_the_parts_that_differ(tmp_path: Path) -> None:
    store = SqliteStore(str(tmp_path / "x.db"))
    first = bytes(range(256)) * 40
    await store.create("runs/h", first, expiry=None)
    changes = await store._on_thread(lambda db: db.total_changes)
    grown = first[:5000] + b"!" + first[5001:] + b"tail"
    await store.cas("runs/h", grown, await etag(store, "runs/h"), expiry=None)
    assert await store._on_thread(lambda db: db.total_changes) - changes == 3, (
        "the object and two parts"
    )
    assert await value(store, "runs/h") == grown
    await store.close()


def sent_by(store: SqlStore, monkeypatch) -> list[Parts]:
    """What each write of the store sends its database from now on."""
    sent: list[Parts] = []
    write = store._write

    async def recorded(key: str, parts: Parts, *rest: Any) -> bool:
        sent.append(parts)
        return await write(key, parts, *rest)

    monkeypatch.setattr(store, "_write", recorded)
    return sent


@pytest.fixture(params=["sqlite", "postgres"])
async def pair(request, tmp_path: Path) -> AsyncIterator[tuple[SqlStore, SqlStore]]:
    """Two stores of one namespace, as two processes open."""
    url, login = (
        (f"sqlite:{tmp_path}/x.db", None)
        if request.param == "sqlite"
        else (require_postgres(), "env")
    )
    one, two = open_store(url, login), open_store(url, login)
    assert isinstance(one, SqlStore) and isinstance(two, SqlStore)
    yield one, two
    await one.close()
    await two.close()


async def test_a_cas_over_its_own_write_sends_the_parts_that_differ(
    pair: tuple[SqlStore, SqlStore], monkeypatch
) -> None:
    one, two = pair
    sent = sent_by(one, monkeypatch)

    async def write(store: SqlStore, data: bytes, named: str, expiry: int | None = None) -> str:
        done = await store.cas("runs/h", data, named, expiry=expiry)
        assert isinstance(done, Written)
        assert await value(two, "runs/h") == data
        return done.etag

    def numbers() -> list[int]:
        return [n for n, _ in sent[-1].changed]

    first = bytes(range(256)) * 40
    created = await one.create("runs/h", first, expiry=None)
    assert isinstance(created, Created) and numbers() == list(range(10))
    grown = first[:5000] + b"!" + first[5001:] + b"tail"
    named = await write(one, grown, created.etag)
    assert numbers() == [4, 10]
    named = await write(one, grown, named)
    assert numbers() == []
    named = await write(one, first[:1500], named)
    assert numbers() == [1] and sent[-1].count == 2

    assert await one.cas("runs/h", b"stale" * 1000, created.etag, expiry=None) == "mismatch"
    named = await write(two, first, named)
    named = await write(one, grown, named)
    assert numbers() == list(range(11)), "over the write of another store"
    named = await write(one, first, named, expiry=1)
    named = await write(one, grown, named)
    assert numbers() == list(range(11)), "a value that expires is not kept"
    await one.delete("runs/h")
    assert not one._kept._values and one._kept._bytes == 0


async def test_two_stores_write_one_key_in_turns(pair: tuple[SqlStore, SqlStore]) -> None:
    rng = random.Random(7)
    data = b""
    created = await pair[0].create("runs/h", data, expiry=None)
    assert isinstance(created, Created)
    named = created.etag
    for _ in range(150):
        store = rng.choice(pair)
        at = rng.randrange(len(data) + 1)
        over = rng.choice([0, 1, 1024, 3000])
        data = data[:at] + rng.randbytes(rng.choice([0, 1, 1024, 2500])) + data[at + over :]
        done = await store.cas("runs/h", data, named, expiry=None)
        assert isinstance(done, Written)
        named = done.etag
        assert await value(rng.choice(pair), "runs/h") == data


async def waiting_on_a_lock(raw: asyncpg.Connection, statement: str) -> None:
    """Until a statement of a store waits for a transaction of a test."""

    async def waits() -> bool:
        return await raw.fetchval(
            "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
            "AND query = $1)",
            statement,
        )

    await eventually("a statement waiting on a lock", waits)


async def test_a_create_that_waited_for_a_delete_keeps_its_parts(
    postgres: PostgresStore, raw
) -> None:
    ns = postgres._location.namespace
    await postgres.create("runs/h", b"old" * 1000, expiry=None)
    other = await connect()
    deleting = other.transaction()
    await deleting.start()
    await other.fetchval(POSTGRES["delete"], ns, "runs/h")
    creating = asyncio.create_task(postgres.create("runs/h", b"new", expiry=None))
    await waiting_on_a_lock(raw, POSTGRES["create"])
    await deleting.commit()
    await other.close()
    assert isinstance(await creating, Created)
    assert await value(postgres, "runs/h") == b"new"


@pytest.mark.parametrize("create", [True, False])
async def test_a_delete_that_waited_for_a_cas_removes_its_parts(
    postgres: PostgresStore, raw, create: bool
) -> None:
    ns = postgres._location.namespace
    await postgres.create("runs/h", b"0" * 2048, expiry=None)
    other = await connect()
    writing = other.transaction()
    await writing.start()
    named = await etag(postgres, "runs/h")
    sent = ([2], [b"2"], 3)
    assert await other.fetchval(POSTGRES["cas"], ns, "runs/h", "e2", None, *sent, named)
    deleting = asyncio.create_task(postgres.delete("runs/h"))
    await waiting_on_a_lock(raw, POSTGRES["delete"])
    creating = asyncio.create_task(postgres.create("runs/h", b"new", expiry=None))
    if create:
        await waiting_on_a_lock(raw, POSTGRES["create"])
    else:
        creating.cancel()
        await asyncio.gather(creating, return_exceptions=True)
    await writing.commit()
    await other.close()
    await deleting
    left = "SELECT count(*) FROM substantial.parts WHERE ns = $1"
    if create and await creating != "exists":
        assert await value(postgres, "runs/h") == b"new"
        assert await raw.fetchval(left, ns) == 1
    elif create:
        assert await value(postgres, "runs/h") is None
        assert await raw.fetchval(left, ns) == 0


def docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True, capture_output=True, timeout=60)


@pytest.mark.failover
async def test_a_write_waits_for_the_standby_even_when_its_wait_is_cancelled(
    postgres: PostgresStore, raw
) -> None:
    await postgres.open()
    ns = postgres._location.namespace
    docker("pause", STANDBY)
    try:
        creating = asyncio.create_task(postgres.create("runs/h", b"v", expiry=None))

        async def cancelled() -> bool:
            return await raw.fetchval(
                "SELECT bool_or(pg_cancel_backend(pid)) FROM pg_stat_activity "
                "WHERE wait_event = 'SyncRep' AND query = $1",
                POSTGRES["create"],
            )

        await eventually("the create cancelled", cancelled)

        async def visible() -> bool:
            found = await raw.fetchval("SELECT 1 FROM substantial.objects WHERE ns = $1", ns)
            return found == 1

        await eventually("the commit visible on the primary alone", visible)
        await asyncio.sleep(1)
        assert not creating.done(), "acknowledged without its standby"
    finally:
        docker("unpause", STANDBY)
    assert isinstance(await asyncio.wait_for(creating, 30), Created)
    assert await value(postgres, "runs/h") == b"v"


@pytest.mark.failover
async def test_a_write_that_changed_nothing_waits_for_the_standby(
    postgres: PostgresStore, raw
) -> None:
    await postgres.create("runs/h", b"v", expiry=None)
    docker("pause", STANDBY)
    try:
        deleting = asyncio.create_task(postgres.delete("runs/h"))

        async def cancelled() -> bool:
            return await raw.fetchval(
                "SELECT bool_or(pg_cancel_backend(pid)) FROM pg_stat_activity "
                "WHERE wait_event = 'SyncRep' AND query = $1",
                POSTGRES["delete"],
            )

        await eventually("the delete cancelled", cancelled)
        await asyncio.sleep(1)
        assert not deleting.done(), "acknowledged by a delete that found nothing"
        again = asyncio.create_task(postgres.delete("runs/h"))
        await asyncio.sleep(0.5)
        assert not again.done(), "acknowledged on what another delete left unconfirmed"
    finally:
        docker("unpause", STANDBY)
    await asyncio.wait_for(asyncio.gather(deleting, again), 30)


async def test_a_write_whose_connection_is_cut_is_resolved(postgres: PostgresStore, raw) -> None:
    """The server closes the connection of a write that waits for a lock: nothing was written, and
    the store reads the key back, then writes again."""
    created = await postgres.create("runs/h", b"old", expiry=None)
    assert isinstance(created, Created)
    other = await connect()
    holding = other.transaction()
    await holding.start()
    ns = postgres._location.namespace
    await other.execute(
        "SELECT FROM substantial.objects WHERE ns = $1 AND key = 'runs/h' FOR UPDATE", ns
    )

    async def write() -> tuple[object, int]:
        with measured() as sent:
            return await postgres.cas("runs/h", b"new", created.etag, expiry=None), sent.n

    writing = asyncio.create_task(write())
    await waiting_on_a_lock(raw, POSTGRES["cas"])
    await raw.execute(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
        "WHERE wait_event_type = 'Lock' AND query = $1",
        POSTGRES["cas"],
    )
    await holding.rollback()
    await other.close()
    written, attempts = await writing
    assert isinstance(written, Written) and attempts == 3, "the cut write, the get, the write"
    assert await value(postgres, "runs/h") == b"new"


async def test_the_environment_does_not_change_a_postgres_store(monkeypatch) -> None:
    monkeypatch.setenv("PGTARGETSESSIONATTRS", "standby")
    monkeypatch.setenv("PGSSLNEGOTIATION", "direct")
    monkeypatch.setenv("PGOPTIONS", "-c default_transaction_read_only=on")
    store = open_store(require_postgres(), "env")
    assert isinstance(await store.create("runs/h", b"v", expiry=None), Created)
    await store.close()


async def test_a_cancelled_write_that_committed_is_told(
    postgres: PostgresStore, monkeypatch
) -> None:
    await postgres.open()
    listing = asyncio.create_task(waiting(postgres, "due/x/", seconds=15))
    await asyncio.sleep(0.3)
    committed = asyncio.Event()
    answered = postgres._replicated

    async def silent(conn, write):
        await answered(conn, write)
        committed.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(postgres, "_replicated", silent)
    creating = asyncio.create_task(postgres.create("due/x/a", b"", expiry=None))
    await committed.wait()
    creating.cancel()
    assert await asyncio.wait_for(listing, 5) == ["due/x/a"]


async def test_postgres_uses_a_schema_made_beforehand(raw) -> None:
    async with fresh_database(raw) as name:
        admin = await connect(name)
        await admin.execute("CREATE SCHEMA substantial")
        await admin.close()
        store = open_store(on_database(name), "env")
        await store.open()
        assert kind(await store.create("runs/h", b"v", expiry=None)) == "created"
        await store.close()


async def test_a_store_that_waited_for_the_tables_finds_them(raw) -> None:
    async with fresh_database(raw) as name:
        other = await connect(name)
        creating = other.transaction()
        await creating.start()
        await other.execute(POSTGRES["lock"])
        store = open_store(on_database(name), "env")

        async def opened() -> int:
            with measured() as sent:
                await store.open()
            return sent.n

        opening = asyncio.create_task(opened())
        await waiting_on_a_lock(raw, POSTGRES["lock"])
        await other.execute(POSTGRES["schema"])
        await creating.commit()
        assert await opening == 1, "it creates no table again"
        await other.close()
        await store.close()


async def test_a_database_in_another_encoding_is_refused(raw) -> None:
    latin = "ENCODING 'LATIN1' LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0"
    async with fresh_database(raw, latin) as name:
        store = open_store(on_database(name), "env")
        with pytest.raises(ConfigError, match="UTF-8"):
            await store.open()
        await store.close()


async def test_a_pooler_that_shares_sessions_is_refused() -> None:
    store = open_store(reached("SUBSTANTIAL_PGBOUNCER_URL"), "env")
    with pytest.raises(ConfigError, match="PgBouncer in transaction mode"):
        await store.open()
    await store.close()


async def test_postgres_checks_its_tables(raw) -> None:
    role = f"role_{secrets.token_hex(6)}"
    await raw.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'secret'")
    try:
        async with fresh_database(raw) as name:
            url = on_database(name)
            for _ in range(2):
                with pytest.raises(ConfigError, match=r"CREATE TABLE substantial\.objects"):
                    await open_store(url, Password("secret", role)).open()
            both = [open_store(url, "env"), open_store(url, "env")]
            await asyncio.gather(*(s.open() for s in both))
            for s in both:
                await s.close()
            admin = await connect(name)
            await admin.execute(
                f"GRANT USAGE ON SCHEMA substantial TO {role};"
                "GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA substantial "
                f"TO {role}"
            )
            granted = open_store(url, Password("secret", role))
            await granted.open()
            assert kind(await granted.create("runs/h", b"v", expiry=None)) == "created"
            await granted.delete("runs/h")
            await granted.close()
            await admin.execute("UPDATE substantial.version SET version = 7")
            await admin.close()
            with pytest.raises(ConfigError, match=r"version 7.* version 1"):
                await open_store(url, "env").open()
    finally:
        await raw.execute(f"DROP ROLE {role}")


async def test_sqlite_checks_its_tables(tmp_path: Path) -> None:
    path = tmp_path / "x.db"
    other = sqlite3.connect(path)
    other.execute("CREATE TABLE version (v)")
    other.commit()
    other.close()
    with pytest.raises(ConfigError, match="other tables"):
        await SqliteStore(str(path)).open()
    path.unlink()
    store = SqliteStore(str(path))
    await store.open()
    await store._on_thread(lambda db: db.execute("UPDATE version SET version = 7"))
    await store.close()
    with pytest.raises(ConfigError, match=r"version 7.* version 1"):
        await SqliteStore(str(path)).open()
    (tmp_path / "text.db").write_text("not a database, " * 100)
    for wrong in ("text.db", "missing/x.db"):
        with pytest.raises(ConfigError):
            await SqliteStore(str(tmp_path / wrong)).open()


async def test_postgres_opens_at_most_its_connections(raw) -> None:
    async with fresh_database(raw) as name:
        store = open_store(on_database(name), "env")
        await store.open()
        # The etag of an empty page, asked once: a listing that asked for its own after the writes
        # below would wait for another change.
        page = {"start_after": None, "max_keys": 10}
        empty = (await store.list("due/", **page, wait=ListWait(seconds=0))).etag
        wait = ListWait(seconds=5, etag=empty)
        waits = [asyncio.create_task(store.list(f"due/{i}/", **page, wait=wait)) for i in range(40)]
        await asyncio.gather(*(store.create(f"runs/{i}", b"v", expiry=None) for i in range(40)))
        count = "SELECT count(*) FROM pg_stat_activity WHERE datname = $1"
        assert await raw.fetchval(count, name) == 3
        started = time.monotonic()
        await asyncio.gather(*(store.create(f"due/{i}/x", b"", expiry=None) for i in range(40)))
        assert [(await w).keys for w in waits] == [[f"due/{i}/x"] for i in range(40)]
        assert time.monotonic() - started < 4, "woken, not at the end of the wait"
        await store.close()


async def waiting(store: Store, prefix: str, *, seconds: int) -> list[str]:
    """The keys of a listing once they changed."""
    first = await store.list(prefix, start_after=None, max_keys=10, wait=ListWait(seconds=0))
    listing = await store.list(
        prefix, start_after=None, max_keys=10, wait=ListWait(seconds=seconds, etag=first.etag)
    )
    return listing.keys


@pytest.mark.parametrize("adapter", ["sqlite", "postgres"])
async def test_a_write_of_another_store_wakes_a_listing(adapter: str, tmp_path: Path) -> None:
    url, credentials = (
        (f"sqlite:{tmp_path}/x.db", None) if adapter == "sqlite" else (require_postgres(), "env")
    )
    one, other = open_store(url, credentials), open_store(url, credentials)
    await one.open()
    await other.open()
    for key, write in [
        ("due/x/a", lambda: other.create("due/x/a", b"", expiry=None)),
        ("due/x/b", lambda: one.create("due/x/b", b"", expiry=None)),
    ]:
        listing = asyncio.create_task(waiting(one, "due/x/", seconds=10))
        await asyncio.sleep(0.3)
        started = time.monotonic()
        await write()
        assert key in await listing
        assert time.monotonic() - started < 5
    await one.close()
    await other.close()


async def test_a_lost_subscription_wakes_the_listings(postgres: PostgresStore, raw) -> None:
    await postgres.open()
    listing = asyncio.create_task(waiting(postgres, "due/x/", seconds=15))
    await asyncio.sleep(0.3)
    # A key of the namespace no one notifies, then the listening connection cut.
    await raw.fetchval(
        POSTGRES["create"], postgres._location.namespace, "due/x/a", "e", None, [b""]
    )
    started = time.monotonic()
    await raw.fetch(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE 'LISTEN%' "
        "AND query LIKE $1",
        f"%{postgres._channel}%",
    )
    assert await listing == ["due/x/a"]
    assert time.monotonic() - started < 10


async def test_a_refusal_counts_only_before_the_first_subscription() -> None:
    answers: list[Exception | None] = [None, ConfigError("a standby"), None]
    asked = 0

    async def listen(ready) -> None:
        nonlocal asked
        asked += 1
        answer = answers.pop(0)
        if answer is not None:
            raise answer
        ready()
        if not answers:
            await asyncio.Event().wait()
        raise Transient("lost")

    subscription = Subscription("c", listen)
    await subscription.watch("k")

    async def subscribed_again() -> bool:
        return asked == 3 and subscription._ready.is_set()

    await eventually("subscribed again after a refusal", subscribed_again)
    await subscription.watch("k")
    await subscription.close()

    async def refused(_) -> None:
        raise ConfigError("a pooler")

    subscription = Subscription("c", refused)
    for _ in range(2):
        with pytest.raises(ConfigError, match="a pooler"):
            await subscription.watch("k")
    await subscription.close()


async def test_a_standby_met_after_open_is_retried(postgres: PostgresStore, monkeypatch) -> None:
    await postgres.create("runs/h", b"v", expiry=None)
    # asyncpg 0.30 keeps a connection the sweep was opening while the others expired.
    await asyncio.wait([postgres._sweeping, postgres._telling])
    await postgres._pool.expire_connections()
    connect_once, met = postgres._connect, 0

    async def failing_over(*args, **kwargs):
        nonlocal met
        met += 1
        if met == 1:
            raise ConfigError("is a standby")
        return await connect_once()

    monkeypatch.setattr(postgres._pool, "_connect", failing_over)
    assert await value(postgres, "runs/h") == b"v"
    assert met >= 2


async def test_sqlite_waits_for_the_lock_of_another_process(tmp_path: Path) -> None:
    path = str(tmp_path / "x.db")
    store = SqliteStore(path)
    await store.create("runs/a", b"v", expiry=None)
    other = sqlite3.connect(path, isolation_level=None)
    other.execute("BEGIN IMMEDIATE")
    creating = asyncio.create_task(store.create("runs/b", b"w", expiry=None))
    await asyncio.sleep(0.2)
    assert await asyncio.wait_for(value(store, "runs/a"), 1) == b"v", "a read goes on"
    assert not creating.done()
    other.execute("ROLLBACK")
    other.close()
    assert isinstance(await asyncio.wait_for(creating, 5), Created)
    await store.close()


async def test_a_sqlite_store_outlives_a_write_it_cannot_encode(tmp_path: Path) -> None:
    store = SqliteStore(str(tmp_path / "x.db"))
    with pytest.raises(UnicodeEncodeError):
        await store._transact("k", lambda db: bool(db.execute("SELECT ?", ("\ud800",))))
    assert isinstance(await store.create("runs/h", b"v", expiry=None), Created)
    await store.close()
    await store.close()


async def test_sqlite_syncs_each_commit(tmp_path: Path) -> None:
    store = SqliteStore(str(tmp_path / "x.db"))
    asked = {}
    for name in ("journal_mode", "synchronous", "fullfsync", "foreign_keys"):
        asked[name] = await store._on_thread(
            lambda db, n=name: db.execute(f"PRAGMA {n}").fetchone()[0]
        )
    assert asked == {"journal_mode": "wal", "synchronous": 2, "fullfsync": 1, "foreign_keys": 1}
    await store.close()


async def test_sqlite_expires_keys_exactly_and_sweeps_them(tmp_path: Path) -> None:
    clock = Clock(T0)
    path = str(tmp_path / "x.db")
    store = SqliteStore(path, clock=clock)
    await exact_expiry(store, clock)
    for i in range(3):
        await store.create(f"runs/{i}", b"x" * 3000, expiry=1)
    clock.at += 2 * DAY_MS
    await store.close()
    again = SqliteStore(path, clock=clock)
    await again.open()

    def rows(table: str) -> list:
        return sqlite3.connect(path).execute(f"SELECT DISTINCT key FROM {table}").fetchall()

    async def swept() -> bool:
        return sorted(rows("objects")) == sorted(rows("parts")) == [("runs/e",), ("runs/kept",)]

    await eventually("the expired keys swept", swept)
    await again.close()


async def test_postgres_expires_keys_and_sweeps_them(postgres: PostgresStore, raw) -> None:
    ns = postgres._location.namespace
    for key in ("runs/a", "runs/b", "runs/held"):
        await postgres.create(key, b"x" * 3000, expiry=1)
    await postgres.create("runs/kept", b"k", expiry=None)
    left = await raw.fetchval(
        "SELECT min(expires_at) - (extract(epoch FROM now()) * 1000)::bigint "
        "FROM substantial.objects WHERE ns = $1",
        ns,
    )
    assert DAY_MS - 60_000 < left <= DAY_MS
    read = await etag(postgres, "runs/a")
    await raw.execute(
        "UPDATE substantial.objects SET expires_at = 1 WHERE ns = $1 AND expires_at > 0", ns
    )
    assert await value(postgres, "runs/a") is None
    assert await postgres.cas("runs/a", b"y", read, expiry=None) == "mismatch"
    listed = await postgres.list("runs/", start_after=None, max_keys=10, wait=None)
    assert listed.keys == ["runs/kept"]
    assert isinstance(await postgres.create("runs/a", b"new", expiry=None), Created)
    assert await value(postgres, "runs/a") == b"new"
    other = await connect()
    async with other.transaction():
        await other.execute(
            "SELECT FROM substantial.objects WHERE ns = $1 AND key = 'runs/held' FOR UPDATE", ns
        )
        await asyncio.wait_for(postgres._sweep(), 10)
    keys = "SELECT DISTINCT key FROM substantial.parts WHERE ns = $1 ORDER BY key"
    assert [k for (k,) in await raw.fetch(keys, ns)] == ["runs/a", "runs/held", "runs/kept"]
    await postgres._sweep()
    await other.close()
    assert [k for (k,) in await raw.fetch(keys, ns)] == ["runs/a", "runs/kept"]


def test_a_notification_holds_as_many_keys_as_postgres_takes() -> None:
    keys = [f"runs/{i:0100}" for i in range(500)]
    payloads = list(_payloads(keys))
    assert [k for p in payloads for k in p.split("\n")] == keys
    assert max(len(p) for p in payloads) <= PAYLOAD_BYTES and len(payloads) == 7
