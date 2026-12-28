"""What the Redis adapter does beyond the shared contract; all but URL parsing on the standalone
server `SUBSTANTIAL_REDIS_URL` names, the last one on the Sentinel of
`SUBSTANTIAL_REDIS_SENTINEL_URL` (see `dev/compose.yaml`)."""

import asyncio
import contextlib
import hashlib
import random
import re
import secrets
import sys
import time
from collections.abc import AsyncIterator, Awaitable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from conftest import LONG, require_redis, script, value
from redis.asyncio import Redis

from substantial import ConfigError, Context, Password, StoreError, Substantial, workflow
from substantial.stores import (
    Created,
    ListWait,
    RedisLocation,
    Store,
    StoreFailure,
    Written,
    open_store,
    redis_store,
    waiting,
)
from substantial.stores.attempts import measured
from substantial.stores.redis_connect import CAS, Primary
from substantial.stores.redis_store import RedisStore
from substantial.stores.retry import StoreRetry, Transient


def test_urls_need_every_part() -> None:
    ok = RedisLocation.parse("redis://h:6379/ns/sub?db=2&replicas=1")
    assert ok == RedisLocation("standalone", False, (("h", 6379),), "ns/sub", 2, 1, None)
    sentinel = RedisLocation.parse("rediss+sentinel://a:1,[::1]:2/ns?master=m&db=0&replicas=all")
    assert sentinel == RedisLocation("sentinel", True, (("a", 1), ("::1", 2)), "ns", 0, None, "m")
    cluster = RedisLocation.parse("redis+cluster://a:1,b:2/ns?replicas=all")
    assert (cluster.topology, cluster.nodes, cluster.replicas) == (
        "cluster",
        (("a", 1), ("b", 2)),
        None,
    )
    assert RedisLocation.parse("redis://h:1/ns?db=0&replicas=all").replicas is None
    widest = RedisLocation.parse(f"redis://h:1/ns?db={2**32 - 1}&replicas={2**32 - 1}")
    assert (widest.db, widest.replicas) == (2**32 - 1, 2**32 - 1)
    for url in [
        "redis://h:1/ns?db=0",
        "redis://h:1/ns?replicas=0",
        "redis://h/ns?db=0&replicas=0",
        "redis://h:1,g:2/ns?db=0&replicas=0",
        "redis://h:1/?db=0&replicas=0",
        "redis://h:1/a{b}?db=0&replicas=0",
        "redis://h:1/a//b?db=0&replicas=0",
        "redis://h:1/ns?db=x&replicas=0",
        "redis://h:1/ns?db=\u0661&replicas=0",
        "redis://h:1/ns?db=0&replicas=\u0661",
        "redis://h:\u0661/ns?db=0&replicas=0",
        "redis://h:1/ns?db=0&replicas=-1",
        "redis://h:1/ns?db=4294967296&replicas=0",
        "redis://h:1/ns?db=0&replicas=99999999999999999999",
        "redis://h:1/ns?db=0&db=1&replicas=0",
        "redis://h:1/ns?db=0&replicas=0&timeout=1",
        "redis://u:p@h:1/ns?db=0&replicas=0",
        "redis://h:1/ns?db=0&replicas=0#x",
        "redis+sentinel://a:1/ns?db=0&replicas=all",
        "redis+sentinel://a:1/ns?master=&db=0&replicas=all",
        "redis+sentinel://a:1/ns?master=m&db=0&replicas=1",
        "redis+cluster://a:1/ns?replicas=0",
        "redis+cluster://a:1/ns?db=0&replicas=all",
        "valkey://h:1/ns?db=0&replicas=0",
    ]:
        with pytest.raises(ConfigError):
            RedisLocation.parse(url)


def test_redis_urls_without_the_extra_name_it(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in [
        n
        for n in sys.modules
        if n == "redis" or n.startswith(("redis.", "substantial.stores.redis_"))
    ]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "redis", None)
    with pytest.raises(ConfigError, match=r'pip install "substantial\[redis\]"'):
        open_store("redis://127.0.0.1:1/ns?db=0&replicas=0", None)


def test_credentials_are_a_password(monkeypatch: pytest.MonkeyPatch) -> None:
    url = "redis://127.0.0.1:1/ns?db=0&replicas=0"
    assert "hunter2" not in repr(Password("hunter2", username="app"))
    for wrong in ["", None]:
        with pytest.raises(ConfigError):
            Password(wrong)  # type: ignore[arg-type]
    later = datetime.now(UTC) + timedelta(hours=1)
    with pytest.raises(ConfigError, match="a provider returns"):
        open_store(url, Password("p", expires_at=later))
    with pytest.raises(ConfigError, match="a Redis store takes"):
        open_store(url, "environment")  # type: ignore[arg-type]
    monkeypatch.delenv("REDIS_PASSWORD", raising=False)
    with pytest.raises(ConfigError, match="REDIS_PASSWORD"):
        open_store(url, "env")
    monkeypatch.setenv("REDIS_PASSWORD", "p")
    open_store(url, "env")
    open_store(url, None)
    with pytest.raises(ConfigError):
        open_store("s3+http://127.0.0.1:1/b/ns?region=r", Password("p"))


@pytest.fixture
async def admin() -> AsyncIterator[Redis]:
    location = RedisLocation.parse(require_redis("redis"))
    host, port = location.nodes[0]
    client = Redis(host=host, port=port)
    yield client
    await client.aclose()


@contextlib.asynccontextmanager
async def config(admin: Redis, name: str, value: str) -> AsyncIterator[None]:
    before = (await admin.config_get(name))[name]
    await admin.config_set(name, value)
    try:
        yield
    finally:
        await admin.config_set(name, before)


@pytest.mark.failover
async def test_a_server_without_aof_is_refused(admin: Redis) -> None:
    async with config(admin, "appendonly", "no"):
        with pytest.raises(ConfigError, match="no AOF"):
            await Substantial.create(require_redis("redis"))


@pytest.mark.failover
async def test_a_server_that_evicts_is_refused(admin: Redis) -> None:
    async with config(admin, "maxmemory-policy", "allkeys-lru"):
        with pytest.raises(ConfigError, match="allkeys-lru"):
            await Substantial.create(require_redis("redis"))


async def test_a_password_reaches_the_server(admin: Redis) -> None:
    await admin.acl_setuser(
        "substantial-test",
        enabled=True,
        passwords=["+right"],
        keys="*",
        channels="*",
        commands=["+@all"],
    )
    url = require_redis("redis")
    calls: list[int] = []

    async def provider() -> Password:
        calls.append(1)
        return Password("wrong" if len(calls) == 1 else "right", username="substantial-test")

    try:
        with pytest.raises(StoreError, match=r"WRONGPASS|invalid username-password"):
            await Substantial.create(url, credentials=provider)
        sub = await Substantial.create(url, credentials=provider)
        await sub.close()
        assert len(calls) == 2, "asked again after a failed connection, then once"
        right = Password("right", username="substantial-test")
        explicit = await Substantial.open(url, credentials=right)
        await explicit.close()
    finally:
        await admin.acl_deluser("substantial-test")


@contextlib.asynccontextmanager
async def listings(admin: Redis, url: str) -> AsyncIterator[list[int]]:
    """The listings of the namespace of `url` the server runs while in the block, counted in
    `[0]`: MONITOR, not the server's command counts, as other clients list on it meanwhile."""
    index = f"{{{RedisLocation.parse(url).namespace}}}:i"
    counted = [0]

    async def count() -> None:
        async with admin.monitor() as monitor:
            async for command in monitor.listen():
                if command["command"].split(" ")[:2] == ["ZRANGE", index]:
                    counted[0] += 1

    task = asyncio.create_task(count())
    try:
        yield counted
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


async def test_a_waiting_listing_returns_as_a_key_lands_without_polling(admin: Redis) -> None:
    url = require_redis("redis")
    store = open_store(url, None)
    async with listings(admin, url) as listed:
        await store.create("q/a", b"a", expiry=None)
        first = await store.list("q/", start_after=None, max_keys=10, wait=ListWait(0))
        assert first.keys == ["q/a"] and first.etag
        before = listed[0]
        started = time.monotonic()
        unchanged = await store.list(
            "q/", start_after=None, max_keys=10, wait=ListWait(2, first.etag)
        )
        assert unchanged == first
        assert time.monotonic() - started >= 2
        assert listed[0] - before == 1, "listed once, then waited"
    held = asyncio.create_task(
        store.list("q/", start_after=None, max_keys=10, wait=ListWait(20, first.etag))
    )
    await asyncio.sleep(0.5)
    await store.create("other/x", b"x", expiry=None)
    await asyncio.sleep(0.2)
    assert not held.done(), "a key under another prefix does not end the wait"
    await store.create("q/b", b"b", expiry=None)
    # At its deadline the wait answers the page it listed before `q/b` landed: `q/b` in the
    # answer is the key's notification waking it, however long the machine takes to get there.
    woken = await held
    assert woken.keys == ["q/a", "q/b"] and woken.etag != first.etag
    await store.close()


@pytest.mark.parametrize("topology", ["redis", "redis-sentinel", "redis-cluster"])
async def test_a_waiting_listing_wakes_on_a_cas_of_a_key_it_lists(topology: str) -> None:
    store = open_store(require_redis(topology), None)
    created = await store.create("runs/c", b"head 1", expiry=None)
    assert isinstance(created, Created)
    first = await store.list("runs/c", start_after=None, max_keys=1, wait=ListWait(0))
    held = asyncio.create_task(
        store.list("runs/c", start_after=None, max_keys=1, wait=ListWait(20, first.etag))
    )
    await asyncio.sleep(0.5)
    assert not held.done(), "an unchanged page waits"
    started = time.monotonic()
    written = await store.cas("runs/c", b"head 2", created.etag, expiry=None)
    assert isinstance(written, Written)
    woken = await asyncio.wait_for(held, 10)
    assert woken.keys == ["runs/c"] and woken.etag != first.etag
    assert time.monotonic() - started < 10, "woken by the cas, not by the end of its wait"
    again = await store.list("runs/c", start_after=None, max_keys=1, wait=ListWait(0))
    assert again.etag == woken.etag
    await store.delete("runs/c")
    gone = await store.list("runs/c", start_after=None, max_keys=1, wait=ListWait(0))
    assert gone.keys == [] and gone.etag != woken.etag
    await store.close()


async def test_a_cas_reads_the_value_when_the_etag_kept_is_not_the_one_named(admin: Redis) -> None:
    url = require_redis("redis")
    store = open_store(url, None)
    assert isinstance(store, RedisStore)
    created = await store.create("k", b"1", expiry=None)
    assert isinstance(created, Created)
    # As a key written before the scripts kept its ETag, then one whose ETag kept is not its own.
    await admin.hdel(store._etags, "k")
    second = await store.cas("k", b"2", created.etag, expiry=None)
    assert isinstance(second, Written)
    await admin.hset(store._etags, "k", created.etag[::-1])
    third = await store.cas("k", b"3", second.etag, expiry=None)
    assert isinstance(third, Written)
    assert await store.cas("k", b"4", second.etag, expiry=None) == "mismatch"
    # The ETag of a key gone names nothing, the one kept included.
    await admin.delete(store._key("k"))
    assert await store.cas("k", b"4", third.etag, expiry=None) == "mismatch"
    assert await value(store, "k") is None
    await store.close()


async def test_a_cas_takes_the_etag_kept_without_hashing_the_value(admin: Redis) -> None:
    store = open_store(require_redis("redis"), None)
    assert isinstance(store, RedisStore)
    created = await store.create("k", b"1", expiry=None)
    assert isinstance(created, Created)
    # Bytes no script wrote, which a hash of the value would tell from those the ETag names.
    await admin.set(store._key("k"), b"other")
    assert isinstance(await store.cas("k", b"2", created.etag, expiry=None), Written)
    await store.close()


def sent_by(monkeypatch) -> list[list[Any]]:
    """The arguments of each run of `cas.lua` a store asks for from now on, after the keys."""
    sent: list[list[Any]] = []
    evalsha = Redis.evalsha

    async def recorded(self: Redis, sha: str, n: int, *args: Any) -> Any:
        if sha == CAS.sha:
            sent.append(list(args[n:]))
        return await evalsha(self, sha, n, *args)

    monkeypatch.setattr(Redis, "evalsha", recorded)
    return sent


async def test_a_cas_over_its_own_write_sends_what_differs(admin: Redis, monkeypatch) -> None:
    url = require_redis("redis")
    one, two = open_store(url, None), open_store(url, None)
    assert isinstance(one, RedisStore)
    sent = sent_by(monkeypatch)

    async def write(store: Store, data: bytes, named: str, expiry: int | None = None) -> str:
        sent.clear()
        done = await store.cas("k", data, named, expiry=expiry)
        assert done == Written(hashlib.sha1(data).hexdigest())
        assert await value(two, "k") == data
        assert await admin.hget(one._etags, "k") == done.etag.encode()
        return done.etag

    first = bytes(range(256)) * 40
    created = await one.create("k", first, expiry=None)
    assert isinstance(created, Created)
    grown = first[:5000] + b"!" + first[5001:] + b"tail"
    named = await write(one, grown, created.etag)
    assert [args[7:] for args in sent] == [[len(first), 4096, grown[4096:5120], 10240, b"tail"]]
    assert sent[0][1] == b"", "without the whole value"
    # Two parts that touch travel as one range, and equal bytes as none.
    again = b"x" * 2048 + grown[2048:]
    named = await write(one, again, named)
    assert [args[7:] for args in sent] == [[len(grown), 0, b"x" * 2048]]
    named = await write(one, again, named)
    assert [args[7:] for args in sent] == [[len(again)]]

    named = await write(one, first[:3000], named)
    assert [args[1] for args in sent] == [first[:3000]], "a shorter value whole"
    named = await write(two, first, named)
    named = await write(one, grown, named)
    assert [args[1] for args in sent] == [grown], "over the write of another store, whole"
    named = await write(one, first + b"longer", named, expiry=1)
    assert [args[1] for args in sent] == [first + b"longer"], "with an expiry, whole"
    assert await admin.pttl(one._key("k")) > 0
    named = await write(one, grown + b"longer", named)
    assert [args[1] for args in sent] == [grown + b"longer"]
    assert await admin.pttl(one._key("k")) == -1
    assert await one.cas("k", again, created.etag, expiry=None) == "mismatch"
    await one.delete("k")
    assert not one._kept._values
    await one.close()
    await two.close()


async def test_a_cas_writes_ranges_only_onto_the_value_named(admin: Redis, monkeypatch) -> None:
    store = open_store(require_redis("redis"), None)
    assert isinstance(store, RedisStore)
    sent = sent_by(monkeypatch)
    old, new = b"0" * 3000, b"0" * 3000 + b"1"
    named = hashlib.sha1(old).hexdigest()
    written = Written(hashlib.sha1(new).hexdigest())
    key = store._key("k")

    async def after(*change: Any) -> tuple[Any, bytes | None]:
        """A cas of `new` once `change` ran on the server behind the store's back."""
        await store.delete("k")
        assert isinstance(await store.create("k", old, expiry=None), Created)
        await admin.execute_command(*change)
        sent.clear()
        done = await store.cas("k", new, named, expiry=None)
        assert [args[1] for args in sent] == [b"", new], "the ranges refused, then the whole"
        return done, await admin.get(key)

    # A key gone while its ETag is still kept: `SETRANGE` would fill it with zeros.
    assert await after("DEL", key) == ("mismatch", None)
    assert await after("SET", key, b"0" * 2999) == (written, new)
    assert await after("HSET", store._etags, "k", "f" * 40) == (written, new)
    # The same bytes written with an expiry, which a write without one clears.
    assert await after("ZADD", store._expiries, 2**50, "k") == (written, new)
    assert await admin.zscore(store._expiries, "k") is None
    await store.close()


async def test_a_user_denied_a_range_leaves_the_key_as_it_was(admin: Redis) -> None:
    for denied in ("setrange", "strlen"):
        async with user(admin, "+@all", f"-{denied}") as name:
            store = open_store(require_redis("redis"), Password("right", username=name))
            assert isinstance(store, RedisStore)
            created = await store.create("k", b"0" * 3000, expiry=None)
            assert isinstance(created, Created)
            with pytest.raises(StoreFailure, match="permission"):
                await store.cas("k", b"1" * 3000, created.etag, expiry=None)
            assert await admin.get(store._key("k")) == b"0" * 3000
            assert await admin.hget(store._etags, "k") == created.etag.encode()
            await store.close()


async def test_two_stores_write_one_key_in_turns() -> None:
    url = require_redis("redis")
    pair = open_store(url, None), open_store(url, None)
    rng = random.Random(7)
    data = b""
    created = await pair[0].create("k", data, expiry=None)
    assert isinstance(created, Created)
    named = created.etag
    for _ in range(300):
        store = rng.choice(pair)
        at = rng.randrange(len(data) + 1)
        over = rng.choice([0, 1, 1024, 3000])
        data = data[:at] + rng.randbytes(rng.choice([0, 1, 1024, 2500])) + data[at + over :]
        done = await store.cas("k", data, named, expiry=None)
        assert done == Written(hashlib.sha1(data).hexdigest())
        named = done.etag
        assert await value(rng.choice(pair), "k") == data
    for store in pair:
        await store.close()


async def test_a_waiting_listing_on_a_closed_store_fails_at_once() -> None:
    store = open_store(require_redis("redis"), None)
    await store.list("q/", start_after=None, max_keys=10, wait=ListWait(1))
    await store.close()
    started = time.monotonic()
    with pytest.raises(StoreFailure, match="closed"):
        await store.list("q/", start_after=None, max_keys=10, wait=ListWait(1))
    assert time.monotonic() - started < 1


async def test_no_cap_on_connections() -> None:
    # § x2qrbh9jk.c@nj2xw
    store = open_store(require_redis("redis"), None)

    async def attempts_of_a_get(key: str) -> int:
        with measured() as sent:
            assert await store.get(key) is None
        return sent.n

    first = await store.list("held/", start_after=None, max_keys=1, wait=ListWait(0))
    held = [
        asyncio.create_task(
            store.list(f"held/{i}/", start_after=None, max_keys=1, wait=ListWait(20, first.etag))
        )
        for i in range(110)
    ]
    await asyncio.sleep(0.5)
    # Far within the listings held, however slow the machine is to open the connections.
    async with asyncio.timeout(10):
        assert await store.get("held/k") is None
        assert isinstance(await store.create("held/k", b"k", expiry=None), Created)
        # More commands in flight at once than redis-py's pool holds unless given a size, each
        # answered at its first attempt.
        gets = await asyncio.gather(*(attempts_of_a_get(f"other/{i}") for i in range(150)))
        assert gets == [1] * 150
    assert not any(task.done() for task in held)
    for task in held:
        task.cancel()
    await asyncio.gather(*held, return_exceptions=True)
    await store.close()


@contextlib.asynccontextmanager
async def user(admin: Redis, *commands: str) -> AsyncIterator[str]:
    """An ACL user of password `right` allowed `commands`, deleted after the block."""
    name = f"substantial-test-{secrets.token_hex(4)}"
    await admin.acl_setuser(
        name, enabled=True, passwords=["+right"], keys="*", channels="*", commands=list(commands)
    )
    try:
        yield name
    finally:
        await admin.acl_deluser(name)


def test_a_replica_that_loads_is_asked_for_again_not_refused() -> None:
    """A former primary back as a replica: its AOF is off while its primary's data loads."""
    loading = {"role": "slave", "aof_enabled": 0, "maxmemory_policy": "noeviction"}
    for url, cluster in [
        ("redis+sentinel://h:1/ns?master=m&db=0&replicas=all", 0),
        ("redis+cluster://h:1/ns?replicas=all", 1),
    ]:
        store = open_store(url, None)
        assert isinstance(store, RedisStore)
        with pytest.raises(Transient, match="no longer the primary"):
            store._connector._check("h:1", loading | {"cluster_enabled": cluster})
        with pytest.raises(ConfigError, match="no AOF"):
            store._connector._check("h:1", loading | {"cluster_enabled": cluster, "role": "master"})
    store = open_store("redis://h:1/ns?db=0&replicas=0", None)
    assert isinstance(store, RedisStore)
    with pytest.raises(ConfigError, match="name its primary"):
        store._connector._check("h:1", loading | {"cluster_enabled": 0, "aof_enabled": 1})


def test_a_server_that_loads_its_data_is_asked_again_not_refused() -> None:
    """What Valkey 9.2 answers while it reads its AOF at start."""
    loading = {"role": "master", "loading": 1, "aof_enabled": 0, "maxmemory_policy": "noeviction"}
    for url, cluster in [
        ("redis://h:1/ns?db=0&replicas=0", 0),
        ("redis+sentinel://h:1/ns?master=m&db=0&replicas=all", 0),
        ("redis+cluster://h:1/ns?replicas=all", 1),
    ]:
        store = open_store(url, None)
        assert isinstance(store, RedisStore)
        with pytest.raises(Transient, match="loading its data"):
            store._connector._check("h:1", loading | {"cluster_enabled": cluster})


async def test_a_user_denied_waitaof_is_refused_as_such(admin: Redis) -> None:
    async with user(admin, "+@all", "-waitaof") as name:
        with pytest.raises(StoreError, match="no permissions"):
            await Substantial.create(
                require_redis("redis"), credentials=Password("right", username=name)
            )


async def test_a_user_of_the_documented_permissions_serves_and_waits(admin: Redis) -> None:
    text = Path(__file__).parents[2].joinpath("docs/interfaces.md").read_text()
    [line] = [line for line in text.splitlines() if "A user restricted by ACL needs" in line]
    named = re.findall(r"`([A-Z][A-Z ]+)`", line.partition("on a cluster")[0])
    commands = ["+" + name.lower().replace(" ", "|") for name in named]
    async with user(admin, "-@all", *commands) as name:

        @workflow
        async def once(c: Context) -> int:
            return await c.step("s", lambda: 1)

        url = require_redis("redis")
        credentials = Password("right", username=name)
        sub = await Substantial.create(url, credentials=credentials)
        other = await Substantial.open(url, credentials=credentials)
        async with script(sub, [once]):
            run = await other.start(once)
            assert await run.result(timeout=LONG) == 1
        await other.close()
        await sub.close()


async def test_a_hung_password_provider_fails_only_its_attempt(
    admin: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(redis_store, "ATTEMPT_TIMEOUT", 0.5)
    async with user(admin, "+@all") as name:
        calls: list[int] = []

        async def provider() -> Password:
            calls.append(1)
            if len(calls) == 1:
                await asyncio.Event().wait()
            return Password("right", username=name)

        store = open_store(require_redis("redis"), provider)
        async with asyncio.timeout(10):
            assert await value(store, "k") is None
        assert len(calls) == 2
        await store.close()


async def subscribers(admin: Redis, user: str) -> list[int]:
    """The ids of the subscribed connections of `user`."""
    return [int(c["id"]) for c in await admin.client_list(_type="pubsub") if c["user"] == user]


async def test_a_subscription_lost_again_resubscribes_at_once(
    admin: Redis, monkeypatch: pytest.MonkeyPatch
) -> None:
    url = require_redis("redis")
    # Not reset by a subscription, a backoff doubling from 100 ms would pause 51 s before the
    # tenth: far beyond a reconnection, seconds at most on a loaded machine.
    retry = StoreRetry(attempts=5, initial=timedelta(milliseconds=100), max=timedelta(hours=1))
    monkeypatch.setattr(waiting, "STORE_RETRY", retry)
    async with user(admin, "+@all") as name:
        store = open_store(url, Password("right", username=name))
        await store.list("q/", start_after=None, max_keys=10, wait=ListWait(1))
        [subscribed] = await subscribers(admin, name)
        for loss in range(1, 11):
            assert await admin.client_kill_filter(user=name) >= 1
            started = time.monotonic()
            while not (again := [i for i in await subscribers(admin, name) if i > subscribed]):
                assert time.monotonic() - started < 20, f"subscribed again after loss {loss}"
                await asyncio.sleep(0.01)
            [subscribed] = again
        await store.close()


async def test_a_server_refused_at_the_first_subscription_is_asked_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = open_store(require_redis("redis"), None)
    assert isinstance(store, RedisStore)
    found = store._notifications._primary
    asked: list[int] = []

    async def misconfigured_once() -> Primary:
        asked.append(1)
        if len(asked) == 1:
            raise ConfigError("maxmemory-policy is allkeys-lru")
        return await found()

    monkeypatch.setattr(store._notifications, "_primary", misconfigured_once)
    async with asyncio.timeout(10):
        listed = await store.list("q/", start_after=None, max_keys=10, wait=ListWait(1))
    assert listed.keys == [] and len(asked) == 2
    await store.close()


async def test_a_start_from_another_client_comes_through_the_wait() -> None:
    @workflow
    async def answer(c: Context) -> int:
        return 42

    url = require_redis("redis")
    sub = await Substantial.create(url)
    async with sub.worker([answer], preset="script", max_idle=timedelta(minutes=5)):
        await asyncio.sleep(0.5)
        other = await Substantial.open(url)
        started = time.monotonic()
        run = await other.start(answer)
        assert await run.result(timeout=LONG) == 42
        assert time.monotonic() - started < 2
        await other.close()
    await sub.close()


async def test_a_run_ends_on_redis_through_a_script_worker() -> None:
    @workflow
    async def double(c: Context, n: int) -> int:
        return n * 2

    sub = await Substantial.create(require_redis("redis"))
    async with script(sub, [double]):
        assert await (await sub.start(double, {"n": 21})).result(timeout=LONG) == 42
    await sub.close()


async def test_a_primary_without_a_replica_online_answers_nothing_and_is_asked_for_again() -> None:
    url = require_redis("redis-sentinel")
    store = open_store(url, None)
    assert isinstance(store, RedisStore)

    async def on_promoted[T](answer: Awaitable[T]) -> T:
        await store.open()
        promoted = store._current
        assert promoted is not None
        # As just promoted, its replicas still syncing.
        promoted.replicas = 0
        answered = await answer
        assert store._current is not promoted, "the primary is asked for again"
        return answered

    try:
        # The attempt on it wrote nothing: the next one created the key.
        assert isinstance(await on_promoted(store.create("k", b"v", expiry=None)), Created)
        read = await on_promoted(store.get("k"))
        assert read is not None and read.data == b"v"
        await on_promoted(store.delete("k"))
        assert await value(store, "k") is None
    finally:
        await store.close()


async def test_an_expiry_is_the_servers_own(admin: Redis) -> None:
    url = require_redis("redis")
    ns = RedisLocation.parse(url).namespace
    store = open_store(url, None)
    obj, expiries, etags = f"{{{ns}}}:o:runs/e", f"{{{ns}}}:e", f"{{{ns}}}:t"
    try:
        # § hxvcx7f2a@z1pr2
        await store.create("runs/e", b"one", expiry=1)
        day = 86_400_000
        left = await admin.pttl(obj)
        assert day - 60_000 < left <= day, left
        assert await admin.zscore(expiries, "runs/e") is not None
        read = await store.get("runs/e")
        assert read is not None
        # § one rz3se15bd@aqx19
        assert read.etag == hashlib.sha1(b"one").hexdigest()
        assert await admin.hget(etags, "runs/e") == read.etag.encode()
        assert isinstance(await store.cas("runs/e", b"two", read.etag, expiry=None), Written)
        assert await admin.hget(etags, "runs/e") == hashlib.sha1(b"two").hexdigest().encode()
        assert await admin.pttl(obj) == -1, "a write without an expiry clears it"
        assert await admin.zscore(expiries, "runs/e") is None
        # A key the server expired leaves the index at the next write of an expiry.
        await admin.pexpire(obj, 1)
        await admin.zadd(expiries, {"runs/e": 0})
        await asyncio.sleep(0.01)
        listed = await store.list("runs/", start_after=None, max_keys=10, wait=None)
        assert listed.keys == ["runs/e"]
        await store.create("runs/f", b"f", expiry=1)
        listed = await store.list("runs/", start_after=None, max_keys=10, wait=None)
        assert listed.keys == ["runs/f"]
        assert await store.get("runs/e") is None
        assert await admin.hget(etags, "runs/e") is None, "its ETag goes with its index member"
        await store.delete("runs/f")
        assert await admin.hget(etags, "runs/f") is None
    finally:
        await store.close()
