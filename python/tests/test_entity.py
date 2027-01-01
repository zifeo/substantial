import asyncio
from datetime import UTC, datetime
from pathlib import Path

import pytest

import substantial as s


async def test_archival_cannot_change_the_validated_state() -> None:
    pending: dict[str, int] = {}

    def increment(state: dict[str, int]) -> int:
        nonlocal pending
        pending = state
        state["n"] += 1
        return state["n"]

    def observe(event: s.Observed) -> None:
        if isinstance(event, s.StoreOp) and event.op == "create" and pending.get("n") == 33:
            pending["n"] = 999

    definition = s.entity(
        "snapshot",
        lambda: {"n": 0},
        lifetime=s.Lifetime.forever,
        commands={"increment": increment},
        queries={"value": lambda state: state["n"]},
    )
    async with s.Substantial.create("memory://snapshot", observe=observe) as sub:
        ref = sub.entity(definition, "key")
        for n in range(1, 34):
            assert await ref.increment() == n
        assert pending["n"] == 999
        assert await ref.value() == 33


async def test_nested_receipts_must_remain_readable_in_rust() -> None:
    definition = s.entity(
        "nested",
        lambda: {},
        lifetime=s.Lifetime.forever,
        commands={"echo": lambda state, v: v},
        queries={},
    )
    async with s.Substantial.create("memory://nested") as sub:
        c = sub.entity(definition, "a")
        value: object = None
        for _ in range(124):
            value = [value]
        assert await c.echo(value) == value
        with pytest.raises(s.InvalidArgument):
            await c.echo([value])


def add(state: dict[str, int], n: int) -> int:
    state["total"] += n
    return state["total"]


def invalid(state: dict[str, int]) -> float:
    state["total"] = 42
    return float("nan")


counter = s.entity(
    "counter",
    lambda: {"total": 0},
    lifetime=s.Lifetime.forever,
    commands={"add": add, "invalid": invalid},
    queries={"total": lambda state: state["total"]},
)


async def test_entity_reopens_and_replays_the_original_reply(tmp_path: Path) -> None:
    url = tmp_path.as_uri()
    async with s.Substantial.create(url) as sub:
        c = sub.entity(counter, "repo")
        assert await c.total() == 0
        assert await c.call(add, 2, request_id="first") == 2
        for _ in range(34):
            await c.add(1)
    async with s.Substantial.open(url) as sub:
        c = sub.entity(counter, "repo")
        assert await c.add(2, request_id="first") == 2
        with pytest.raises(s.InvalidArgument):
            await c.add(3, request_id="first")
        with pytest.raises(s.InvalidArgument):
            await c.invalid()
        assert await c.total() == 36
        with pytest.raises(s.InvalidArgument):
            sub.entity(counter, "../escape")


async def test_clients_share_only_one_business_key(tmp_path: Path) -> None:
    url = tmp_path.as_uri()
    async with s.Substantial.create(url) as a, s.Substantial.open(url) as b:
        x, y = a.entity(counter, "a"), b.entity(counter, "a")
        assert await asyncio.gather(x.add(1, request_id="same"), y.add(1, request_id="same")) == [
            1,
            1,
        ]
        replies = await asyncio.gather(*(ref.add(1) for ref in [x, y] * 4))
        assert sorted(replies) == list(range(2, 10))
        assert await b.entity(counter, "b").total() == 0
        assert await y.total() == 9


async def test_revision_closure_and_request_lifetime() -> None:
    async with s.Substantial.create("memory://guard") as sub:
        a = sub.entity(counter, "key")
        assert (await a.snapshot()).revision == 0
        assert await a.add(1) == 1
        first = a.if_revision(1)
        assert await first.add(2, request_id="first") == 3
        await a.add(1)
        assert await first.add(2, request_id="first") == 3
        with pytest.raises(s.RevisionConflict):
            await first.add(1)
        await a.if_revision(3).close(request_id="finish")
        await a.if_revision(3).close(request_id="finish")
        assert await a.snapshot() == s.EntitySnapshot(4, {"total": 4}, True)
        with pytest.raises(s.EntityClosed):
            await a.add(3)
        defn = s.entity(
            "managed",
            lambda: {"total": 0},
            lifetime=s.Lifetime.standard,
            commands={"add": add},
            queries={},
        )
        b = sub.entity(defn, "key")
        with pytest.raises(s.RequestExpired):
            await b.add(1, request_id="1/old")
        rid = s.entity_request_id()
        assert await b.add(1, request_id=rid) == 1
        await b.close()
        assert await b.add(1, request_id=rid) == 1


async def test_a_retry_cannot_recreate_an_expired_entity_in_virtual_time() -> None:
    definition = s.entity(
        "managed",
        lambda: {"total": 0},
        lifetime=s.Lifetime.ephemeral,
        commands={"add": add},
        queries={},
    )
    async with s.testing.Env.open(now=datetime(1970, 1, 1, tzinfo=UTC)) as env:
        key = env.entity(definition, "repo")
        rid = env.entity_request_id()
        with pytest.raises(s.InvalidArgument):
            await key.add(1, request_id="00/id")
        assert await key.if_revision(0).add(1, request_id=rid) == 1
        assert await key.if_revision(0).add(1, request_id=rid) == 1
        await env.advance(s.days(1))
        assert (await key.snapshot()).closed
        await env.advance(s.days(1))
        with pytest.raises(s.RequestExpired):
            await key.if_revision(0).add(1, request_id=rid)
        assert (await key.snapshot()).revision == 0
        assert await key.add(2) == 2
