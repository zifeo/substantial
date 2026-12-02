"""Waiting listings of the S3 adapter on `h3+http://`, against the fake h3 server of
`fake_h3`, down to a worker waiting on them."""

from __future__ import annotations

import asyncio
import secrets
import time
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
from conftest import Recording, eventually, value
from fake_h3 import CREDENTIALS, FakeH3

from substantial import Context, Substantial, minutes, workflow
from substantial.stores import ListWait, Store, StoreFailure, open_store


@pytest.fixture
async def h3() -> AsyncIterator[FakeH3]:
    async with FakeH3() as h:
        yield h


@pytest.fixture
async def store(h3: FakeH3) -> AsyncIterator[Store]:
    s = open_store(h3.url(secrets.token_hex(8)), CREDENTIALS)
    yield s
    await s.close()


def signed(headers: dict[str, str]) -> list[str]:
    return headers["authorization"].split("SignedHeaders=")[1].split(",")[0].split(";")


def inline(seconds: int, etag: str | None = None) -> ListWait:
    """A wait that asks for the bodies of the keys it lists."""
    return ListWait(seconds, etag, inline=True)


async def five_keys(store: Store) -> None:
    """Keys of 1 byte, 0 bytes, past 64 KiB, 2 bytes and 0 bytes."""
    values = [b"a", b"", b"x" * 65_537, b"dd", b""]
    for key, data in zip(["q/a", "q/b", "q/c", "q/d", "q/e"], values, strict=True):
        await store.create(key, data, expiry=None)


async def test_a_listing_carries_the_bodies_it_asks_for(h3: FakeH3, store: Store) -> None:
    await five_keys(store)
    plain = await store.list("q/", start_after=None, max_keys=10, wait=ListWait(0))
    assert plain.inline == {}
    assert "x-herald-inline-bytes" not in h3.listed[-1].headers
    listed = await store.list("q/", start_after=None, max_keys=10, wait=inline(0))
    assert listed.keys == plain.keys
    assert listed.etag == plain.etag, "the same listing etag"
    headers = h3.listed[-1].headers
    assert headers["x-herald-inline-bytes"] == "65536"
    assert "x-herald-inline-bytes" in signed(headers)
    # Each body with the ETag a get answers, which a cas then names; past 64 KiB, none.
    assert sorted(listed.inline) == ["q/a", "q/b", "q/d", "q/e"]
    for key, found in listed.inline.items():
        assert found == await store.get(key), key


async def test_bodies_past_the_budget_of_an_answer_are_left_out(h3: FakeH3, store: Store) -> None:
    await five_keys(store)
    h3.inline_budget = 1
    listed = await store.list("q/", start_after=None, max_keys=10, wait=inline(0))
    # `q/d` does not fit in what `q/a` left, and nothing after it is inlined.
    assert sorted(listed.inline) == ["q/a", "q/b"]
    assert len(listed.keys) == 5


async def test_an_empty_body_written_as_an_empty_element_is_an_empty_value(
    h3: FakeH3, store: Store
) -> None:
    await five_keys(store)
    h3.inline = "self-closing"
    listed = await store.list("q/", start_after=None, max_keys=10, wait=inline(0))
    assert sorted(listed.inline) == ["q/a", "q/b", "q/d", "q/e"]
    assert listed.inline["q/e"] == await store.get("q/e")


async def test_a_count_that_differs_from_the_bodies_is_a_store_failure(
    h3: FakeH3, store: Store
) -> None:
    await five_keys(store)
    h3.inline = "miscounted"
    with pytest.raises(StoreFailure, match="x-herald-inline-count") as failure:
        await store.list("q/", start_after=None, max_keys=10, wait=inline(0))
    # § yqchtxhbj.a@zye76
    assert failure.value.message
    assert len(h3.listed) == 1, "not retried"


async def test_a_server_refusing_bodies_answers_listings_without_them(
    h3: FakeH3, store: Store
) -> None:
    await store.create("q/a", b"a", expiry=None)
    h3.inline = "refused"
    # § yqchtxhbj.b@7pr7y
    listed = await store.list("q/", start_after=None, max_keys=10, wait=inline(0))
    assert listed.keys == ["q/a"]
    assert listed.etag is not None and listed.inline == {}
    # The store asks no more, even of a server that would answer.
    h3.inline = "answered"
    again = await store.list("q/", start_after=None, max_keys=10, wait=inline(0))
    assert again.inline == {}
    assert len(h3.listed) == 2, "one listing sent again, one listing"
    assert all("x-herald-inline-bytes" not in listed.headers for listed in h3.listed)


async def test_a_server_without_bodies_answers_listings_as_before(h3: FakeH3, store: Store) -> None:
    await store.create("q/a", b"a", expiry=None)
    h3.inline = "unknown"
    listed = await store.list("q/", start_after=None, max_keys=10, wait=inline(0))
    assert listed.keys == ["q/a"]
    assert listed.etag is not None and listed.inline == {}
    assert len(h3.listed) == 1


@workflow
async def twice(c: Context, pad: str) -> int:
    a: int = await c.receive("go")
    b: int = await c.receive("go")
    return a + b + len(pad)


async def result_wait(h3: FakeH3, pad: int) -> tuple[int, int]:
    """The gets and listings of the client's `result` wait on a run padded with `pad` bytes of
    input, held in its head, while two messages from another client make it commit twice before
    its end."""
    url = h3.url(secrets.token_hex(8))
    other = await Substantial.create(url, credentials=CREDENTIALS)
    client = Recording(open_store(url, CREDENTIALS))
    sub = await Substantial._create(client)
    async with other.worker([twice], preset="script"):
        run = await other.start(twice, {"pad": "x" * pad})
        await asyncio.sleep(0.3)
        got, listed = len(client.got), len(client.listed)
        waiting = asyncio.create_task(
            sub.run(twice, run.chain).result(timeout=timedelta(seconds=10))
        )
        for go in (1, 2):
            await asyncio.sleep(0.3)
            await run.send("go", go)
        assert await waiting == 3 + pad
    await sub.close()
    await other.close()
    return len(client.got) - got, len(client.listed) - listed


async def test_a_result_wait_reads_each_commit_from_its_listing(h3: FakeH3) -> None:
    got, listed = await result_wait(h3, 0)
    # § y025f8qen.f@mt34r
    assert got == 1, f"the first read alone, then {listed} listings"
    assert listed >= 2


@pytest.mark.parametrize(("pad", "budget"), [(70_000, 1 << 20), (0, 0)])
async def test_a_head_listed_without_its_body_is_read(h3: FakeH3, pad: int, budget: int) -> None:
    # Past 64 KiB, the head carries no body; within it, none fits a budget of 0.
    h3.inline_budget = budget
    got, listed = await result_wait(h3, pad)
    assert got == 1 + listed, "a read after each listing"
    assert all(listed.inlined == 0 for listed in h3.listed)


@pytest.mark.parametrize("refusal", ["refused", "unknown"])
async def test_a_result_wait_on_a_server_refusing_bodies_reads_each_commit(
    h3: FakeH3, refusal: str
) -> None:
    h3.inline = refusal  # type: ignore[assignment]
    got, listed = await result_wait(h3, 0)
    assert got == 1 + listed


@workflow
async def once(c: Context) -> int:
    return await c.receive("go")


async def test_a_result_wait_ended_on_the_same_etag_reads_nothing(h3: FakeH3) -> None:
    # No bodies, and holds cut short: each listing that ends unchanged would cost a read.
    h3.inline, h3.max_hold = "unknown", 0.2
    url = h3.url(secrets.token_hex(8))
    other = await Substantial.create(url, credentials=CREDENTIALS)
    client = Recording(open_store(url, CREDENTIALS))
    sub = await Substantial._create(client)
    async with other.worker([once], preset="script"):
        run = await other.start(once)
        await asyncio.sleep(0.3)
        got = len(client.got)
        waiting = asyncio.create_task(
            sub.run(once, run.chain).result(timeout=timedelta(seconds=10))
        )
        await asyncio.sleep(1.2)
        await run.send("go", 7)
        assert await waiting == 7
    await sub.close()
    await other.close()
    head = [listed for listed in h3.listed if listed.prefix.endswith(f"runs/{run.chain}")]
    changed = [listed for listed in head if listed.headers.get("x-herald-wait-etag") != listed.etag]
    assert len(head) - len(changed) >= 2, "listings that ended unchanged"
    # § y025f8qen.g@6dabq
    assert len(client.got) - got == 1 + len(changed), "a read after each change alone"


async def test_an_immediate_answer_carries_the_etag(h3: FakeH3, store: Store) -> None:
    assert store.capabilities.wait
    await store.create("q/a", b"a", expiry=None)
    plain = await store.list("q/", start_after=None, max_keys=10, wait=None)
    assert plain.etag is None
    assert "x-herald-wait-seconds" not in h3.listed[-1].headers
    started = time.monotonic()
    first = await store.list("q/", start_after=None, max_keys=10, wait=ListWait(0))
    assert first.keys == ["q/a"]
    assert first.etag is not None
    headers = h3.listed[-1].headers
    assert headers["x-herald-wait-seconds"] == "0"
    assert "x-herald-wait-etag" not in headers
    assert "x-herald-wait-seconds" in signed(headers)
    again = await store.list("q/", start_after=None, max_keys=10, wait=ListWait(0, first.etag))
    assert again == first
    assert time.monotonic() - started < 1


async def test_a_held_wait_is_answered_by_a_change(h3: FakeH3, store: Store) -> None:
    await store.create("q/a", b"a", expiry=None)
    etag = (await store.list("q/", start_after=None, max_keys=10, wait=ListWait(0))).etag
    held = asyncio.create_task(
        store.list("q/", start_after=None, max_keys=10, wait=ListWait(10, etag))
    )

    async def holding() -> bool:
        return h3.holds == 1

    await eventually("a held listing", holding)
    started = time.monotonic()
    await store.create("q/b", b"b", expiry=None)
    woken = await held
    assert time.monotonic() - started < 2
    assert woken.keys == ["q/a", "q/b"]
    assert woken.etag is not None and woken.etag != etag
    listed = h3.listed[-1]
    assert listed.woken
    assert (
        listed.headers["x-herald-wait-seconds"],
        listed.headers["x-herald-wait-etag"],
    ) == (
        "10",
        etag,
    )
    assert {"x-herald-wait-etag", "x-herald-wait-seconds"} <= set(signed(listed.headers))


async def test_a_wait_that_ends_unchanged_keeps_the_etag(h3: FakeH3, store: Store) -> None:
    await store.create("q/a", b"a", expiry=None)
    await store.create("other/x", b"x", expiry=None)
    before = await store.list("q/", start_after=None, max_keys=10, wait=ListWait(0))
    started = time.monotonic()
    held = asyncio.create_task(
        store.list("q/", start_after=None, max_keys=10, wait=ListWait(2, before.etag))
    )

    async def holding() -> bool:
        return h3.holds == 1

    await eventually("a held listing", holding)
    await store.create("other/y", b"y", expiry=None)
    assert await held == before
    assert time.monotonic() - started >= 2
    assert not h3.listed[-1].woken


async def test_a_missing_etag_is_a_store_failure(h3: FakeH3, store: Store) -> None:
    h3.omit_etag = True
    with pytest.raises(StoreFailure, match="x-herald-listing-etag"):
        await store.list("q/", start_after=None, max_keys=10, wait=ListWait(0))
    assert len(h3.listed) == 1, "a missing etag is not retried"
    await store.list("q/", start_after=None, max_keys=10, wait=None)


async def test_a_start_from_another_client_comes_through_the_wait(h3: FakeH3) -> None:
    @workflow
    async def answer(c: Context) -> int:
        return 42

    url = h3.url("e2e")
    sub = await Substantial.create(url, credentials=CREDENTIALS)
    # Past max_idle only a waiting listing can bring the run to the worker.
    async with sub.worker([answer], preset="script", max_idle=minutes(5)):

        async def holding() -> bool:
            return h3.holds >= 1

        await eventually("a held listing", holding)
        other = await Substantial.open(url, credentials=CREDENTIALS)
        started = time.monotonic()
        run = await other.start(answer)
        assert await run.result(timeout=timedelta(seconds=10)) == 42
        assert time.monotonic() - started < 10
        assert any(listed.woken for listed in h3.listed)
        await other.close()
    await sub.close()


@workflow
async def countdown(c: Context, n: int) -> str:
    await c.sleep(timedelta(seconds=1))
    if n > 0:
        await c.continue_as_new({"n": n - 1})
    return "liftoff"


async def test_a_result_is_waited_on_its_head_through_a_continuation(h3: FakeH3) -> None:
    sub = await Substantial.create(h3.url("results"), credentials=CREDENTIALS)
    async with sub.worker([countdown], preset="script"):
        run = await sub.start(countdown, {"n": 1})
        assert await run.result(timeout=timedelta(seconds=10)) == "liftoff"
    head = f"results/runs/{run.chain}"
    waits = [listed for listed in h3.listed if listed.prefix.startswith("results/runs/")]
    assert {listed.prefix for listed in waits} == {head}, "the chain's head, continued in place"
    assert waits[0].headers["x-herald-wait-seconds"] == "0", "the first takes the etag"
    assert all(listed.headers["x-herald-wait-seconds"] == "20" for listed in waits[1:]), waits
    assert any(listed.woken for listed in waits), "a commit of the head wakes the wait"
    await sub.close()


async def test_a_get_is_not_queued_behind_waiting_listings(h3: FakeH3, store: Store) -> None:
    first = await store.list("p0/", start_after=None, max_keys=1, wait=ListWait(0))
    # As 16 workers serving 4 workflows each hold 64.
    held = [
        asyncio.create_task(
            store.list(f"p{i}/", start_after=None, max_keys=1, wait=ListWait(2, first.etag))
        )
        for i in range(64)
    ]

    async def holding() -> bool:
        return h3.holds >= 64

    await eventually("64 held listings", holding, within=1)
    started = time.monotonic()
    assert await value(store, "k") is None
    took = time.monotonic() - started
    await asyncio.gather(*held)
    assert took < 0.5, f"a get took {took:.2f} s behind 64 held listings"


async def test_a_run_ends_promptly_with_4_workflows_waiting(h3: FakeH3) -> None:
    async def one(c: Context) -> int:
        return 1

    flows = [workflow(name=f"pool-{n}")(one) for n in "abcd"]
    async with (
        Substantial.create(h3.url("pool"), credentials=CREDENTIALS) as sub,
        sub.worker(flows, preset="script"),
    ):

        async def holding() -> bool:
            return h3.holds >= 4

        await eventually("a held listing per workflow", holding)
        started = time.monotonic()
        run = await sub.start(flows[0])
        assert await run.result(timeout=timedelta(seconds=10)) == 1
        took = time.monotonic() - started
    assert took < 2, f"a run took {took:.2f} s"


async def test_a_bucket_is_used_whatever_its_versioning(h3: FakeH3) -> None:
    # The fake answers no versioning request: an adapter reading it would fail to open.
    url = h3.url("unversioned")
    # § x79k6r9e5@p171q
    await (await Substantial.create(url, credentials=CREDENTIALS)).close()
    await (await Substantial.open(url, credentials=CREDENTIALS)).close()
    assert not [target for _, target in h3.requests if "versioning" in target]
