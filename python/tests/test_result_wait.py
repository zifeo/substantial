"""What a `result` wait reads: the end, not each commit before it, and at once when a worker of the
same handle writes it."""

import asyncio
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from conftest import LONG, Recording, blocked_with, fresh_store, script

from substantial import (
    Context,
    Fail,
    InvalidArgument,
    RunBlocked,
    RunFailed,
    Substantial,
    WaitTimeout,
    testing,
    workflow,
)
from substantial.stores import Created, ListWait, Store, Written

STEPS = 12


@workflow
async def steps(c: Context, n: int) -> int:
    for i in range(n):
        await c.step(f"s{i}", asyncio.sleep, 0.01)
    return n


@workflow
async def failing(c: Context) -> None:
    await c.step("s", asyncio.sleep, 0.01)
    raise Fail("Refused", "no")


@pytest.fixture(params=["redis", "sqlite", "postgres"])
def waiting(request: pytest.FixtureRequest) -> str:
    return request.param


async def test_a_wait_for_an_end_passes_over_the_writes_before_it(
    waiting: str, tmp_path: Path
) -> None:
    store = fresh_store(waiting, tmp_path)
    await store.open()
    created = await store.create("runs/c", b"0", expiry=None)
    assert isinstance(created, Created)
    # Its prefix alone: neither its end nor its write is that of `runs/c`.
    await store.create("runs/c2", b"0", expiry=1)
    first = await store.list("runs/c", start_after=None, max_keys=1, wait=ListWait(0))
    held = asyncio.create_task(
        store.list(
            "runs/c", start_after=None, max_keys=1, wait=ListWait(20, first.etag, ending=True)
        )
    )
    await asyncio.sleep(0.3)
    written = await store.cas("runs/c", b"1", created.etag, expiry=None)
    assert isinstance(written, Written)
    await asyncio.sleep(0.5)
    assert not held.done(), "a write without an expiry is no end"
    ended = await store.cas("runs/c", b"2", written.etag, expiry=30)
    assert isinstance(ended, Written)
    listed = await asyncio.wait_for(held, 5)
    assert listed.keys == ["runs/c"] and listed.etag != first.etag

    # Landed before the wait began, an end is answered at once; so is a removal.
    wait = ListWait(20, first.etag, ending=True)
    again = store.list("runs/c", start_after=None, max_keys=1, wait=wait)
    assert (await asyncio.wait_for(again, 5)).etag == listed.etag
    await store.delete("runs/c")
    gone = store.list("runs/c", start_after=None, max_keys=1, wait=ListWait(20, "x", ending=True))
    assert (await asyncio.wait_for(gone, 5)).keys == ["runs/c2"]
    # Nothing left under the prefix at all.
    await store.delete("runs/c2")
    gone = store.list("runs/c", start_after=None, max_keys=1, wait=ListWait(20, "x", ending=True))
    assert (await asyncio.wait_for(gone, 5)).keys == []
    await store.close()


async def test_a_wait_for_an_end_answers_what_changed_when_it_is_over(
    waiting: str, tmp_path: Path
) -> None:
    store = fresh_store(waiting, tmp_path)
    await store.open()
    created = await store.create("runs/c", b"0", expiry=None)
    assert isinstance(created, Created)
    first = await store.list("runs/c", start_after=None, max_keys=1, wait=ListWait(0))
    await store.cas("runs/c", b"1", created.etag, expiry=None)
    started = time.monotonic()
    wait = ListWait(1, first.etag, ending=True)
    listed = await store.list("runs/c", start_after=None, max_keys=1, wait=wait)
    assert time.monotonic() - started > 0.9 and listed.etag != first.etag
    await store.close()


async def test_a_client_elsewhere_reads_a_head_twice_however_many_its_commits(
    waiting: str, tmp_path: Path
) -> None:
    store = fresh_store(waiting, tmp_path)
    client = Recording(store)
    # Two handles, as two processes: the worker of one tells nothing to the waits of the other.
    sub, other = await Substantial._create(store), await Substantial._create(client)
    run = await sub.start(steps, {"n": STEPS})
    got = len(client.got)
    result = asyncio.create_task(other.run(steps, run.chain).result(timeout=LONG))
    await asyncio.sleep(0.5)
    async with script(sub, [steps]):
        assert await result == STEPS
    # One as it starts, one after the listing it takes its etag from, one at the end.
    assert len(client.got) - got <= 3
    await store.close()


@pytest.mark.parametrize("adapter", ["memory", "file"])
async def test_an_end_written_by_a_worker_of_the_handle_ends_the_wait_at_once(
    adapter: str, tmp_path: Path
) -> None:
    sub = await Substantial._create(fresh_store(adapter, tmp_path))
    run = await sub.start(steps, {"n": 1})
    failed = await sub.start(failing)
    results = [
        asyncio.create_task(run.result(timeout=LONG)),
        asyncio.create_task(failed.result(timeout=LONG)),
    ]
    # The polls are 5 s apart by then, the next one 5 s away.
    await asyncio.sleep(5.2)
    started = time.monotonic()
    async with script(sub, [steps, failing]):
        assert await results[0] == 1
        with pytest.raises(RunFailed, match="no"):
            await results[1]
        assert time.monotonic() - started < 2.5
    await sub.close()
    assert not sub._ends, "nothing waits any more"


async def test_a_wait_given_up_leaves_nothing_behind(tmp_path: Path) -> None:
    sub = await Substantial._create(fresh_store("memory", tmp_path))
    run = await sub.start(steps, {"n": 1})
    with pytest.raises(Exception, match="did not end"):
        await run.result(timeout=timedelta(milliseconds=50))
    assert not sub._ends
    await sub.close()


async def test_a_result_tells_of_a_blocked_run(store: Store) -> None:
    fixed = False

    @workflow
    async def buggy(c: Context) -> str:
        if not fixed:
            raise ZeroDivisionError("a bug")
        return "fixed"

    sub = await Substantial._create(store)
    run = await sub.start(buggy)
    with pytest.raises(WaitTimeout) as early:
        await run.result(timeout=timedelta(milliseconds=50))
    assert early.value.blocked is None and str(early.value).endswith("within 0:00:00.050000")
    # § hzew2nw4v.a@1zfd8
    waiting = asyncio.create_task(run.result(raise_on_block=True))
    async with script(sub, [buggy]):
        # Well under the 20 s a listing is held: the block itself wakes the wait.
        with pytest.raises(RunBlocked, match="ZeroDivisionError: a bug; tried again at") as told:
            await asyncio.wait_for(waiting, 10)
        assert (told.value.run, told.value.error.type) == (run.chain, "ZeroDivisionError")
        assert told.value.retry_at.tzinfo is not None
        await blocked_with(sub, run)
    # Blocked already, and no worker left.
    with pytest.raises(RunBlocked):
        await asyncio.wait_for(run.result(raise_on_block=True), 5)
    # § end hzew2nw4v.a
    # § hzew2nw4v.b@fc624
    # A wait shorter than its first read, on a store under load, tells nothing of the run.
    for timeout in (1, 10):
        with pytest.raises(WaitTimeout) as late:
            await run.result(timeout=timedelta(seconds=timeout))
        if late.value.blocked is not None:
            break
    assert "it is blocked, ZeroDivisionError: a bug" in str(late.value)
    assert late.value.blocked is not None and late.value.blocked.type == "ZeroDivisionError"
    # § end hzew2nw4v.b
    # Without the option the wait goes on through the block, to the end a fix brings.
    fixed = True
    async with script(sub, [buggy]):
        assert await run.result(timeout=LONG) == "fixed"
        again = await sub.start(buggy)
        assert await again.result(timeout=LONG, raise_on_block=True) == "fixed"
    with pytest.raises(InvalidArgument, match="raise_on_block"):
        await run.result(raise_on_block=1)  # type: ignore[arg-type]


async def test_a_test_environment_tells_of_a_blocked_run() -> None:
    @workflow
    async def buggy(c: Context) -> None:
        raise ZeroDivisionError("a bug")

    async with testing.Env.open(now=datetime(2030, 1, 7, tzinfo=UTC)) as env:
        run = await env.start(buggy)
        async with env.worker([buggy], preset="script"):
            with pytest.raises(RunBlocked, match="a bug"):
                await run.result(raise_on_block=True)
            with pytest.raises(WaitTimeout, match="it is blocked"):
                await run.result(timeout=timedelta(seconds=1))
