"""Linger (I-18): a run that keeps its worker's lease and its paused code between wakeups, and a
head created with the lease of the worker that takes the run at once."""

from __future__ import annotations

import asyncio
from collections import Counter
from collections.abc import AsyncIterator
from datetime import timedelta
from pathlib import Path

import pytest
from conftest import LONG, eventually, fresh_store, script

from substantial import ConfigError, Context, RunStatus, Substantial, workflow
from substantial.stores import Store

STARTS: Counter[str] = Counter()


@workflow
async def kid(c: Context) -> int:
    return await c.step("k", lambda: 1)


@workflow(linger=timedelta(minutes=1))
async def pipeline(c: Context) -> int:
    STARTS["pipeline"] += 1
    await c.step("a", lambda: None)
    child = await c.start(kid, id="k1")
    return await child.result()


def waiter(linger: timedelta) -> object:
    @workflow(name="waiter", linger=linger)
    async def waits(c: Context) -> str:
        STARTS["waiter"] += 1
        return await c.receive("go")

    return waits


@pytest.fixture
async def memory(tmp_path: Path) -> AsyncIterator[Store]:
    s = fresh_store("memory", tmp_path)
    yield s
    await s.close()


@pytest.fixture(autouse=True)
def starts() -> None:
    STARTS.clear()


async def test_a_job_started_beside_its_worker_resumes_its_parent(memory: Store) -> None:
    sub = await Substantial._create(memory)
    async with script(sub, [pipeline, kid]):
        run = await sub.start(pipeline, id="p1")
        assert await run.result(timeout=LONG) == 1
    # § one nq3jsk76s@wcpf4
    assert STARTS["pipeline"] == 1, "the parent resumed on its child's end, its code started once"


async def test_a_lingering_run_names_its_holder_and_is_let_go_at_the_end_of_its_linger(
    memory: Store,
) -> None:
    sub = await Substantial._create(memory)
    waits = waiter(timedelta(seconds=2))
    async with script(sub, [waits]) as worker:
        run = await sub.start(waits)

        async def holds() -> bool:
            return await run.status() == RunStatus.SUSPENDED and await run.holder() is not None

        async def let_go() -> bool:
            return await run.holder() is None

        await eventually("the run lingers", holds)
        # § one e7ebw8rxp@5c23h
        assert await run.holder() == worker.id
        assert await run.status() == RunStatus.SUSPENDED
        await eventually("the linger ends", let_go)
        await run.send("go", "now")
        assert await run.result(timeout=LONG) == "now"
    assert STARTS["waiter"] == 2, "replayed once its linger ended"


async def test_a_wakeup_within_the_linger_resumes_the_code(memory: Store) -> None:
    sub = await Substantial._create(memory)
    waits = waiter(timedelta(minutes=1))
    async with script(sub, [waits]):
        run = await sub.start(waits)

        async def holds() -> bool:
            return await run.status() == RunStatus.SUSPENDED and await run.holder() is not None

        await eventually("the run lingers", holds)
        await run.send("go", "now")
        assert await run.result(timeout=LONG) == "now"
        assert STARTS["waiter"] == 1, "resumed, not replayed"
        assert await run.holder() is None, "an ended run holds no lease"


async def test_a_shutdown_lets_lingering_runs_go(memory: Store) -> None:
    sub = await Substantial._create(memory)
    waits = waiter(timedelta(minutes=1))
    async with script(sub, [waits]):
        run = await sub.start(waits)

        async def holds() -> bool:
            return await run.status() == RunStatus.SUSPENDED and await run.holder() is not None

        await eventually("the run lingers", holds)
    assert await run.holder() is None


async def test_a_drain_lets_lingering_runs_go(memory: Store) -> None:
    sub = await Substantial._create(memory)
    waits = waiter(timedelta(minutes=1))
    worker = script(sub, [waits])
    async with worker:
        run = await sub.start(waits)

        async def holds() -> bool:
            return await run.status() == RunStatus.SUSPENDED and await run.holder() is not None

        await eventually("the run lingers", holds)
        await asyncio.wait_for(worker.drain(within=timedelta(seconds=1)), 10)
        assert await run.holder() is None


async def test_linger_settings_are_checked(memory: Store) -> None:
    # § q6qn4p3r6@yrmtd
    sub = await Substantial._create(memory)
    lingers = waiter(timedelta(seconds=1))
    with pytest.raises(ConfigError):
        async with sub.worker([lingers], preset="script", lingering=0):
            pass
    with pytest.raises(ConfigError):
        async with sub.worker([kid], preset="script", linger=timedelta(seconds=1), lingering=0):
            pass
    with pytest.raises(ConfigError):
        sub.worker([kid], preset="script", linger=timedelta(seconds=-1))
    with pytest.raises(ConfigError):
        sub.worker([kid], preset="script", lingering=-1)

    @workflow(name="waiter", version=2, linger=timedelta(seconds=2))
    async def other(c: Context) -> str:
        return await c.receive("go")

    @workflow(name="waiter", version=1, linger=timedelta(seconds=1))
    async def first(c: Context) -> str:
        return await c.receive("go")

    with pytest.raises(ConfigError, match="different lingers"):
        sub.worker([first, other], preset="script")
    negative = waiter(timedelta(seconds=-1))
    with pytest.raises(ConfigError, match="negative"):
        sub.worker([negative], preset="script")
