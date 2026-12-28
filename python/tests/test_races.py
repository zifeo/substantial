"""Branches that end, or go on, while others do: a `receive` given up, a saga beside a failure. And
what the core refuses of a run, which no try mends. The other hosts port what their code can do."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any

import pytest

import substantial as s

T0 = datetime(2030, 1, 7, 9, 0, tzinfo=UTC)


@pytest.fixture
async def env() -> AsyncIterator[s.testing.Env]:
    async with s.testing.Env.open(now=T0) as env:
        yield env
        # Every history replays alike.
        await env.check()


@pytest.mark.parametrize("timeout", [None, s.minutes(5)])
async def test_a_receive_given_up_takes_no_message(env: s.testing.Env, timeout: Any) -> None:
    @s.workflow
    async def ticking(c: s.Context, jobs: int) -> dict[str, Any]:
        """Takes jobs, and counts the seconds that pass without one."""
        taken, ticks = [], 0
        while len(taken) < jobs and ticks < 9:
            job = asyncio.ensure_future(c.receive("job", timeout=timeout))
            tick = asyncio.ensure_future(c.sleep(s.seconds(1)))
            await asyncio.wait({job, tick}, return_when=asyncio.FIRST_COMPLETED)
            if job.done():
                taken.append(job.result())
            else:
                ticks += 1
                job.cancel()
        return {"jobs": taken, "ticks": ticks}

    async with env.worker([ticking], preset="service"):
        run = await env.start(ticking, {"jobs": 3})
        await env.advance(s.seconds(2.5))
        await run.send("job", "first")
        await env.settle()
        await env.advance(s.seconds(1.5))
        await run.send("job", "second")
        await run.send("job", "third")
        await env.advance(s.seconds(9))
        # § one p6tzbmjaq.b@r2kgn
        assert (await run.result())["jobs"] == ["first", "second", "third"]


async def test_a_saga_goes_on_after_the_one_around_it_failed(env: s.testing.Env) -> None:
    ran: list[str] = []

    async def did(c: s.Context, name: str) -> None:
        def undo(_: object) -> None:
            ran.append(f"undo {name}")

        await c.step(name, lambda: ran.append(name), undo=undo)

    @s.workflow
    async def nested(c: s.Context) -> str:
        async def inner() -> None:
            async with c.saga():
                await did(c, "early")
                await c.sleep(s.minutes(1))
                await did(c, "late")

        async def fails() -> None:
            await c.sleep(s.seconds(1))
            raise s.Fail("Full", "no room")

        try:
            async with c.saga():
                await did(c, "outer")
                going = asyncio.ensure_future(inner())
                await asyncio.gather(going, fails())
        except s.Fail:
            pass
        # `gather` let it go on.
        await asyncio.wait({going})
        return "recovered"

    async with env.worker([nested], preset="service"):
        run = await env.start(nested)
        await env.advance(s.minutes(2))
        assert await run.result() == "recovered"
        # § one ctp0q370t.d@afb6c
        assert ran == ["outer", "early", "undo early", "undo outer", "late"]


async def test_a_time_before_1970_has_passed(env: s.testing.Env) -> None:
    @s.workflow
    async def early(c: s.Context) -> str:
        await c.sleep_until(datetime(1969, 7, 20, tzinfo=UTC))
        return "awake"

    async with env.worker([early], preset="script"):
        run = await env.start(early)
        await env.settle()
        assert await run.result() == "awake"


async def test_an_error_whose_text_is_not_unicode_is_recorded(env: s.testing.Env) -> None:
    tries: list[int] = []

    @s.workflow
    async def reading(c: s.Context, how: str) -> None:
        def read() -> None:
            tries.append(1)
            raise ValueError("cannot read caf\udce9")

        match how:
            case "step":
                await c.step("read", read)
            case "fail":
                raise s.Fail("Unreadable", "caf\udce9")
            case "cancel":
                await c.cancel("caf\udce9")
            case _:
                raise ValueError("caf\udce9")

    async with env.worker([reading], preset="script"):
        run = await env.start(reading, {"how": "step"})
        await env.settle()
        with pytest.raises(s.RunFailed) as failed:
            await run.result()
        assert failed.value.cause is not None
        assert failed.value.cause.message == "cannot read caf\\udce9"
        assert len(tries) == 1
        for how in ("fail", "cancel"):
            run = await env.start(reading, {"how": how})
            await env.settle()
            with pytest.raises(s.RunFailed) as failed:
                await run.result()
            assert failed.value.error.message == "caf\\udce9", how
        run = await env.start(reading, {"how": "bug"})
        await env.settle()
        assert await run.status() == "blocked"
        await run.cancel("enough")
        await env.advance(s.minutes(1))


async def test_a_run_failed_under_the_name_of_a_step_s_failure_is_read(
    env: s.testing.Env,
) -> None:
    @s.workflow
    async def failing(c: s.Context) -> None:
        raise s.Fail("StepFailed", "by hand")

    @s.workflow
    async def awaiting(c: s.Context) -> str:
        child = await c.start(failing)
        try:
            await child.result()
        except s.RunFailed as e:
            return f"{e.error.type}: {e.error.message}, {e.cause}"
        return "no failure"

    async with env.worker([failing, awaiting], preset="script"):
        parent = await env.start(awaiting)
        await env.settle()
        assert await parent.result() == "StepFailed: by hand, None"


async def test_a_run_fixed_after_a_bug_is_listed_while_it_waits(env: s.testing.Env) -> None:
    def code(fixed: bool) -> s.Workflow[..., Any]:
        @s.workflow(name="fixing")
        async def fixing(c: s.Context) -> Any:
            await c.step("before", lambda: 1)
            if not fixed:
                raise ValueError("a bug")
            return await c.receive("go")

        return fixing

    async with env.worker([code(False)], preset="script"):
        run = await env.start(code(False), id="f")
        await env.settle()
    async with env.worker([code(True)], preset="script"):
        await env.advance(s.minutes(1))
        [info] = [i async for i in env.runs(code(True))]
        assert (info.run, info.waiting_on, info.error) == ("f", "message", None)
        await run.send("go", 1)
        await env.settle()
        assert await run.result() == 1
