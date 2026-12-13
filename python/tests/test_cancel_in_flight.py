"""A cancel interrupts the step attempt it finds running (I-13): the attempt is abandoned as one
past its timeout, its outcome never recorded, its call raising `Cancelled`; an undo in flight runs
to its end; and a step in a thread learns it at its next heartbeat, which raises `Abandoned`."""

from __future__ import annotations

import asyncio
import secrets
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import pytest
from conftest import LONG, eventually, script

import substantial as s
from substantial.stores.memory import MemoryStore

T0 = datetime(2030, 1, 7, 9, 0, tzinfo=UTC)
# The max_idle of the workers on the real clock, and the slack its checks allow past it.
IDLE = timedelta(seconds=1)
SLACK = 1.0
# What the steps and the code saw, by test.
seen: list[str] = []


@pytest.fixture(autouse=True)
def reset() -> None:
    seen.clear()


async def step_started() -> None:
    async def started() -> bool:
        return "started" in seen

    await eventually("the step started", started)


@pytest.fixture
async def env() -> AsyncIterator[s.testing.Env]:
    async with s.testing.Env.open(now=T0) as env:
        yield env
        await env.check()


async def transcribe() -> str:
    seen.append("started")
    try:
        await asyncio.sleep(30)
    except asyncio.CancelledError:
        seen.append(f"interrupted at {time.monotonic()}")
        raise
    return "text"


@s.workflow
async def transcription(c: s.Context) -> str:
    try:
        return await c.step("transcribe", transcribe)
    except s.Cancelled as e:
        seen.append(f"cancelled: {e.reason}")
        raise


def interrupted_at() -> float:
    [at] = [float(e.removeprefix("interrupted at ")) for e in seen if e.startswith("interrupted")]
    return at


async def test_a_cancel_abandons_a_held_attempt(env: s.testing.Env) -> None:
    async def short() -> str:
        return "text"

    @s.workflow
    async def held(c: s.Context) -> str:
        try:
            return await c.step("transcribe", short)
        except s.Cancelled as e:
            seen.append(f"cancelled: {e.reason}")
            raise

    async with env.worker([held], preset="service"):
        hold = env.hold("transcribe")
        run = await env.start(held)
        await env.settle()
        assert hold.held == 1
        await run.cancel("no longer needed")
        await env.settle()
        # § vmk2ydwta.f@t8as0
        assert hold.held == 0, "the attempt was abandoned"
        assert seen == ["cancelled: no longer needed"]
        with pytest.raises(s.RunFailed) as failed:
            await run.result()
        assert failed.value.status == s.RunStatus.CANCELLED
        assert "step" not in [e.kind for e in await run.history()], "no outcome recorded"
        # § end vmk2ydwta.f


async def test_an_undo_in_flight_runs_to_its_end_after_a_cancel(env: s.testing.Env) -> None:
    async def book() -> str:
        return "booking-1"

    async def release(booking: str) -> None:
        seen.append(f"released {booking}")

    @s.workflow
    async def trip(c: s.Context) -> None:
        await c.step("book", book, undo=release)
        await c.rollback("refused")

    async with env.worker([trip], preset="service"):
        undone = env.hold("book.undo")
        run = await env.start(trip)
        await env.settle()
        assert undone.held == 1
        await run.cancel("no longer needed")
        await env.settle()
        # § vmk2ydwta.f@mvpzq
        assert undone.held == 1, "the undo is not abandoned"
        undone.release()
        with pytest.raises(s.RunFailed) as failed:
            await run.result()
        assert seen == ["released booking-1"]
        assert failed.value.status == s.RunStatus.CANCELLED
        recorded = [e.data["name"] for e in await run.history() if e.kind == "step"]
        assert recorded == ["book", "book.undo"], "the undo's outcome is recorded"
        # § end vmk2ydwta.f


async def test_a_cancel_interrupts_an_async_step_within_max_idle() -> None:
    sub = await s.Substantial._create(MemoryStore(f"cancel-{secrets.token_hex(4)}"))
    async with script(sub, [transcription], max_idle=IDLE):
        run = await sub.start(transcription)
        await step_started()
        cancelled_at = time.monotonic()
        await run.cancel("no longer needed")
        with pytest.raises(s.RunFailed) as failed:
            await run.result(timeout=LONG)
        # § vmk2ydwta.f@befzr
        assert failed.value.status == s.RunStatus.CANCELLED
        assert "cancelled: no longer needed" in seen, "the step call raised Cancelled"
        assert "step" not in [e.kind for e in await run.history()], "no outcome recorded"
        # § end vmk2ydwta.f
        # § vmk2ydwta.e@d1z4z
        assert interrupted_at() - cancelled_at < IDLE.total_seconds() + SLACK


async def test_a_full_worker_sees_a_cancel_from_another_process_within_max_idle() -> None:
    name = f"cancel-{secrets.token_hex(4)}"
    sub = await s.Substantial._create(MemoryStore(name))
    other = await s.Substantial._create(MemoryStore(name))
    async with script(sub, [transcription], max_idle=IDLE, concurrency=1):
        run = await sub.start(transcription)
        await step_started()
        cancelled_at = time.monotonic()
        # No wake of the worker: it learns of the cancel from its own listings alone.
        await other.run(transcription, run.chain).cancel("no longer needed")
        with pytest.raises(s.RunFailed) as failed:
            await run.result(timeout=LONG)
        # § vmk2ydwta.e@qw4cc
        assert interrupted_at() - cancelled_at < IDLE.total_seconds() + SLACK
        assert failed.value.status == s.RunStatus.CANCELLED
        # § end vmk2ydwta.e


def beating(why: str) -> None:
    """A step in a thread that beats until it is abandoned."""
    seen.append("started")
    try:
        while True:
            time.sleep(0.01)
            s.heartbeat()
    except s.Abandoned as e:
        seen.append(f"{why}: {e}")
        raise


@s.workflow
async def beats(c: s.Context, why: str, timeout: float) -> str:
    try:
        await c.step("beating", beating, why, timeout=timedelta(seconds=timeout))
    except s.StepFailed as e:
        return e.cause.type
    return "ok"


@pytest.mark.parametrize("why", ["cancel", "timeout"])
async def test_a_heartbeat_in_an_abandoned_attempt_raises_abandoned(why: str) -> None:
    sub = await s.Substantial._create(MemoryStore(f"abandoned-{secrets.token_hex(4)}"))
    async with script(sub, [beats]):
        timeout = 60 if why == "cancel" else 0.2
        run = await sub.start(beats, {"why": why, "timeout": timeout})
        if why == "cancel":
            await step_started()
            await run.cancel("no longer needed")
            with pytest.raises(s.RunFailed) as failed:
                await run.result(timeout=LONG)
            assert failed.value.status == s.RunStatus.CANCELLED
        else:
            assert await run.result(timeout=LONG) == "StepTimeout"

        async def raised() -> bool:
            return len(seen) > 1

        await eventually("the heartbeat raising Abandoned", raised)
        # § vvp37rp40.c@rma71
        assert seen[1:] == [f"{why}: the step attempt was abandoned"]


async def test_a_cancel_comes_before_a_message_sent_before_it(env: s.testing.Env) -> None:
    async def short() -> str:
        return "text"

    @s.workflow
    async def listening(c: s.Context) -> str:
        try:
            return await c.step("transcribe", short)
        except s.Cancelled:
            seen.append(f"then {await c.receive('note')}")
            raise

    async with env.worker([listening], preset="service"):
        hold = env.hold("transcribe")
        run = await env.start(listening)
        await env.settle()
        assert hold.held == 1
        await run.send("note", "hello")
        await run.cancel("no longer needed")
        await env.settle()
        with pytest.raises(s.RunFailed) as failed:
            await run.result()
        assert failed.value.status == s.RunStatus.CANCELLED
        # § vmk2ydwta.g@nren2
        names = [e.data["name"] for e in await run.history() if e.kind == "message"]
        assert names == ["substantial.cancel", "note"], "the cancel is consumed first"
        assert seen == ["then hello"]
        # § end vmk2ydwta.g
