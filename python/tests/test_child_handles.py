"""`c.child`: a run gets the handle of a child that an earlier run of its chain started. The
TypeScript and Rust hosts port these tests under the same names."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import pytest

import substantial as s

T0 = datetime(2030, 1, 7, 9, 0, tzinfo=UTC)
# Every loop below is compressed at each of its turns.
EVERY_TURN = {"continue_as_new_after": 0}


@pytest.fixture
async def env() -> AsyncIterator[s.testing.Env]:
    async with s.testing.Env.open(now=T0) as env:
        yield env
        await env.check()


@s.workflow
async def waiter(c: s.Context) -> str:
    return await c.receive("go")


@s.workflow
async def awaits(c: s.Context) -> list[object]:
    async for state in c.iterate({"turn": 0, "child": ""}):
        state["turn"] += 1
        if state["turn"] == 1:
            state["child"] = (await c.start(waiter)).chain
        elif state["turn"] == 3:
            child = await c.child(state["child"])
            before = child.done
            await c.wait_until(lambda child=child: child.done)
            return [before, await child.result(), await child.result()]
    raise AssertionError("the loop ended")


async def test_a_later_run_awaits_a_child_of_an_earlier_one(env: s.testing.Env) -> None:
    async with env.worker([awaits, waiter], preset="script", **EVERY_TURN):
        run = await env.start(awaits, id="r")
        await env.settle()
        [child] = [info async for info in env.runs(waiter)]
        assert (await run.status()) == "suspended"
        await env.run(waiter, child.chain).send("go", "found")
        # § one zesc0qve3@xdqwh
        assert await run.result() == [False, "found", "found"]


@s.workflow
async def cancels(c: s.Context) -> list[str]:
    async for state in c.iterate({"turn": 0, "child": ""}):
        state["turn"] += 1
        if state["turn"] == 1:
            state["child"] = (await c.start(waiter)).chain
        else:
            child = await c.child(state["child"])
            await child.cancel("no longer needed")
            try:
                await child.result()
            except s.RunFailed as e:
                return [e.status, e.error.message]
    raise AssertionError("the child was not cancelled")


async def test_a_later_run_cancels_a_child_of_an_earlier_one(env: s.testing.Env) -> None:
    async with env.worker([cancels, waiter], preset="script", **EVERY_TURN):
        run = await env.start(cancels)
        # § one zesc0qve3@sm13z
        assert await run.result() == ["cancelled", "no longer needed"]


@s.workflow
async def quick(c: s.Context, n: int) -> int:
    if n < 0:
        raise s.Fail("Negative", f"{n} is negative")
    return n


@s.workflow
async def reads(c: s.Context) -> list[object]:
    async for state in c.iterate({"turn": 0, "children": []}):
        state["turn"] += 1
        if state["turn"] == 1:
            children = [await c.start(quick, {"n": n}) for n in (7, -7)]
            # Their ends are consumed here, by the run that started them.
            await c.wait_until(lambda all_of=children: all(child.done for child in all_of))
            state["children"] = [child.chain for child in children]
        elif state["turn"] == 3:
            ended, failed = [await c.child(chain) for chain in state["children"]]
            done = [ended.done, failed.done]
            await c.receive("go")
            try:
                await failed.result()
            except s.RunFailed as e:
                return [done, await ended.result(), e.error.type]
    raise AssertionError("the loop ended")


async def test_a_later_run_reads_the_end_that_an_earlier_one_consumed(env: s.testing.Env) -> None:
    async with env.worker([reads, quick], preset="script", **EVERY_TURN):
        run = await env.start(reads, id="r")
        await env.settle()
        kinds = [e.kind for e in await run.history()]
        # One read each, recorded, so that the replay after the message reads none.
        # § one zesc0qve3.b@s6692
        assert kinds == ["watched", "watched"]
        await run.send("go")
        assert await run.result() == [[True, True], 7, "Negative"]


@s.workflow
async def later(c: s.Context, turn: int) -> str:
    """Its first run ends with a message consumed that nothing read."""
    if turn == 0:
        await c.receive("go")
        await c.continue_as_new({"turn": 1})
    return await c.receive("word", timeout=s.minutes(1))


async def test_a_message_no_run_read_goes_to_the_next(env: s.testing.Env) -> None:
    run = await env.start(later, {"turn": 0})
    await run.send("word", "kept")
    await run.send("go", None)
    async with env.worker([later], preset="script"):
        await env.settle()
        # § one er426j04s.b@1kwaw
        assert await run.result() == "kept"


@s.workflow
async def asks(c: s.Context, chain: str) -> str:
    try:
        await c.child(chain)
    except s.RunNotFound as e:
        return str(e)
    raise AssertionError("a handle on no child of the run")


async def test_a_chain_that_is_no_child_has_no_handle(env: s.testing.Env) -> None:
    async with env.worker([asks, waiter], preset="script"):
        await env.start(waiter, id="stranger")
        await env.settle()
        for chain in ("stranger", "nobody"):
            run = await env.start(asks, {"chain": chain})
            # § one zesc0qve3.a@55pdt
            assert chain in await run.result()
        await env.run(waiter, "stranger").send("go", "on")
        await env.settle()


@s.workflow
async def twice(c: s.Context, turn: int, chain: str) -> list[object]:
    """Its last run asks twice at once for a child whose end the first consumed."""
    if turn == 0:
        child = await c.start(quick, {"n": 7})
        await child.result()
        await c.continue_as_new({"turn": 1, "chain": child.chain})
    lost: list[object] = []

    async def ask() -> None:
        try:
            await c.result("nobody")
        except s.RunNotFound:
            lost.append(None)

    one, two, *_ = await asyncio.gather(c.child(chain), c.child(chain), ask(), ask())
    go = await c.receive("go")
    return [await one.result(), await two.result(), len(lost), go]


async def test_two_calls_at_once_for_one_chain_are_replayed_alike(env: s.testing.Env) -> None:
    async with env.worker([twice, quick], preset="script"):
        run = await env.start(twice, {"turn": 0, "chain": ""})
        await env.settle()
        await run.send("go", "on")
        await env.settle()
        assert await run.result(raise_on_block=True) == [7, 7, 2, "on"]
