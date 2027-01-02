"""`c.poll`: a step tried again until it returns a value or its timeout passes, whose answer alone
is recorded. The TypeScript and Rust hosts port these tests under the same names."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime

import pytest

import substantial as s
from substantial.testing._world import head_of

T0 = datetime(2030, 1, 7, 9, 0, tzinfo=UTC)

pokes: list[datetime] = []


@pytest.fixture
async def env() -> AsyncIterator[s.testing.Env]:
    pokes.clear()
    async with s.testing.Env.open(now=T0) as env:
        yield env
        await env.check()


@s.workflow
async def poller(c: s.Context, n: int, every: int, timeout: int) -> str | None:
    def check() -> str | None:
        pokes.append(T0)
        return "ready" if len(pokes) >= n else None

    return await c.poll("check", check, every=s.minutes(every), timeout=s.minutes(timeout))


async def test_poll_returns_the_first_value_that_is_not_none(env: s.testing.Env) -> None:
    async with env.worker([poller], preset="service"):
        run = await env.start(poller, {"n": 3, "every": 1, "timeout": 10})
        await env.advance(s.minutes(2))
        assert await run.result() == "ready"
        assert len(pokes) == 3
        # § t8rxbacfw.b@a7esv
        events = [e for e in await run.history() if e.data.get("name") == "check"]
        assert [(e.kind, e.data["occurrence"]) for e in events] == [("poll", 0), ("step", 0)]
        assert events[1].data["value"] == "ready"


async def test_poll_returns_none_once_its_timeout_passed(env: s.testing.Env) -> None:
    async with env.worker([poller], preset="service"):
        run = await env.start(poller, {"n": 100, "every": 3, "timeout": 10})
        await env.advance(s.minutes(9))
        assert len(pokes) == 4
        await env.advance(s.minutes(1))
        assert await run.result() is None
        # At 0, 3, 6 and 9 minutes, and at 10, the sleep bounded by the time left.
        assert len(pokes) == 5


async def test_an_empty_try_leaves_no_trace_but_what_it_cost(env: s.testing.Env) -> None:
    async with env.worker([poller], preset="service"):
        run = await env.start(poller, {"n": 1000, "every": 1, "timeout": 10_000})
        await env.advance(s.minutes(1))
        before, seen = head_of(env._world, run.chain), await run.changes()
        await env.advance(s.minutes(500))
        # § t8rxbacfw.b@9amwt
        after = head_of(env._world, run.chain)
        assert len(pokes) == 502
        assert after.segments == before.segments
        assert after.ByteSize() <= before.ByteSize() + 16
        assert (await run.changes(seen.cursor)).items == []
        assert after.waiting.cost.store.requests.cas == 2 * 502


async def test_a_poll_ends_when_its_first_call_said_whatever_worker_goes_on(
    env: s.testing.Env,
) -> None:
    async with env.worker([poller], preset="service"):
        run = await env.start(poller, {"n": 100, "every": 3, "timeout": 10})
        await env.advance(s.minutes(4))
    async with env.worker([poller], preset="service"):
        await env.advance(s.minutes(5))
        assert await run.status() == "suspended"
        await env.advance(s.minutes(1))
        # § t8rxbacfw.a@6hfek
        assert await run.result() is None
        assert len(pokes) == 5


taken: list[int] = []


@s.workflow
async def actor(c: s.Context, state: list[int]) -> list[int]:
    """Goes on only for an answer or a message, as an actor that waits for its pipeline."""

    def check() -> str | None:
        pokes.append(T0)
        return "ready" if len(pokes) >= 30 else None

    answer = asyncio.ensure_future(c.poll("check", check, every=s.minutes(1), timeout=s.hours(2)))
    event = asyncio.ensure_future(c.receive("event"))
    await asyncio.wait([answer, event], return_when=asyncio.FIRST_COMPLETED)
    if not event.done():
        return state
    answer.cancel()
    n = event.result()
    await c.step("take", lambda: taken.append(n))
    await c.continue_as_new({"state": [*state, n]})
    raise AssertionError


async def test_a_message_between_two_tries_is_taken_once(env: s.testing.Env) -> None:
    taken.clear()
    async with env.worker([actor], preset="service"):
        run = await env.start(actor, {"state": []})
        for n in range(4):
            await env.advance(s.seconds(150))
            await run.send("event", n)
        await env.advance(s.hours(1))
        assert await run.result() == [0, 1, 2, 3]
        assert taken == [0, 1, 2, 3]


@s.workflow
async def loser(c: s.Context) -> int:
    def check() -> None:
        pokes.append(T0)

    answer = asyncio.ensure_future(c.poll("check", check, every=s.minutes(1), timeout=s.hours(9)))
    await c.sleep(s.seconds(150))
    answer.cancel()
    await c.sleep(s.hours(1))
    return len(pokes)


async def test_a_poll_given_up_tries_no_more(env: s.testing.Env) -> None:
    async with env.worker([loser], preset="service"):
        run = await env.start(loser)
        await env.advance(s.hours(2))
        # § t8rxbacfw.c@57r0w
        assert await run.result() == 3


async def test_a_cancel_ends_a_poll_between_two_tries(env: s.testing.Env) -> None:
    async with env.worker([poller], preset="service"):
        run = await env.start(poller, {"n": 100, "every": 1, "timeout": 60})
        await env.advance(s.seconds(150))
        await run.cancel("enough")
        with pytest.raises(s.RunFailed, match="enough"):
            await run.result()
        await env.advance(s.hours(2))
        assert len(pokes) == 3


@s.workflow(name="poller")
async def before(c: s.Context, n: int, every: int, timeout: int) -> str | None:
    """What a host made of `c.poll` when each try was recorded."""

    def check() -> str | None:
        pokes.append(T0)
        return "ready" if len(pokes) >= n else None

    deadline = await c.now() + s.minutes(timeout)
    while True:
        value = await c.step("check", check)
        left = deadline - await c.now()
        if value is not None or left <= s.seconds(0):
            return value
        await c.sleep(min(s.minutes(every), left))


async def test_a_poll_recorded_before_ends_as_it_began(env: s.testing.Env) -> None:
    async with env.worker([before], preset="service"):
        run = await env.start(before, {"n": 5, "every": 1, "timeout": 10})
        await env.advance(s.seconds(150))
    async with env.worker([poller], preset="service"):
        await env.advance(s.minutes(2))
        assert await run.result() == "ready"
        assert len(pokes) == 5
        # § t8rxbacfw.d@239vv
        events = [e for e in await run.history() if e.data.get("name") == "check"]
        assert [(e.kind, e.data["occurrence"]) for e in events] == [("step", i) for i in range(5)]


async def test_a_recorded_poke_never_runs_again(env: s.testing.Env) -> None:
    async with env.worker([poller], preset="service", continue_as_new_after=0):
        run = await env.start(poller, {"n": 2, "every": 1, "timeout": 10})
        await env.advance(s.minutes(1))
        assert await run.result() == "ready"
        assert len(pokes) == 2


@s.workflow
async def flaky(c: s.Context) -> int:
    def check() -> int | None:
        pokes.append(T0)
        if len(pokes) == 1:
            raise RuntimeError("provider down")
        return len(pokes)

    retry = s.Retry(max_attempts=2, initial=s.seconds(1), max=s.seconds(1), multiplier=1)
    return await c.poll("check", check, every=s.minutes(1), timeout=s.minutes(5), retry=retry)


async def test_each_poke_retries_as_its_step_says(env: s.testing.Env) -> None:
    async with env.worker([flaky], preset="service"):
        run = await env.start(flaky)
        await env.advance(s.seconds(1))
        assert await run.result() == 2
        # § t8rxbacfw.e@vqnmj
        events = [e.kind for e in await run.history() if e.data.get("name") == "check"]
        assert events == ["poll", "step_retry", "step"]


@pytest.mark.parametrize(
    ("every", "timeout", "message"),
    [(0, 10, "every is a positive timedelta"), (1, -1, "timeout is a timedelta")],
)
async def test_poll_checks_every_and_timeout(
    env: s.testing.Env, every: int, timeout: int, message: str
) -> None:
    async with env.worker([poller], preset="service"):
        run = await env.start(poller, {"n": 1, "every": every, "timeout": timeout})
        with pytest.raises(s.testing.Stuck, match=f"blocked by InvalidArgument: {message}"):
            await run.result()
        assert await run.status() == "blocked"
