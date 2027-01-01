"""`run.changes`, `run.snapshot`, `sub.import_` and `worker.settle`: a chain followed from outside,
copied to another namespace in the middle of its work, and advanced in one call. The TypeScript and
Rust hosts port these tests under the same names."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

import substantial as s

T0 = datetime(2030, 1, 7, 9, 0, tzinfo=UTC)


@s.workflow
async def scout(c: s.Context, ask: str) -> str:
    return await c.receive("answer")


@s.step
async def look(turn: int) -> str:
    return f"seen {turn}"


@s.workflow
async def search(c: s.Context, turns: int) -> list[str]:
    async for state in c.iterate({"turn": 0, "notes": []}):
        state["turn"] += 1
        turn = state["turn"]
        seen = await look(turn)
        child = await c.start(scout, {"ask": seen}, id=f"{c.chain}.{turn}")
        await c.sleep(s.minutes(5))
        state["notes"].append(f"{seen}, {await child.result()}, {await c.receive('word')}")
        c.publish("notes", state["notes"])
        if turn == turns:
            return state["notes"]
    raise AssertionError("the loop ended")


EXPECTED = ["seen 1, found 1, word 1", "seen 2, found 2, word 2"]


def serve(env: s.testing.Env) -> s.Worker:
    """Both workflows, the loop compressed at each of its turns."""
    return env.worker([search, scout], preset="script", continue_as_new_after=0)


async def turn(env: s.testing.Env, n: int) -> None:
    await env.run(scout, f"r.{n}").send("answer", f"found {n}")
    await env.run(search, "r").send("word", f"word {n}")
    await env.advance(s.minutes(5))


async def test_changes_follow_a_chain_through_its_compressions() -> None:
    async with s.testing.Env.open(now=T0) as env, serve(env):
        run = await env.start(search, {"turns": 2}, id="r")
        await env.settle()
        first = await run.changes()
        # § jgb487yzp@wej77
        assert first.gap is None
        kinds = [item.kind for item in first.items if isinstance(item, s.HistoryEvent)]
        assert kinds == ["step", "child", "timer"]
        assert (await run.changes(first.cursor)) == s.Changes([], first.cursor, None)
        await turn(env, 1)
        await turn(env, 2)
        assert await run.result() == EXPECTED
        rest = await run.changes(first.cursor)
        whole = await run.changes()
        assert first.items + rest.items == whole.items
        assert [e for e in whole.items if e.run != "r"] == await run.history()
        # § end jgb487yzp
        # A reset gives the history it replays in place of the run's before.
        await run.retry(keep=2)
        [rewound, *_] = (await run.changes(rest.cursor)).items
        # § jgb487yzp.b@4fvjf
        assert isinstance(rewound, s.Rewound)
        assert rewound.history == (await run.history())[:2]
        # § end jgb487yzp.b
        for cursor in ("other:1", "nothing"):
            # § one jgb487yzp.a@e3e2g
            with pytest.raises(s.InvalidArgument):
                await run.changes(cursor)
        with pytest.raises(s.RunNotFound):
            await env.run(search, "nobody").changes()


async def test_a_run_copied_in_the_middle_of_its_work_goes_on_in_another_namespace() -> None:
    async with s.testing.Env.open(now=T0) as there, serve(there):
        await there.start(search, {"turns": 2}, id="r")
        await there.settle()
        await turn(there, 1)
        await there.run(search, "r").send("word", "word 2")
        await there.settle()
        snapshot = await there.run(search, "r").snapshot()
        async with s.testing.Env.open(now=there.now) as here, serve(here):
            # § r65wf3qc1@nbqqz
            assert await here.import_(snapshot) == "created"
            await turn(here, 2)
            assert await here.run(search, "r").result() == EXPECTED
            # § end r65wf3qc1
            end = await here.run(search, "r").snapshot()
        # Where it came from has not gone on by itself: it takes the copy that has.
        assert await there.import_(end) == "continued"
        assert await there.import_(end) == "unchanged"
        assert await there.run(search, "r").result() == EXPECTED


async def test_a_snapshot_is_refused_where_another_history_is() -> None:
    async with s.testing.Env.open(now=T0) as there, serve(there):
        await there.start(search, {"turns": 1}, id="r")
        await there.settle()
        snapshot = await there.run(search, "r").snapshot()
        async with s.testing.Env.open(now=T0) as here, serve(here):
            await here.import_(snapshot)
            for env, answer in ((here, "here"), (there, "there")):
                await env.run(scout, "r.1").send("answer", answer)
                await env.settle()
            theirs = await there.run(search, "r").snapshot()
            # § j7fdqke17@eqagf
            with pytest.raises(s.ImportRefused) as refused:
                await here.import_(theirs)
            apart = refused.value.apart
            held = await here.run(search, "r").history()
            assert (apart.chain, apart.run) == ("r", "r")
            assert apart.event is not None and apart.held is not None and apart.given is not None
            event = held[apart.event]
            assert apart.held == s.ApartEvent(event.kind, event.data)
            assert apart.held.data["ended"]["value"] == "here"
            assert apart.given.data["ended"]["value"] == "there"
            assert "here" in str(refused.value) and "there" in str(refused.value)
            assert await here.run(search, "r").history() == held
            # § end j7fdqke17
            # § one j7fdqke17.a@7y9b7
            with pytest.raises(s.InvalidArgument, match="not as it was taken"):
                await here.import_(theirs.replace('"there"', '"where"'))
            await here.run(search, "r").cancel("done")
            await here.settle()
        await there.run(search, "r").cancel("done")
        await there.settle()


async def test_an_import_keeps_the_messages_the_copy_it_replaces_has_not_read() -> None:
    async with (
        s.testing.Env.open(now=T0) as there,
        serve(there),
        s.testing.Env.open(now=T0) as here,
    ):
        run = await there.start(search, {"turns": 1}, id="r")
        await there.settle()
        await here.import_(await run.snapshot())
        await here.run(search, "r").send("word", "word 1")
        await there.run(scout, "r.1").send("answer", "found 1")
        await there.settle()
        assert await here.import_(await run.snapshot()) == "continued"
        async with serve(here):
            # § j7fdqke17.b@vxyvh
            await here.advance(s.minutes(5))
            assert await here.run(search, "r").result() == EXPECTED[:1]
            # § end j7fdqke17.b
            # § one j7fdqke17.f@swwjk
            assert await here.run(scout, "r.1").status() == "cancelled"
        await run.cancel("done")
        await there.settle()


@s.workflow
async def counter(c: s.Context, left: int) -> None:
    await c.sleep(s.days(1))
    if left:
        await c.continue_as_new({"left": left - 1})


async def test_changes_say_which_runs_are_past_their_retention() -> None:
    async with (
        s.testing.Env.open(now=T0) as env,
        env.worker([counter], preset="script", retention=1),
    ):
        run = await env.start(counter, {"left": 6}, id="n")
        await env.settle()
        first = await run.changes()
        await env.advance(s.days(5))
        rest = await run.changes(first.cursor)
        # § jgb487yzp.c@x1v5d
        assert rest.gap is not None and rest.gap.after == "n"
        oldest = rest.items[0]
        assert isinstance(oldest, s.HistoryEvent)
        assert (oldest.run, oldest.kind) == (rest.gap.before, "timer")
        whole = await run.changes()
        assert whole.items == rest.items
        assert whole.gap is not None and whole.gap.after is None
        # § end jgb487yzp.c
        await run.cancel("done")
        await env.settle()


@s.workflow
async def tree(c: s.Context, depth: int) -> int:
    if depth == 0:
        return await c.receive("go")
    children = [await c.start(tree, {"depth": depth - 1}) for _ in range(2)]
    return sum([await child.result() for child in children])


async def test_a_worker_settles_every_run_its_work_starts() -> None:
    async with s.testing.Env.open(now=T0) as env:
        run = await env.start(tree, {"depth": 3})
        # One run at a time, so that each child is served after its parent let its place go.
        settled = await env.worker([tree], preset="script", concurrency=1).settle()
        # § m2284agp0.a@z9v9k
        assert settled == s.Settled([])
        waiting = [info async for info in env.runs(tree)]
        assert len(waiting) == 15
        assert {info.waiting_on for info in waiting} == {"message"}
        # § end m2284agp0.a
        await run.cancel("done")
        await env.worker([tree], preset="script").settle()


async def test_a_worker_that_settles_says_what_another_one_holds() -> None:
    async with s.testing.Env.open(now=T0) as env:
        held = env.hold("look")
        crashed = env.worker([search, scout], preset="script")
        await crashed.__aenter__()
        run = await env.start(search, {"turns": 1}, id="r")
        await env.settle()
        assert held.held == 1
        holder = await run.holder()
        crashed.crash()
        held.release()
        settled = await env.worker([search, scout], preset="script").settle()
        [left] = settled.held
        assert (left.chain, left.worker) == ("r", holder)
        # § r65wf3qc1.a@tsat9
        with pytest.raises(s.NotAtRest) as unrest:
            await run.snapshot()
        assert unrest.value.chain == "r"
        # § end r65wf3qc1.a
        await env.advance(left.until - env.now + timedelta(milliseconds=1))
        assert await env.worker([search, scout], preset="script").settle() == s.Settled([])
        assert await run.holder() is None
        await run.cancel("done")
        await env.worker([search, scout], preset="script").settle()


async def test_a_worker_that_settles_names_the_runs_held_now() -> None:
    async with s.testing.Env.open(now=T0) as env:
        held = env.hold("look")
        async with env.worker([search, scout], preset="script"):
            run = await env.start(search, {"turns": 1}, id="r")
            await env.settle()
            other = env.worker([search, scout], preset="script")
            async with other:
                await env.settle()
                # It saw the run held, and has let it go since.
                held.release()
                await env.settle()
                assert await other.settle() == s.Settled([])
            await run.cancel("done")
            await env.settle()


async def test_an_end_brought_back_is_told_where_it_is_imported() -> None:
    async with s.testing.Env.open(now=T0) as here, serve(here):
        run = await here.start(search, {"turns": 1}, id="r")
        await here.settle()
        lent = await here.run(scout, "r.1").snapshot()
        async with s.testing.Env.open(now=T0) as there, serve(there):
            assert await there.import_(lent) == "created"
            await there.run(scout, "r.1").send("answer", "found 1")
            await there.settle()
            back = await there.run(scout, "r.1").snapshot()
        assert await here.import_(back) == "continued"
        await run.send("word", "word 1")
        await here.advance(s.minutes(5))
        # § one j7fdqke17.e@p6mxt
        assert await run.result() == EXPECTED[:1]


async def test_a_copy_that_a_worker_holds_is_not_replaced() -> None:
    async with s.testing.Env.open(now=T0) as there, serve(there):
        run = await there.start(search, {"turns": 1}, id="r")
        await there.settle()
        text = await run.snapshot()
        await run.cancel("done")
        await there.settle()
    async with s.testing.Env.open(now=T0) as env:
        held = env.hold("look")
        async with serve(env):
            run = await env.start(search, {"turns": 1}, id="r")
            await env.settle()
            # § j7fdqke17.d@zevdj
            with pytest.raises(s.NotAtRest) as unrest:
                await env.import_(text)
            assert unrest.value.chain == "r"
            # § end j7fdqke17.d
            held.release()
            await env.settle()
            await run.cancel("done")
            await env.settle()


async def test_lifetime_caps_a_durable_receive_at_its_absolute_deadline() -> None:
    with pytest.raises(s.InvalidArgument):
        s.Projection[int](".")
    stage = s.Projection[int]("stage")

    @s.workflow
    async def review(c: s.Context) -> str:
        stage.publish(c, 42)
        try:
            return await s.Lifetime.standard.receive(c, "answer", T0 + timedelta(minutes=1))
        except s.WaitTimeout:
            return "expired"

    async with s.testing.Env.open(now=T0) as env, env.worker([review], preset="script"):
        run = await env.start(review, {})
        await env.settle()
        first = await run.changes()
        await env.advance(s.minutes(1))
        assert await run.result() == "expired"
        assert await stage.read(run) == 42
        with pytest.raises(s.InvalidArgument):
            await anext(run.watch(interval=timedelta(microseconds=1)))
        stream = run.watch(first.cursor)
        assert await anext(stream) == await run.changes(first.cursor)
        await stream.aclose()
