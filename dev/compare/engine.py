"""One engine in a process of its own, for run.py: the same workflow on Substantial and on DBOS.

    engine.py speed <engine> <url> <steps> <bytes> <serial> <many>
    engine.py serve <engine> <url> <name> <journal> <steps> <runs>

`speed` runs the workflow `serial` times one after the other, then `many` at once, and prints what
it measured as one line of JSON. `serve` starts `runs` runs and serves them until it is killed, each
step taking 100 ms: a step writes the run it is of and its number to the journal once done, and a
run writes `end`.
"""

import asyncio
import json
import os
import resource
import secrets
import statistics
import sys
import time
from collections.abc import Awaitable, Callable, Sequence
from pathlib import Path

CONNECTIONS = 20
CONCURRENCY = 100
STEP_S = 0.1

One = Callable[[], Awaitable[object]]


def cpu() -> float:
    used = resource.getrusage(resource.RUSAGE_SELF)
    return used.ru_utime + used.ru_stime


async def speed(one: One, before: One, after: One, serial: int, many: int) -> None:
    await one()
    await before()
    times, spent = [], cpu()
    for _ in range(serial):
        started = time.perf_counter()
        await one()
        times.append(time.perf_counter() - started)
    spent = (cpu() - spent) / serial
    log = await after()
    started = time.perf_counter()
    await asyncio.gather(*(one() for _ in range(many)))
    rate = many / (time.perf_counter() - started)
    measured = {
        "run_ms": statistics.median(times) * 1e3,
        "cpu_ms": spent * 1e3,
        "runs_per_s": rate,
        "log_kib": None if log is None else log / serial / 1024,
    }
    print(json.dumps(measured), flush=True)


class Log:
    """The bytes Postgres wrote to its log, `None` on SQLite."""

    def __init__(self, url: str) -> None:
        self.dsn = url if url.startswith("postgresql:") else None

    async def _at(self) -> int:
        import asyncpg

        conn = await asyncpg.connect(self.dsn)
        try:
            return int(await conn.fetchval("SELECT pg_current_wal_lsn() - '0/0'::pg_lsn"))
        finally:
            await conn.close()

    async def before(self) -> None:
        if self.dsn is not None:
            self.start = await self._at()

    async def after(self) -> int | None:
        return None if self.dsn is None else await self._at() - self.start


def note(journal: Path, line: str) -> None:
    with journal.open("a") as f:
        f.write(line + "\n")


async def substantial(url: str, act: Sequence[str], log: Log) -> None:
    import substantial as s

    if url.startswith("postgresql:"):
        user, _, at = url.removeprefix("postgresql://").partition("@")
        name, _, password = user.partition(":")
        url = f"postgres://{at}/compare?tls=off&standby=none&connections={CONNECTIONS}"
        credentials = s.Password(password, name)
    else:
        credentials = None

    async def value(size: int) -> str:
        return "x" * size

    @s.workflow
    async def flow(c: s.Context, size: int, steps: int) -> int:
        return sum([len(await c.step(f"s{i}", value, size)) for i in range(steps)])

    @s.workflow
    async def noted(c: s.Context, run: str, steps: int, journal: str) -> None:
        async def step(i: int) -> None:
            await asyncio.sleep(STEP_S)
            note(Path(journal), f"{run} {i}")

        for i in range(steps):
            await c.step(f"s{i}", lambda i=i: step(i))
        await c.step("end", lambda: note(Path(journal), f"{run} end"))

    async with (
        s.Substantial.create(url, credentials=credentials) as sub,
        sub.worker([flow, noted], preset="service", concurrency=CONCURRENCY),
    ):
        if act[0] == "speed":
            steps, size, serial, many = map(int, act[1:])

            async def one() -> object:
                run = await sub.start(flow, {"size": size, "steps": steps}, id=secrets.token_hex(8))
                return await run.result(timeout=s.minutes(5))

            await speed(one, log.before, log.after, serial, many)
        else:
            _, _, journal, steps, runs = act
            for i in range(int(runs)):
                asked = {"run": f"r{i}", "steps": int(steps), "journal": journal}
                await sub.start(noted, asked, id=f"r{i}")
            print("serving", flush=True)
            await asyncio.Event().wait()


async def dbos(url: str, act: Sequence[str], log: Log) -> None:
    if act[0] == "serve":
        # Two processes alive need two ids, or the second takes over the runs of the first.
        os.environ["DBOS__VMID"] = act[1]
    from dbos import DBOS

    path = url.removeprefix("sqlite:")
    DBOS(
        config={
            "name": "compare",
            "system_database_url": url if path == url else f"sqlite:///{path}",
            "sys_db_pool_size": CONNECTIONS,
            "log_level": "ERROR",
        }
    )

    @DBOS.step()
    async def value(size: int) -> str:
        return "x" * size

    @DBOS.workflow()
    async def flow(size: int, steps: int) -> int:
        return sum([len(await value(size)) for _ in range(steps)])

    @DBOS.step()
    async def slow(run: str, i: int, journal: str) -> None:
        await asyncio.sleep(STEP_S)
        note(Path(journal), f"{run} {i}")

    @DBOS.step()
    async def end(run: str, journal: str) -> None:
        note(Path(journal), f"{run} end")

    @DBOS.workflow()
    async def noted(run: str, steps: int, journal: str) -> None:
        for i in range(steps):
            await slow(run, i, journal)
        await end(run, journal)

    DBOS.launch()
    if act[0] == "speed":
        steps, size, serial, many = map(int, act[1:])

        async def one() -> object:
            return await (await DBOS.start_workflow_async(flow, size, steps)).get_result()

        await speed(one, log.before, log.after, serial, many)
        DBOS.destroy()
    else:
        _, _, journal, steps, runs = act
        for i in range(int(runs)):
            await DBOS.start_workflow_async(noted, f"r{i}", int(steps), journal)
        print("serving", flush=True)
        await asyncio.Event().wait()


if __name__ == "__main__":
    what, engine, url, *rest = sys.argv[1:]
    asyncio.run({"substantial": substantial, "dbos": dbos}[engine](url, [what, *rest], Log(url)))
