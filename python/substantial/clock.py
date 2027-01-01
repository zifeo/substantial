"""The host's clock: the time every machine is given, and every wait on it (step timeouts, timers,
backoffs). A worker and a client take one; `substantial.testing` gives them a virtual one."""

from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine, Iterable
from dataclasses import dataclass
from typing import Any, Literal

from substantial._proto import layout, run
from substantial.durations import now, until

# What an attempt runs: its body to its outcome, the body's errors included.
Attempt = Callable[[], Awaitable[run.Outcome]]
# Why an attempt ended before its body returned: past its timeout, or silent past its heartbeat
# timeout since its last heartbeat, or since it started.
Late = Literal["timeout", "silent"]


@dataclass
class Heartbeat:
    """An attempt's heartbeat timeout, `None` when unset, and the clock's `elapsed` at its last
    heartbeat, or at its start."""

    timeout_ms: int | None
    beat: float

    def silent_at(self) -> float | None:
        """When the attempt is silent for too long, unless it beats again before."""
        return None if self.timeout_ms is None else self.beat + self.timeout_ms

    def late(self, now: float, deadline: float | None) -> Late | None:
        """Whether an attempt of `deadline` is late at `now`, its timeout first."""
        # § one aym52h8ch@1cfjx
        if deadline is not None and now >= deadline:
            return "timeout"
        # § vvp37rp40@zf011
        silent = self.silent_at()
        return "silent" if silent is not None and now >= silent else None


class Clock:
    """The real clock."""

    def now(self) -> layout.Time:
        return now()

    def elapsed(self) -> float:
        """Monotonic milliseconds, for durations a step of the wall clock must not change."""
        # Rounding the two instants separately could expire a 1 ms timeout almost at once.
        return time.monotonic_ns() / 1_000_000

    def seconds(self) -> float:
        """Monotonic seconds, for the durations an observer is told."""
        return time.monotonic()

    async def wait(self, futures: Iterable[asyncio.Future[Any]], at: layout.Time | None) -> None:
        """Returns once one of `futures` is done, or once `at` has come."""
        pending = set(futures)
        timeout = None if at is None else until(at, self.now())
        if not pending:
            await asyncio.sleep(0 if timeout is None else timeout)
            return
        await asyncio.wait(pending, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)

    def spawn[T](self, coro: Coroutine[Any, Any, T], name: str) -> asyncio.Task[T]:
        return asyncio.create_task(coro, name=name)

    @property
    def checks_only(self) -> bool:
        """Whether a replay stops at the end of its history, as the replay tester's do."""
        return False

    def checked(self, run: str, diverged: str | None) -> None:
        """The replay of `run` reached the end of its history, or diverged before it."""

    async def attempt(
        self, name: str, key: str, body: Attempt, timeout_ms: int | None, heartbeat: Heartbeat
    ) -> run.Outcome | Late:
        """Runs one attempt of the step `name`; `Late` when its timeout or its heartbeat timeout
        passed first."""
        # § aym52h8ch@dwqwn
        if timeout_ms is None and heartbeat.timeout_ms is None:
            return await body()
        # A body may catch cancellation. Decide the outcome before interrupting it.
        deadline = None if timeout_ms is None else self.elapsed() + timeout_ms

        # § one vvp37rp40@45sqv
        async def timed() -> run.Outcome | Late:
            # Record when the body finishes, even if the loop cannot run its timer on time.
            outcome = await body()
            return heartbeat.late(self.elapsed(), deadline) or outcome

        task = asyncio.create_task(timed())
        try:
            # § vvp37rp40@c3vhg
            while True:
                at = min(t for t in (deadline, heartbeat.silent_at()) if t is not None)
                left = max(at - self.elapsed(), 0) / 1000
                done, _ = await asyncio.wait({task}, timeout=left)
                if done:
                    return task.result()
                late = heartbeat.late(self.elapsed(), deadline)
                if late is not None:
                    return late
        finally:
            # Abandoned, late or cancelled: interrupted at its `await`, as past a timeout.
            # § one v4n6ja42e.a@1erhf
            if not task.done():
                task.cancel()

    def failure_read(self, chain: str) -> None:
        """The code was given the failure of `chain`, a child it started; the testing
        environment counts it read."""


REAL = Clock()


class Inbox[T]:
    """A queue whose arrivals a clock can wait on: `signal()` is done once it holds an item."""

    def __init__(self) -> None:
        self._items: deque[T] = deque()
        self._signal: asyncio.Future[None] | None = None

    def put_nowait(self, item: T) -> None:
        self._items.append(item)
        if self._signal is not None and not self._signal.done():
            self._signal.set_result(None)

    def empty(self) -> bool:
        return not self._items

    def get_nowait(self) -> T:
        return self._items.popleft()

    def signal(self) -> asyncio.Future[None]:
        fut = asyncio.get_running_loop().create_future()
        if self._items:
            fut.set_result(None)
        else:
            self._signal = fut
        return fut
