"""One replay: a run machine driven by the workflow's code (I-23, I-24)."""

from __future__ import annotations

import asyncio
import contextlib
import contextvars
import dataclasses
import json
import logging
from collections.abc import Callable
from datetime import timedelta
from typing import Any, NoReturn

from substantial import observe
from substantial._proto import agent, boundary, json_value, layout, run, unicode
from substantial.clock import Clock, Inbox
from substantial.context import Context
from substantial.core import Core
from substantial.durations import millis
from substantial.errors import (
    NEW_VERSION,
    BudgetExceeded,
    Cancelled,
    ContinuedAsNew,
    Fail,
    Failed,
    Failure,
    HistoryTooLarge,
    NonDeterminism,
    ProtocolError,
    RolledBack,
    RunEnded,
    RunFailed,
    RunNotFound,
    StepFailed,
    StoreError,
    UndoFailed,
    WaitTimeout,
    failure_of,
)
from substantial.executor import Executor
from substantial.machines import RunMachine
from substantial.observe import Metering, ObserverRaised
from substantial.scheduler import Shared
from substantial.step import CURRENT, attempt
from substantial.stores import Store, perform
from substantial.workflow import Workflow

log = logging.getLogger("substantial")

Emit = Callable[[tuple[Any, ...]], None]


def dropped() -> agent.ReplayEnd:
    return agent.ReplayEnd(dropped=boundary.Empty())


class Channel:
    """What the agent loop tells a replay: the answer to its commit or its claim, messages that
    arrived while it runs, or to stop."""

    def __init__(self) -> None:
        self.stop: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self.committed: Inbox[agent.AgentCommand.Committed] = Inbox()
        self.claimed: Inbox[str] = Inbox()
        self.arrived: Inbox[agent.AgentCommand.Arrived] = Inbox()
        # A paused run's wakeup, and the earliest due entry it serves.
        self.resumed: Inbox[tuple[run.RunResume, layout.Time | None]] = Inbox()

    def stop_replay(self) -> None:
        if not self.stop.done():
            self.stop.set_result(None)


class Replay:
    """What every replay of a worker shares: its core, store, clock, events, step timeout, and
    the prices and observer of its `Substantial`."""

    def __init__(
        self,
        core: Core,
        store: Store,
        clock: Clock,
        emit: Emit,
        step_timeout: timedelta,
        metering: Metering,
    ) -> None:
        self.core = core
        self.store = store
        self.clock = clock
        self.emit = emit
        self.step_timeout = step_timeout
        self.metering = metering

    def tell(self, event: observe.Observed) -> None:
        """Tells the observer; one that raises kills the worker's loop with its error."""
        # § yp7fv5sa7.d@q13kc
        try:
            self.metering.tell(event)
        except Exception as e:
            self.emit(("died", e))


class _Report:
    """What the agent and the observer are told of a replay's end, or of a resumed one's."""

    def __init__(self, r: Replay, chain: str, workflow: Workflow, due_at: layout.Time | None):
        self.r, self.chain, self.workflow = r, chain, workflow
        # The last commit of the replay that won: its kind, and whether the run lingers.
        self.lingers = False
        self.resumed(due_at)

    def resumed(self, due_at: layout.Time | None) -> None:
        """A resumed replay, timed and reported as a replay of its own."""
        self.started, self.now, self.due_at = self.r.clock.seconds(), self.r.clock.now(), due_at
        self.kind: int | None = None

    def ended(self, end: agent.ReplayEnd, paused: bool) -> None:
        """Reports `end`; `paused` when the code stays paused for a resume or a release."""
        if end.HasField("dropped"):
            ended = "dropped"
        elif end.HasField("blocked"):
            ended = "blocked"
        elif self.kind == run.COMMIT_KIND_SUSPEND:
            ended = "suspended"
        elif self.kind == run.COMMIT_KIND_END:
            ended = "ended"
        else:
            ended = "idle"
        delay = None if self.due_at is None else (self.now.ms - self.due_at.ms) / 1000
        seconds = self.r.clock.seconds() - self.started
        self.r.tell(
            observe.Replay(workflow=self.workflow.name, delay=delay, seconds=seconds, end=ended)
        )
        self.r.emit(("ended", self.chain, end, paused))


async def replay(
    r: Replay,
    chain: str,
    workflow: Workflow,
    data: run.RunInput,
    due_at: layout.Time | None,
    channel: Channel,
) -> None:
    """Runs one replay of `chain` to its end, which it always reports, dropped when it could not
    go on, but a paused one let go; `due_at` is the earliest due entry it serves. Its requests to
    the agent name the chain, its logs the run."""
    report = _Report(r, chain, workflow, due_at)
    try:
        end = await _drive(r, chain, workflow, data, channel, report)
    except Exception as e:
        log.error("replay of %s dropped: %s", data.run, e)
        end = dropped()
    if end is not None:
        report.ended(end, False)


def _input_bytes(start: layout.Start) -> bytes:
    which = start.input.WhichOneof("kind")
    if which is None:
        # § e1dc4dar4.a@bwwpn
        return b"{}"
    if which == "json":
        return start.input.json
    raise ProtocolError(f"input other than inline JSON is not supported yet: {start.input}")


async def _drive(
    r: Replay,
    chain: str,
    workflow: Workflow,
    data: run.RunInput,
    channel: Channel,
    report: _Report,
) -> agent.ReplayEnd | None:
    if not data.HasField("start"):
        raise ProtocolError(f"replay of {data.run} without start")
    clock = r.clock
    input_json = _input_bytes(data.start)
    machine = RunMachine(r.core, data)
    executor = Executor()
    # § aym52h8ch@6gzgm
    step_timeout = workflow.step_timeout if workflow.step_timeout is not None else r.step_timeout
    # § end aym52h8ch
    heartbeat = workflow.heartbeat_timeout
    shared = Shared(
        machine,
        clock,
        data,
        input_json,
        executor.loop,
        millis(step_timeout),
        None if heartbeat is None else millis(heartbeat),
    )
    # The attempts in flight, by call.
    attempts: dict[int, asyncio.Task] = {}
    try:
        c = Context(shared)
        context = contextvars.Context()
        context.run(CURRENT.set, c)
        # § g4kv2kj51@k44q8
        code: asyncio.Task | None = executor.spawn(workflow.run(c, input_json), context)
        # § end g4kv2kj51
        # An error of the code that is no end: the replay is blocked with it.
        blocked: Failure | None = None
        while True:
            # § k3zma9hjs@sjdr1
            blocked = _fail_code(shared, blocked)
            if code is not None and blocked is None:
                await executor.run()
                if code.done():
                    if (
                        shared.fatal is None
                        and shared.diverged is None
                        and not shared.ended_by_core
                        and shared.code_failure is None
                    ):
                        blocked = _end_run(shared, code)
                    code = None
                blocked = _fail_code(shared, blocked)
            # § esrj9sk56.f@macjx
            if blocked is not None and shared.diverged is None and not shared.ended_by_core:
                # What the steps did is recorded before the core blocks the run.
                for call in [k for k, task in attempts.items() if task.done()]:
                    shared.step_ended(*attempts.pop(call).result())
            if shared.diverged is not None or shared.ended_by_core or blocked is not None:
                # Blocked, or ended by the core: the code and its attempts stop where they are.
                if code is not None:
                    code.cancel()
                    code = None
                # § v4n6ja42e.a@0mmk2
                for task in attempts.values():
                    task.cancel()
                attempts.clear()
                # § end v4n6ja42e.a
            if shared.fatal is not None:
                raise ProtocolError(f"a call of the code failed: {shared.fatal}")
            if blocked is not None:
                if clock.checks_only:
                    await _checked(clock, data.run, str(blocked))
                if shared.diverged is None and not shared.ended_by_core:
                    shared.stop(blocked)
                blocked = None
            # § end esrj9sk56.f
            if channel.stop.done():
                return dropped()
            if not channel.committed.empty():
                raise ProtocolError("committed without a commit")
            # § k3zma9hjs.a@ebsrs
            shared.evaluate_waits()
            if shared.code_failure is not None:
                continue
            # § end k3zma9hjs.a
            for call in [k for k, task in attempts.items() if task.done()]:
                shared.step_ended(*attempts.pop(call).result())
            _hand_arrived(shared, channel)
            # § awhhtbr5n.b@kw57n
            try:
                nxt = shared.next()
            except NonDeterminism as e:
                if not clock.checks_only:
                    raise
                await _checked(clock, data.run, str(e))
            which = nxt.WhichOneof("next")
            if clock.checks_only:
                diverged = shared.diverged
                if diverged is None and which == "blocked":
                    diverged = nxt.blocked.message
                if diverged is not None or which not in ("resolve", "deliver", "child_ended"):
                    await _checked(clock, data.run, diverged)
            # § end awhhtbr5n.b
            if which == "resolve":
                shared.resolve(nxt.resolve)
                # § v4n6ja42e.d@c672n
                resolved = attempts.pop(nxt.resolve.call, None)
                if resolved is not None:
                    resolved.cancel()
            elif which == "deliver":
                shared.deliver(nxt.deliver)
            elif which == "child_ended":
                shared.ended.add(nxt.child_ended)
            elif which == "execute":
                attempts[nxt.execute.call] = _spawn_attempt(r, workflow, shared, nxt.execute)
            elif which == "commit":
                acked = await _commit(r, chain, workflow, shared, nxt.commit, channel)
                if acked is None:
                    return dropped()
                report.kind, report.lingers = nxt.commit.kind, acked.linger
            elif which == "blocked":
                return _block(r, workflow, shared, Failure.from_proto(nxt.blocked))
            elif which == "claim":
                r.emit(("claim", chain))
                if await _answer(shared, channel, channel.claimed) is None:
                    return dropped()
                machine.claimed()
            elif which == "wait_steps":
                if not attempts:
                    raise ProtocolError("wait_steps with no step in flight")
                timer = nxt.wait_steps.until if nxt.wait_steps.HasField("until") else None
                waits = {*attempts.values(), channel.stop, channel.arrived.signal()}
                await clock.wait(waits, timer)
            elif which == "store":
                read = clock.spawn(_read(r, nxt.store), f"read of {data.run}")
                await clock.wait({read, channel.stop}, None)
                if channel.stop.done():
                    read.cancel()
                    return dropped()
                result = read.result()
                if result is None:
                    return dropped()
                if result.HasField("failed"):
                    raise StoreError(result.failed.message)
                machine.stored(result)
            elif which == "idle" and not report.lingers:
                return agent.ReplayEnd(idle=nxt.idle)
            elif which == "idle":
                # § nq3jsk76s@2v06k
                report.ended(agent.ReplayEnd(idle=nxt.idle), True)
                await clock.wait({channel.resumed.signal(), channel.stop}, None)
                if channel.stop.done():
                    return None
                resume, due_at = channel.resumed.get_nowait()
                report.resumed(due_at)
                machine.resume(resume)
                report.lingers = False
                # § end nq3jsk76s
            else:
                raise ProtocolError(f"empty next: {nxt}")
    finally:
        # § one v4n6ja42e.a@vf19y
        for task in attempts.values():
            task.cancel()
        shared.closed = True
        # § qj5m7n52w.a@xahrf
        try:
            await executor.close()
        finally:
            machine.close()
        # § end qj5m7n52w.a


async def _checked(clock: Clock, run_id: str, diverged: str | None) -> NoReturn:
    """Tells the replay tester how the replay of `run_id` checked, then parks for good, so nothing
    past the history runs or is written: the tester crashes the worker once it read the
    outcome."""
    clock.checked(run_id, diverged)
    while True:
        await clock.wait(set(), None)


async def _read(r: Replay, op: boundary.StoreOp) -> boundary.OpResult | None:
    """An operation of a workflow's send or `c.result`; `None` when the observer raised, which
    stops the worker."""
    try:
        return await perform(r.store, op)
    except ObserverRaised as e:
        r.emit(("died", e.error))
        return None


def _fail_code(shared: Shared, blocked: Failure | None) -> Failure | None:
    """The failure the replay is blocked with: its own, else one the code could not see, a
    handler's or a predicate's."""
    f, shared.code_failure = shared.code_failure, None
    if blocked is not None or shared.fatal is not None or shared.diverged is not None:
        return blocked
    if shared.ended_by_core:
        return None
    return f


def _block(r: Replay, workflow: Workflow, shared: Shared, f: Failure) -> agent.ReplayEnd:
    """Reports the replay blocked with `f`, its code and attempts stopped: nothing more is
    recorded, and the run is tried again after a backoff."""
    # § esrj9sk56.e@n9dkw
    if f.type == "NonDeterminism" and not f.message.endswith(NEW_VERSION):
        f = dataclasses.replace(f, message=f"{f.message}; {NEW_VERSION}")
    # § yp7fv5sa7.c@914rk
    log.warning("run %s blocked: %s", shared.run, f)
    r.tell(observe.Blocked(workflow=workflow.name, run=shared.run, error=f))
    # § end yp7fv5sa7.c
    error = layout.Failure(type=f.type, message=unicode(f.message), retryable=False)
    return agent.ReplayEnd(blocked=error)


async def _commit(
    r: Replay, chain: str, workflow: Workflow, shared: Shared, commit: run.Commit, channel: Channel
) -> agent.AgentCommand.Committed | None:
    """Hands a commit to the agent; its answer when the replay goes on."""
    n = commit.segment.n if commit.HasField("segment") else None
    r.emit(("commit", chain, commit))
    acked = await _answer(shared, channel, channel.committed)
    if acked is None or not acked.won:
        return None
    if n is not None and n != acked.n:
        raise ProtocolError(f"commit of segment {n} acknowledged as {acked.n}")
    _log_end(shared.run, commit)
    for near in commit.near_limits:
        # § yp7fv5sa7.c@1fsn4
        log.warning(
            "run %s near its %s limit: %d of %d",
            shared.run,
            near.limit,
            near.used,
            near.max,
        )
        told = observe.NearLimit(workflow.name, shared.run, near.limit, near.used, near.max)
        r.tell(told)
        # § end yp7fv5sa7.c
    if acked.HasField("cost"):
        shared.arrived(acked.inbox, acked.cost)
    elif acked.inbox:
        raise ProtocolError("messages arrived without the chain's cost")
    return acked


async def _answer[T](shared: Shared, channel: Channel, answer: Inbox[T]) -> T | None:
    """The agent's answer to the replay, `None` once it stops; the messages that arrive meanwhile
    go to the run machine at once."""
    while True:
        await shared.clock.wait({answer.signal(), channel.arrived.signal(), channel.stop}, None)
        _hand_arrived(shared, channel)
        if channel.stop.done():
            return None
        if not answer.empty():
            return answer.get_nowait()


def _hand_arrived(shared: Shared, channel: Channel) -> None:
    """Hands the run machine the cancels that arrived while the replay runs."""
    while not channel.arrived.empty():
        shared.interrupted(channel.arrived.get_nowait().inbox)


def _log_end(run_id: str, commit: run.Commit) -> None:
    """One warning for a run that ended failed or cancelled, from the commit that recorded it."""
    for e in commit.segment.events:
        if e.HasField("failed"):
            error = e.failed.error
            log.warning("run %s failed: %s: %s", run_id, error.type, error.message)
        elif e.HasField("cancelled"):
            log.warning("run %s cancelled: %s", run_id, e.cancelled.reason)


def _attempt_outcome(outcome: run.Outcome, attempt: int, max_attempts: int) -> str:
    """How an attempt ended, as its observer is told."""
    if outcome.HasField("value"):
        return "ok"
    if outcome.error.type == "StepTimeout":
        return "timeout"
    if outcome.error.retryable and attempt < max_attempts:
        return "retry"
    return "failed"


def _spawn_attempt(
    r: Replay, workflow: Workflow, shared: Shared, e: run.Next.Execute
) -> asyncio.Task:
    step = shared.step_body(e.call)
    if step is None:
        raise ProtocolError(f"execute of call {e.call} without a step")
    timeout_ms = e.timeout_ms if e.HasField("timeout_ms") else None

    async def run_attempt() -> tuple[int, int, run.Outcome, list[layout.Amount]]:
        # § yp7fv5sa7.a@h4bh3
        started = shared.clock.seconds()
        # Unless it reaches its outcome: cancelled by a shutdown, a lost claim or a crash.
        ended = "abandoned"
        try:
            outcome, charges = await attempt(
                shared.clock, step.name, step.body, step.key, timeout_ms, step.heartbeat_ms
            )
            ended = _attempt_outcome(outcome, e.attempt, step.max_attempts)
            return e.call, e.attempt, outcome, charges
        finally:
            seconds = shared.clock.seconds() - started
            told = observe.Attempt(workflow.name, step.name, e.attempt, seconds, ended)
            r.tell(told)

    return shared.clock.spawn(run_attempt(), f"attempt of {step.key}")


# The errors that end a run failed when the code lets them out: the recorded outcomes of a verb,
# the same at every replay, and the failure the code raises on purpose.
_ENDS = (
    Fail,
    StepFailed,
    BudgetExceeded,
    RolledBack,
    UndoFailed,
    HistoryTooLarge,
    RunFailed,
    WaitTimeout,
    RunNotFound,
    RunEnded,
    Failed,
)


def _ends(e: BaseException) -> bool:
    """Whether an error the code lets out ends its run failed, rather than blocking it."""
    # § esrj9sk56.d@frx7d
    return isinstance(e, _ENDS)


def _end_run(shared: Shared, code: asyncio.Task) -> Failure | None:
    """Records the end of the code, its value, its failure, its cancellation or its
    continuation; or returns the failure that blocks the run."""
    # § esrj9sk56@m04x6
    if code.cancelled():
        # § esrj9sk56.b@21kjt
        return Failure("CancelledError", "")
        # § end esrj9sk56.b
    if (e := code.exception()) is None:
        end = run.End(completed=layout.Completed(value=json_value(code.result())))
    elif isinstance(e, Cancelled):
        end = run.End(cancelled=layout.Cancelled(reason=unicode(e.reason)))
    elif isinstance(e, ContinuedAsNew):
        continued = run.End.Continued(input=json_value(e.input))
        if e.workflow is not None:
            continued.workflow = e.workflow
            if e.version is not None:
                continued.version = e.version
        if e.state is not None:
            continued.state.CopyFrom(json_value(e.state))
        continued.highest = e.highest
        end = run.End(continued=continued)
    elif not _ends(e):
        return failure_of(e)
    else:
        f = failure_of(e)
        failure = layout.Failure(
            type=unicode(f.type), message=unicode(f.message), retryable=f.retryable
        )
        # § one r3sd261h4.b@azrxv
        if isinstance(e, StepFailed) and e._details is not None:
            failure.details.CopyFrom(e._details)
        elif isinstance(e, StepFailed):
            # A client's RunFailed reads the step's cause from it, as a StepFailed's from the core.
            cause = {
                "type": e.cause.type,
                "message": e.cause.message,
                "retryable": e.cause.retryable,
            }
            failure.details.CopyFrom(json_value(json.dumps({"error": cause}).encode()))
        end = run.End(failed=layout.Failed(error=failure))
    # An end the history does not hold: the core blocks the run, as `next` tells.
    with contextlib.suppress(NonDeterminism):
        shared.call(run.Call(end=end))
    return None
