"""A worker: the agent machine of I-23 driven against a store, and the replays it asks for."""

from __future__ import annotations

import asyncio
import logging
import math
import secrets
import signal
from collections.abc import Callable
from datetime import timedelta
from typing import Any

from substantial._proto import agent, boundary, layout, run
from substantial.clock import REAL, Clock, Inbox
from substantial.copies import Held, Settled
from substantial.core import Core
from substantial.cost import Prices
from substantial.durations import millis
from substantial.errors import ConfigError, CoreError, InvalidArgument, ProtocolError
from substantial.machines import AgentMachine
from substantial.observe import Metering, ObserverRaised, Scan, Skewed, rfc3339, time_of
from substantial.replay import Channel, Replay, dropped, replay
from substantial.settings import Settings
from substantial.stores import Store, perform
from substantial.stores.waiting import Waiters
from substantial.workflow import Workflows

log = logging.getLogger("substantial")

# The name of a replay's task, before its run.
REPLAY = "replay of "
# How many times the core reissues an operation that still failed after the adapter's own
# retries (I-26).
OP_RETRIES = 5


def retention(days: int) -> run.Retention:
    return run.Retention(days=days)


def agent_config(
    worker: str,
    workflows: Workflows,
    s: Settings,
    store_waits: bool,
    prices: Prices | None,
    seed: bytes | None = None,
) -> agent.AgentConfig:
    served = []
    for n, v, u in workflows.served():
        r, linger = workflows.retentions[n], workflows.lingers[n]
        # § one q6qn4p3r6.a@6sahm
        linger_ms = millis(s.linger if linger is None else linger)
        served.append(
            agent.Served(name=n, versions=v, unversioned=u, linger_ms=linger_ms)
            if r is None
            else agent.Served(
                name=n, versions=v, unversioned=u, retention=retention(r), linger_ms=linger_ms
            )
        )
    return agent.AgentConfig(
        prefix="",
        worker=worker,
        workflows=served,
        concurrency=s.concurrency,
        claim_ttl_ms=millis(s.claim_ttl),
        claim_skew_ms=millis(s.claim_skew),
        max_idle_ms=millis(s.max_idle),
        due_page=s.due_page,
        due_pages=s.due_pages,
        op_retries=OP_RETRIES,
        # § one gpzydmca3.c@vkc1t
        seed=secrets.token_bytes(32) if seed is None else seed,
        settings=run.RunSettings(
            commit_every_ms=millis(s.commit_every),
            continue_as_new_after_segments=s.continue_as_new_after.segments,
            continue_as_new_after_bytes=s.continue_as_new_after.bytes,
            dedup_window_ms=millis(s.dedup_window),
            retention=retention(s.retention),
            prices=None if prices is None else prices.proto(),
            max_history_bytes=s.max_history_bytes,
            max_history_events=s.max_history_events,
            max_replay_inbox=s.max_replay_inbox,
            max_seen=s.max_seen,
            history_warn_percent=s.history_warn_percent,
        ),
        store_waits=store_waits,
        wait_seconds=s.wait // timedelta(seconds=1),
        blocked_initial_ms=millis(s.blocked_initial),
        blocked_max_ms=millis(s.blocked_max),
        blocked_multiplier=float(s.blocked_multiplier),
        lingering=s.lingering,
    )


class _Replays:
    """The replays of a worker, each a task of its own talking to the agent loop."""

    def __init__(
        self,
        core: Core,
        store: Store,
        workflows: Workflows,
        clock: Clock,
        events: Inbox[tuple[Any, ...]],
        step_timeout: timedelta,
        metering: Metering,
    ):
        self.replay = Replay(core, store, clock, events.put_nowait, step_timeout, metering)
        self.workflows = workflows
        self.events = events
        # By chain, as the agent names a replay.
        self.running: dict[str, tuple[Channel, asyncio.Task]] = {}

    def spawn(self, chain: str, data: run.RunInput, due_at: layout.Time | None) -> None:
        """A replay of `chain`, whose current run is `data.run`, which logs and observers name."""
        start = data.start
        # § pjrbw31h4@6p7ba
        version = start.version if start.HasField("version") else None
        workflow = self.workflows.get(start.workflow, version)
        # § end pjrbw31h4
        if workflow is None:
            log.error(
                "replay of %s: this worker does not serve %s version %s",
                data.run,
                start.workflow,
                version,
            )
            self.events.put_nowait(("ended", chain, dropped(), False))
            return
        if chain in self.running:
            log.error("a second replay of %s, in replay", data.run)
        channel = Channel()
        task = self.replay.clock.spawn(
            replay(self.replay, chain, workflow, data, due_at, channel), f"{REPLAY}{data.run}"
        )
        self.running[chain] = (channel, task)

    def committed(self, c: agent.AgentCommand.Committed) -> None:
        if c.run not in self.running:
            log.warning("committed for chain %s, which has no replay", c.run)
            return
        self.running[c.run][0].committed.put_nowait(c)

    def arrived(self, a: agent.AgentCommand.Arrived) -> None:
        """Messages for a replay in progress; dropped once it is gone, as it may be already."""
        if a.run in self.running:
            self.running[a.run][0].arrived.put_nowait(a)

    def claimed(self, chain: str) -> None:
        if chain not in self.running:
            log.warning("claimed for chain %s, which has no replay", chain)
            return
        self.running[chain][0].claimed.put_nowait(chain)

    def stop(self, chain: str) -> None:
        if chain not in self.running:
            log.warning("stop for chain %s, which has no replay", chain)
            return
        self.running[chain][0].stop_replay()

    def resume(self, r: agent.AgentCommand.Resume) -> None:
        if r.run not in self.running:
            log.warning("resume of chain %s, which has no paused replay", r.run)
            return
        due_at = r.due_at if r.HasField("due_at") else None
        self.running[r.run][0].resumed.put_nowait((r.resume, due_at))

    def release(self, chain: str) -> None:
        """Lets a paused replay go: it ends with nothing to report."""
        if (running := self.running.pop(chain, None)) is not None:
            running[0].stop_replay()

    def stop_all(self) -> None:
        for channel, _ in self.running.values():
            channel.stop_replay()

    def cancel_all(self) -> None:
        for _, task in self.running.values():
            task.cancel()


class Worker:
    """Runs the workflows it is given: `async with` it, or `serve()` it."""

    def __init__(
        self,
        store: Store,
        workflows: Workflows,
        settings: Settings,
        died: Callable[[BaseException], None],
        metering: Metering,
        ends: Waiters,
        clock: Clock = REAL,
        id: str | None = None,
        seed: bytes | None = None,
    ):
        settings.validate()
        self._id = secrets.token_hex(8) if id is None else id
        # The core's seed, each replay's derived from it; a fresh one for each worker when `None`.
        self._seed = seed
        self._clock = clock
        self._died = died
        # The prices and observer of its `Substantial`, whose store is observed already.
        self._metering = metering
        # The `result` waits of its `Substantial`, woken as an end is written.
        self._ends = ends
        self._store = store
        self._workflows = workflows
        self._settings = settings
        self._events: Inbox[tuple[Any, ...]] = Inbox()
        self._task: asyncio.Task | None = None
        # The machine of the running loop.
        self._machine: AgentMachine | None = None
        self._wake_pending = False
        # Whether the running loop answered a scan or began a replay.
        self._served = False
        self._stopping = False
        self._drain_until: int | None = None
        # The runs due that a drain left to the workers that hold them, until it replays one.
        self._held: dict[str, Held] = {}
        # The inbox of the loop that reserved each run, which alone knows the reservation.
        self._reserved: dict[str, Inbox[tuple[Any, ...]]] = {}

    @property
    def id(self) -> str:
        """The id its loop writes in its leases, new at each restart, which `run.holder()` names."""
        # § one e7ebw8rxp@qgwe6
        return self._id

    @property
    def alive(self) -> bool:
        """Whether its loop runs: started, and neither stopped nor dead."""
        # § pgv9r1j12.a@jkybf
        return self._task is not None and not self._task.done()

    @property
    def error(self) -> BaseException | None:
        """The error that killed its loop, else `None`."""
        # § pgv9r1j12.a@95x90
        task = self._task
        if task is None or not task.done() or task.cancelled():
            return None
        return task.exception()

    async def __aenter__(self) -> Worker:
        self._start()
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.shutdown()

    def _start(self) -> asyncio.Task:
        if self._task is not None:
            raise RuntimeError(f"worker {self._id} was started already")
        # § q6qn4p3r6.b@f02wm
        for name, linger in self._workflows.lingers.items():
            lingers = (self._settings.linger if linger is None else linger) > timedelta(0)
            if lingers and self._settings.lingering == 0:
                raise ConfigError(f"workflow {name!r} lingers, and lingering is 0")
        # § end q6qn4p3r6.b
        core, machine = self._agent()
        self._task = self._clock.spawn(self._loop(core, machine), f"worker {self._id}")
        self._task.add_done_callback(self._stopped)
        return self._task

    def _agent(self) -> tuple[Core, AgentMachine]:
        core = Core.new()
        waits = self._store.capabilities.wait
        prices = self._metering.prices
        config = agent_config(self._id, self._workflows, self._settings, waits, prices, self._seed)
        try:
            return core, AgentMachine(core, config)
        except CoreError as e:
            # The config is the worker's: one the core refuses, such as prices in a currency
            # outside ISO 4217, is a ConfigError where the worker starts.
            if e.kind == "INVALID":
                raise ConfigError(e.message) from None
            raise

    # A worker of a testing environment stays dead, as in the other hosts' environments.
    _restarts = True

    def _restart_id(self) -> str:
        return secrets.token_hex(8)

    async def _loop(self, core: Core, machine: AgentMachine) -> None:
        first = True
        while True:
            self._served = False
            try:
                return await self._run(core, machine, first)
            except Exception as error:
                if not self._served or self._stopping or not self._restarts:
                    # § pgv9r1j12.d@h5jc6
                    raise
                # § pgv9r1j12.c@21bnt
                log.error("worker %s stopped: %s", self._id, error, exc_info=error)
                self._died(error)
                # A step of the dead loop may still run in its thread, under the dead loop's id.
                self._id = self._restart_id()
                self._events, self._wake_pending = Inbox(), False
                if self._drain_until is not None:
                    self._events.put_nowait(("drain", self._drain_until))
                core, machine = self._agent()
                first = False

    def _stopped(self, task: asyncio.Task) -> None:
        """Makes a worker that dies loud at once: its error is logged and fails the waits of
        its namespace, before `shutdown` raises it again."""
        # § pgv9r1j12@dt65w
        if task.cancelled() or (error := task.exception()) is None:
            return
        log.error("worker %s stopped: %s", self._id, error, exc_info=error)
        self._died(error)

    def _wake(self) -> None:
        """Wakes the agent at once for a full scan."""
        if not self._wake_pending:
            self._wake_pending = True
            self._events.put_nowait(("wake",))

    def _wake_workflow(self, workflow: str) -> None:
        """Wakes the agent at once on `workflow`, as after a start or a send from this
        process: it lists that workflow's due entries alone."""
        # § c46hgkfse@ntf8e
        self._events.put_nowait(("wake_workflow", workflow))

    def _reserve(self, run_id: str, workflow: str, version: int | None) -> layout.Lease | None:
        """The lease a start of this process creates the run's head with, none when the worker
        does not take the run at once or its loop does not run. It asks the loop's machine at
        once: in a `testing.Env`, the loop runs only while the environment settles."""
        if self._machine is None:
            return None
        lease = self._machine.reserve(run_id, workflow, version, self._clock.now())
        if lease is not None:
            self._reserved[run_id] = self._events
        return lease

    def _started(self, run_id: str, head: bytes, etag: str) -> None:
        """The head a reserved start created, and the etag its create answered."""
        self._reserved.pop(run_id).put_nowait(("started", run_id, head, etag))

    def _unreserve(self, run_id: str) -> None:
        """A reserved start that created no head."""
        self._reserved.pop(run_id).put_nowait(("unreserve", run_id))

    def _ask_shutdown(self) -> None:
        self._stopping = True
        self._events.put_nowait(("shutdown",))

    async def shutdown(self) -> None:
        """Starts no new replay and lets the steps in flight end within `shutdown_grace`."""
        if self._task is None:
            raise RuntimeError(f"worker {self._id} was never started")
        self._ask_shutdown()
        await self._task

    async def drain(self, *, within: timedelta) -> None:
        """Serves every run due now or within `within`, those its own work makes due, and those
        of a crashed worker whose claim expires by then, then stops as `shutdown` does once
        nothing is due by then and nothing is in flight; raises the worker's error if it died.
        Starts the worker if it was not."""
        # § cjtegwkna@teh5a
        if not isinstance(within, timedelta) or within < timedelta(0):
            raise InvalidArgument(f"within is a timedelta, not negative, not {within!r}")
        task = self._task if self._task is not None else self._start()
        self._drain_until = self._clock.now().ms + millis(within)
        self._events.put_nowait(("drain", self._drain_until))
        # § end cjtegwkna
        # § cjtegwkna.a@8swmq
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await self.shutdown()
            raise
        # § end cjtegwkna.a

    async def settle(self) -> Settled:
        """Drains what is due now, and says which of it another worker holds: once it returns,
        every other run it serves, those its own work started included, has ended, is blocked,
        or waits on a message or on a later time. The worker has stopped then, as after `drain`."""
        # § z9vdfgcg9@xn9td
        await self.drain(within=timedelta(0))
        return Settled(list(self._held.values()))

    async def serve(self) -> None:
        """Runs until a SIGTERM or a Ctrl-C (SIGINT), or until cancelled, then shuts down."""
        # § dh7y75pvn.a@ft2yk
        task = self._start()
        loop = asyncio.get_running_loop()
        # § one k6m3smdpk@gp4bt
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._ask_shutdown)
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await self.shutdown()
            raise
        finally:
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.remove_signal_handler(sig)

    def _skewed(self, skewed: agent.AgentCommand.Skewed) -> None:
        """The agent left a chain alone for a worker whose clock is right."""
        segment_at, now = time_of(skewed.segment_at), time_of(skewed.now)
        # § yp7fv5sa7.c@ne39f
        log.error(
            "run %s of chain %s left alone: this worker's clock, %s, is behind its last segment, "
            "%s, by more than claim_skew",
            skewed.current,
            skewed.run,
            rfc3339(now),
            rfc3339(segment_at),
        )
        self._metering.tell(
            Skewed(run=skewed.run, current=skewed.current, segment_at=segment_at, now=now)
        )
        # § end yp7fv5sa7.c

    async def _run(self, core: Core, machine: AgentMachine, first: bool) -> None:
        clock, events = self._clock, self._events
        replays = _Replays(
            core,
            self._store,
            self._workflows,
            clock,
            events,
            self._settings.step_timeout,
            self._metering,
        )
        ops: set[asyncio.Task] = set()
        grace = 0
        grace_ends: float | None = None

        async def store_op(op_id: int, op: boundary.StoreOp) -> None:
            try:
                answer = await perform(self._store, op)
                # Only an end's write carries an expiry; the wait reads the end from the store.
                if answer.HasField("written") and op.cas.HasField("expiry_days"):
                    self._ends.wake([op.cas.key])
                events.put_nowait(("feed", op_id, answer))
            except ObserverRaised as e:
                events.put_nowait(("died", e.error))

        try:
            # A start reserves only while the loop runs: in a `testing.Env`, while it settles.
            self._machine = machine
            if first:
                # § cfdckf61n.c@0cqp1
                retentions = [r for r in self._workflows.retentions.values() if r is not None]
                # Before it serves anything: a run written with a retention no rule expires
                # would never be removed. A `create` or `open` a crash stops halfway leaves its
                # probe keys, `probe/<id>/`, which only their expiry of 1 day removes.
                await self._store.check_expiry([*retentions, self._settings.retention, 1])
                # § end cfdckf61n.c
            while True:
                command = machine.next(clock.now())
                which = command.WhichOneof("command")
                if which == "store":
                    task = clock.spawn(store_op(command.store.id, command.store.op), "store op")
                    ops.add(task)
                    task.add_done_callback(ops.discard)
                elif which == "replay":
                    r = command.replay
                    self._held.pop(r.run, None)
                    replays.spawn(r.run, r.input, r.due_at if r.HasField("due_at") else None)
                    self._served = True
                elif which == "committed":
                    replays.committed(command.committed)
                elif which == "arrived":
                    replays.arrived(command.arrived)
                elif which == "resume":
                    replays.resume(command.resume)
                elif which == "release":
                    replays.release(command.release)
                elif which == "claimed":
                    replays.claimed(command.claimed)
                elif which == "held":
                    h = command.held
                    self._held[h.run] = Held(h.run, h.worker, time_of(h.until))
                elif which == "scanned":
                    scanned = command.scanned
                    self._metering.tell(Scan(workflow=scanned.workflow, due=scanned.due))
                    self._served = True
                elif which == "skewed":
                    self._skewed(command.skewed)
                elif which == "stop_replay":
                    replays.stop(command.stop_replay)
                elif which == "wait_until":
                    at = command.wait_until
                    past_grace = grace_ends is not None and bool(replays.running)
                    if past_grace:
                        left = math.ceil(max(0, grace_ends - clock.elapsed()))  # type: ignore[operator]
                        at = layout.Time(ms=min(at.ms, clock.now().ms + left))
                    if events.empty():
                        await clock.wait({events.signal()}, at)
                    if events.empty():
                        if past_grace and clock.elapsed() >= grace_ends:  # type: ignore[operator]
                            # § dh7y75pvn.b@xvyb5
                            replays.stop_all()
                            grace_ends = clock.elapsed() + grace
                        continue
                    event = events.get_nowait()
                    kind = event[0]
                    if kind == "feed":
                        machine.feed(event[1], event[2])
                    elif kind == "commit":
                        machine.commit(event[1], event[2])
                    elif kind == "claim":
                        machine.claim(event[1])
                    elif kind == "ended":
                        if not event[3]:
                            replays.running.pop(event[1], None)
                        machine.replay_ended(event[1], event[2])
                    elif kind == "started":
                        machine.started(event[1], event[2], event[3])
                    elif kind == "unreserve":
                        machine.unreserve(event[1])
                    elif kind == "wake":
                        self._wake_pending = False
                        machine.wake()
                    elif kind == "wake_workflow":
                        machine.wake_workflow(event[1])
                    elif kind == "died":
                        raise event[1]
                    elif kind == "drain":
                        machine.drain(layout.Time(ms=event[1]))
                    elif kind == "shutdown" and grace_ends is None:
                        # § dh7y75pvn@7z9at
                        grace = millis(self._settings.shutdown_grace)
                        grace_ends = clock.elapsed() + grace
                        machine.shutdown()
                elif which == "stop":
                    return
                else:
                    raise ProtocolError(f"empty agent command: {command}")
        finally:
            for task in ops:
                task.cancel()
            replays.cancel_all()
            # A crashed worker's next incarnation may hold its own machine already.
            if self._machine is machine:
                self._machine = None
            machine.close()
