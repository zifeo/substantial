"""The Python scheduler of I-24: what the code and the replay driver share for one replay. The
code's calls go to the run machine in the order the code makes them; the driver runs the code to
quiescence on its own loop (`executor.py`) before it asks the run machine for `next`."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

from substantial._proto import layout, run, unicode
from substantial.clock import Clock
from substantial.errors import (
    REPLAY_HINT,
    Blocking,
    Cancelled,
    CoreError,
    Failure,
    HistoryTooLarge,
    InvalidArgument,
    NonDeterminism,
    ProtocolError,
    ValueTooLarge,
    error_from_failure,
)
from substantial.machines import RunMachine

log = logging.getLogger("substantial")

Decode = Callable[[layout.Value | None], Any]
StepBody = Callable[[], Awaitable[Any]]
# An undo, given the value of the step it undoes, as the body of its step.
UndoBody = Callable[[Any], StepBody]
# An undo, its step's options, and its step's heartbeat timeout.
Undo = tuple[UndoBody, run.StepOptions, int | None]
Handler = Callable[[run.Message], None]

# Calls carrying the code's own names or values: `INVALID` for them is the code's argument.
_NAMED = {
    "step",
    "receive",
    "bind",
    "start",
    "child",
    "child_result",
    "chain_result",
    "send",
    "cancel",
    "publish",
    "iterate",
    "patched",
}


def decode_json(value: layout.Value | None) -> Any:
    if value is None or value.WhichOneof("kind") is None:
        return None
    if value.WhichOneof("kind") != "json":
        raise ProtocolError(f"values other than inline JSON are not supported yet: {value}")
    return json.loads(value.json)


@dataclass(frozen=True)
class PendingStep:
    """A step call pending: what its attempts run, its name and step key, and its attempts in
    all."""

    body: StepBody
    name: str
    key: str
    max_attempts: int
    # Its heartbeat timeout, `None` when unset.
    heartbeat_ms: int | None = None


@dataclass(frozen=True)
class StepSpec:
    """What a step call runs: its attempts, their heartbeat timeout, and its undo with the step's
    options and heartbeat timeout."""

    body: StepBody
    undo: Undo | None = None
    heartbeat_ms: int | None = None


@dataclass
class Receives:
    """The messages of one name delivered so far and the receives of it made, for a `receive`
    with a timeout."""

    delivered: int = 0
    taken: int = 0
    bound: bool = False
    # Receives pending without and with a timeout: never both at once.
    plain: int = 0
    timed: int = 0


class Shared:
    """What the code and the replay driver share for one replay."""

    def __init__(
        self,
        machine: RunMachine,
        clock: Clock,
        data: run.RunInput,
        input_json: bytes,
        loop: asyncio.AbstractEventLoop,
        step_timeout_ms: int,
        heartbeat_timeout_ms: int | None,
    ):
        self.machine = machine
        # The timeout of a step without its own: its workflow's, else its worker's.
        self.step_timeout_ms = step_timeout_ms
        # The heartbeat timeout of a step without its own: its workflow's, else none.
        self.heartbeat_timeout_ms = heartbeat_timeout_ms
        self.clock = clock
        self.run = data.run
        self.start = data.start
        # A retry keeps the step keys of the first run of its line, so that a half-done effect
        # keeps its idempotency key.
        # § b1cj6wtk9.a@b00j8
        self.line = data.start.line if data.start.HasField("line") else data.run
        # § end b1cj6wtk9.a
        self.input = input_json
        self.loop = loop
        self.slots: dict[int, tuple[asyncio.Future, Decode]] = {}
        self.steps: dict[int, PendingStep] = {}
        # The undos of every step call of the replay, by call.
        self.undos: dict[int, Undo] = {}
        self.handlers: dict[str, list[Handler]] = {}
        self.receives: dict[str, Receives] = {}
        self.waits: list[tuple[int, Callable[[], object]]] = []
        # The children whose chain ended, for `Child.done`.
        self.ended: set[str] = set()
        # Whether the code went past the recorded history, so that its logs are written (I-14).
        self.live = len(data.history) == 0
        # A core error met by a call of the code: the replay cannot go on.
        self.fatal: str | None = None
        # A call the history does not answer: the run is blocked, so the code stops and every
        # later call fails the same way.
        self.diverged: str | None = None
        # The core ended the run past a limit of its history: the code stops, and the core's end
        # is the one committed.
        self.ended_by_core = False
        # A failure outside the code's reach, a handler's or a predicate's: the run is blocked
        # with it.
        self.code_failure: Failure | None = None
        self.closed = False

    def protocol(self, message: str) -> ProtocolError:
        self.fatal = self.fatal or message
        return ProtocolError(message)

    def call(self, call: run.Call) -> run.Called:
        """Makes a call of the code. `INVALID` for a call carrying the code's own names is the
        code's argument and goes back to it; one for any other call blocks the run with it, as
        trying again gives the same; any other core error is fatal to the replay."""
        if self.closed:
            raise ProtocolError("a call of the code after its replay ended")
        if self.diverged is not None:
            raise NonDeterminism(self.diverged)
        try:
            called = self.machine.call(call, self.clock.now())
        except NonDeterminism as e:
            self.diverged = f"{e}; {REPLAY_HINT}"
            self.waits = []
            raise NonDeterminism(self.diverged) from None
        except CoreError as e:
            if e.kind == "INVALID":
                if call.WhichOneof("call") not in _NAMED:
                    self.fail_code(Failure("InvalidArgument", e.message))
                raise InvalidArgument(e.message) from None
            # § vkpvtd54g.a@myy52
            if e.kind == "ENDED":
                self.ended_by_core = True
                self.waits = []
                raise HistoryTooLarge("the run passed a limit of its history") from None
            self.fatal = self.fatal or str(e)
            raise
        except ValueTooLarge:
            # The core refused the call and recorded nothing: the code may go on.
            raise
        except Exception as e:
            self.fatal = self.fatal or str(e)
            raise
        self.live = called.live
        if called.WhichOneof("called") == "failed":
            raise error_from_failure(called.failed)
        return called

    def expect(self, call: run.Call, expected: str) -> Any:
        """Makes a call answered at once with `expected`, and returns its answer."""
        called = self.call(call)
        which = called.WhichOneof("called")
        if which != expected:
            raise self.protocol(f"{call.WhichOneof('call')} answered {which}, not {expected}")
        return getattr(called, expected)

    def future(
        self,
        call: run.Call,
        decode: Decode,
        spec: StepSpec | None = None,
        predicate: Callable[[], object] | None = None,
    ) -> asyncio.Future:
        """Makes a call and returns the future of its value: at once, or by a later `resolve`.
        A pending wait is satisfied once `predicate` holds."""
        return self._answered(self.call(call), call, decode, spec, predicate)

    def poll(self, call: run.Call, decode: Decode, spec: StepSpec) -> asyncio.Future | None:
        """Calls a poll; `None` where the history was recorded before polls were. Cancelled, as the
        branch of a race that lost, it tries no more."""
        called = self.call(call)
        if called.WhichOneof("called") == "done":
            return None
        answer = self._answered(called, call, decode, spec)

        # § t8rxbacfw.c@t9nve
        def given_up(fut: asyncio.Future) -> None:
            if fut.cancelled() and not self.closed:
                with contextlib.suppress(CoreError, NonDeterminism):
                    self.machine.call(run.Call(forget=called.pending), self.clock.now())

        # § end t8rxbacfw.c
        answer.add_done_callback(given_up)
        return answer

    def _answered(
        self,
        called: run.Called,
        call: run.Call,
        decode: Decode,
        spec: StepSpec | None = None,
        predicate: Callable[[], object] | None = None,
    ) -> asyncio.Future:
        # § wv67rmrjm@wmyxy
        which = called.WhichOneof("called")
        if spec is not None:
            if not called.HasField("occurrence"):
                raise self.protocol(f"step call answered without its occurrence: {called}")
            if which == "pending":
                # § b1cj6wtk9@q5gjp
                key = f"{self.line}/{call.step.name}/{called.occurrence}"
                # § end b1cj6wtk9
                options = call.step.options
                # A step without a retry policy has one attempt (I-6).
                attempts = options.retry.max_attempts if options.HasField("retry") else 1
                pending = PendingStep(spec.body, call.step.name, key, attempts, spec.heartbeat_ms)
                self.steps[called.pending] = pending
                if spec.undo is not None:
                    self.undos[called.pending] = spec.undo
        # § end wv67rmrjm
        fut = self.loop.create_future()
        if which == "pending":
            self.slots[called.pending] = (fut, decode)
            if predicate is not None:
                self.waits.append((called.pending, predicate))
        elif which == "value":
            _settle(fut, decode, called.value)
        elif which == "done":
            fut.set_result(None)
        elif which == "run":
            # A child the core knows, whose handle `decode` makes of its chain alone.
            _settle(fut, decode, None)
        else:
            raise self.protocol(f"unexpected answer {which} to {call.WhichOneof('call')}")
        return fut

    def receive(self, name: str, decode: Decode) -> asyncio.Future:
        """The next message of `name`. Cancelled, as the branch of a race that lost, it takes none
        anymore, and one it was given goes to the next."""
        received = self.future(run.Call(receive=name), decode)
        call = next(reversed(self.slots))

        # § p6tzbmjaq.b@1t56g
        def given_up(fut: asyncio.Future) -> None:
            if fut.cancelled() and not self.closed:
                self.slots.pop(call, None)
                # Of a run that diverged or ended meanwhile, nothing is given anymore.
                with contextlib.suppress(CoreError, NonDeterminism):
                    self.machine.call(run.Call(forget=call), self.clock.now())

        # § end p6tzbmjaq.b
        received.add_done_callback(given_up)
        return received

    def step_body(self, call: int) -> PendingStep | None:
        return self.steps.get(call)

    def stop(self, failure: Failure) -> None:
        """Tells the core that the code stopped on a bug: nothing of it runs any more."""
        self.waits = []
        message = unicode(failure.message)
        error = layout.Failure(type=failure.type, message=message, retryable=False)
        self.call(run.Call(block=error))

    def fail_code(self, failure: Failure) -> None:
        self.code_failure = self.code_failure or failure

    def bind(self, names: list[str], handler: Handler, *, counts: bool = False) -> None:
        """Binds `handler` to `names`: the messages consumed so far first, then each new one. With
        `counts`, they stay unread: a compression carries those no `receive` took."""
        past = self.expect(run.Call(bind=run.Call.Bind(names=names, counts=counts)), "messages")
        # § aeby9bgqd@8h3t8
        try:
            for m in past.messages:
                handler(m)
        except Blocking as e:
            self.fail_code(e.failure)
            raise
        for name in names:
            self.handlers.setdefault(name, []).append(handler)

    def deliver(self, message: run.Message) -> None:
        """Hands a message to the handlers of its name, in the order they were bound."""
        for handler in list(self.handlers.get(message.name, [])):
            try:
                handler(message)
            except Blocking as e:
                self.fail_code(e.failure)
                return

    def evaluate_waits(self) -> None:
        """Tells the run machine of every wait whose predicate now holds."""
        pending = []
        for call, predicate in self.waits:
            try:
                held = bool(predicate())
            except Exception as e:
                self.fail_code(Failure(type(e).__name__, f"a wait_until predicate: {e}"))
                return
            if held:
                self.machine.satisfied(call)
            else:
                pending.append((call, predicate))
        self.waits = pending

    def resolve(self, r: run.Next.Resolve) -> None:
        slot = self.slots.pop(r.call, None)
        if slot is None:
            raise ProtocolError(f"resolve of unknown call {r.call}")
        self.steps.pop(r.call, None)
        self.waits = [(call, p) for call, p in self.waits if call != r.call]
        fut, decode = slot
        if fut.done():
            return
        which = r.resolution.WhichOneof("resolution")
        if which == "value":
            _settle(fut, decode, r.resolution.value)
        elif which == "error":
            fut.set_exception(error_from_failure(r.resolution.error))
        elif which == "cancelled":
            fut.set_exception(Cancelled(r.resolution.cancelled))
        else:
            raise ProtocolError(f"empty resolution of call {r.call}")

    def step_ended(
        self, call: int, attempt: int, outcome: run.Outcome, charges: Sequence[layout.Amount]
    ) -> None:
        self.machine.step_ended(call, attempt, outcome, charges, self.clock.now())

    def arrived(self, messages: Sequence[run.InboxMessage], cost: layout.Cost) -> None:
        self.machine.arrived(messages, cost)

    def interrupted(self, messages: Sequence[run.InboxMessage]) -> None:
        self.machine.interrupted(messages)

    def next(self) -> run.Next:
        nxt = self.machine.next(self.clock.now())
        self.live = nxt.live
        return nxt


def _settle(fut: asyncio.Future, decode: Decode, value: layout.Value) -> None:
    try:
        # § vjy5p3exq@h1pn6
        fut.set_result(decode(value))
    except Exception as e:
        fut.set_exception(e)
