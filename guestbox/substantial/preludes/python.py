"""Substantial's context for a script of Python, under the names of its Python host.

A duration is a `timedelta`, which `seconds`, `minutes`, `hours` and `days` give, or a number of seconds.
"""

import asyncio
import builtins
import contextvars
import functools
import logging
import uuid
from datetime import datetime, timedelta, timezone

from guestbox import Failure

# The saga of the code that runs, whose steps it undoes: a task takes along the one it is made in.
current_saga = contextvars.ContextVar("saga", default=None)


def length(duration):
    return duration.total_seconds() if isinstance(duration, timedelta) else duration


def instant(at, verb):
    if not isinstance(at, datetime) or at.tzinfo is None:
        raise TypeError(f"{verb} takes a datetime with a time zone, not {at!r}")
    return at.timestamp()


def moment(at):
    return datetime.fromtimestamp(at, timezone.utc)


class Child:
    __slots__ = ("chain", "_host")

    def __init__(self, host, chain):
        self._host, self.chain = host, chain

    def done(self):
        return self._host.done(self.chain)

    def result(self):
        return self._host.child_result(self.chain)

    def cancel(self, reason):
        return self._host.child_cancel(self.chain, reason)

    def send(self, name, value=None, *, id=None):
        return self._host.send(self.chain, name, value, id)


class Saga:
    """`async with c.saga():` undoes the steps called inside when it fails."""

    def __init__(self, c):
        self._c = c

    async def __aenter__(self):
        self._key = self._c._key()
        await self._c._host.saga_begin(self._key, current_saga.get())
        self._around = current_saga.set(self._key)

    async def __aexit__(self, kind, e, trace):
        current_saga.reset(self._around)
        if e is None:
            await self._c._host.saga_end(self._key, None)
            return
        # A group of failures, as a `TaskGroup` raises them, is a failure.
        first = e
        while isinstance(first, BaseExceptionGroup) and first.split(Failure)[1] is None:
            first = first.exceptions[0]
        failed = [
            first.kind if isinstance(first, Failure) else kind.__name__,
            str(first),
        ]
        try:
            # False for a bug of the script, which ends it here, whoever would catch it.
            if await self._c._host.saga_end(self._key, failed) is False:
                self._c._fail(e)
        except Failure as undone:
            if undone.kind == "UndoFailed":
                raise


class Log:
    def __init__(self, host):
        for level in ("trace", "debug", "info", "warn", "error"):
            setattr(self, level, lambda line, level=level: host.log(level, str(line)))


class Context:
    def __init__(self, host, tools):
        self._host, self._fail, self._keys = host, tools.fail, 0
        self._conditions, self._bindings, self._listens = {}, {}, None
        self.chain, self.log = host.chain(), Log(host)
        for name in vars(host):
            if name.startswith("step:"):
                setattr(
                    self, name[5:], functools.partial(self._step, getattr(host, name))
                )
        # Asked each time the script rests: only what it heard since could change a condition.
        tools.at_rest(self._ask_conditions)

    def _key(self):
        self._keys += 1
        return self._keys

    def _step(self, step, *args):
        return step(current_saga.get(), *args)

    def _ask_conditions(self):
        again = False
        for key, (holds, told) in list(self._conditions.items()):
            try:
                if not holds():
                    continue
                self._host.hold(key)
            except BaseException as e:
                if not told.done():
                    told.set_exception(e)
                again = True
            self._conditions.pop(key, None)
        return again

    async def _listen(self):
        # The end of a child comes with no call of the script's: this one asks its conditions again.
        while self._conditions:
            await self._host.heard()
        self._listens = None

    def _deliver(self, message):
        try:
            self._bindings[message["binding"]][message["name"]](message["value"])
        except BaseException as e:
            self._fail(e)

    async def _listen_for_messages(self):
        while True:
            self._deliver(await self._host.message())

    async def now(self):
        return moment(await self._host.now())

    def random(self):
        return self._host.random()

    async def uuid(self):
        return uuid.UUID(await self._host.uuid())

    def cost(self):
        return self._host.cost()

    def sleep(self, duration):
        return self._host.sleep(length(duration))

    def sleep_until(self, at):
        return self._host.sleep_until(instant(at, "sleep_until"))

    def receive(self, name, *, timeout=None):
        return self._host.receive(name, length(timeout))

    def send(self, run, name, value=None, *, id=None):
        return self._host.send(run, name, value, id)

    def publish(self, key, value):
        self._host.publish(key, value)

    def patched(self, id):
        return self._host.patched(id)

    def result(self, chain, *, timeout=None):
        return self._host.result(chain, length(timeout))

    async def child(self, chain):
        return Child(self._host, await self._host.child(chain))

    async def start(
        self, workflow, input=None, *, id=None, version=None, budget=None, abandon=False
    ):
        options = {"id": id, "version": version, "budget": budget, "abandon": abandon}
        return Child(self._host, await self._host.start(workflow, input or {}, options))

    async def cancel(self, reason):
        await self._host.cancel(reason)

    async def rollback(self, reason):
        await self._host.rollback(reason)

    async def continue_as_new(self, input=None, *, workflow=None, version=None):
        if workflow is None:
            await self._host.continue_as_new(input)
        await self._host.continue_as_new_to(workflow, input, version)

    async def wait_until(self, predicate, *, timeout=None):
        key, told = self._key(), asyncio.get_running_loop().create_future()
        self._conditions[key] = predicate, told
        if self._listens is None:
            self._listens = asyncio.create_task(self._listen())
        asked = self._host.wait_until(key, length(timeout))
        try:
            await asyncio.wait({asked, told}, return_when=asyncio.FIRST_COMPLETED)
            return told.result() if told.done() else asked.result()
        finally:
            self._conditions.pop(key, None)
            asked.cancel()
            told.cancel()

    def handle(self, handlers, fn=None):
        added = {handlers: fn} if isinstance(handlers, str) else dict(handlers)
        for name, handler in added.items():
            if not callable(handler):
                raise TypeError(
                    f"the handler of {name!r} is a function, not {handler!r}"
                )
        first = not self._bindings
        self._bindings[self._host.handle(*added)] = added
        # Those consumed so far, before the script goes on.
        for message in self._host.delivered():
            self._deliver(message)
        if first:
            self._messages = asyncio.create_task(self._listen_for_messages())

    async def iterate(self, init, *, upgrade=False):
        key = self._key()
        state = await self._host.iterate(key, init, upgrade)
        try:
            while True:
                yield state
                state = await self._host.boundary(key, state)
        finally:
            self._host.leave(key)

    async def schedule(self, *, upgrade=False):
        key = self._key()
        try:
            while True:
                yield moment(await self._host.fire(key, upgrade))
        finally:
            self._host.leave(key)

    def saga(self):
        return Saga(self)

    async def poll(self, fn, *, every, timeout):
        every, deadline = length(every), await self._host.now() + length(timeout)
        while True:
            value = await fn()
            if value is not None:
                return value
            rest = round(deadline - await self._host.now(), 3)
            if rest <= 0:
                return None
            await self._host.sleep(min(every, rest))


class Records(logging.Handler):
    """The records of `logging` go to the run's log, which tells a replay from the run."""

    def __init__(self, log):
        super().__init__()
        self._log = log

    def emit(self, record):
        level = {"warning": "warn", "critical": "error"}.get(
            record.levelname.lower(), record.levelname.lower()
        )
        getattr(self._log, level, self._log.info)(self.format(record))


def prelude(host, tools):
    class Fail(Failure):
        """Ends the run failed, where any other error of the script blocks it."""

        def __init__(self, kind, message):
            super().__init__(kind, message)
            host.failing(kind, message)

    given = {"Fail": Fail, "Failure": Failure}
    for unit in ("seconds", "minutes", "hours", "days"):
        given[unit] = lambda n, unit=unit: timedelta(**{unit: n})
    given |= {name[3:]: f for name, f in vars(host).items() if name.startswith("fn:")}
    for name, value in given.items():
        setattr(builtins, name, value)
    c = Context(host, tools)
    logging.basicConfig(
        level=logging.INFO, handlers=[Records(c.log)], format="%(message)s"
    )
    return c
