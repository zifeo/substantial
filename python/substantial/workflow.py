"""Workflows (I-5), the retry policy and permanent errors of steps (I-6)."""

from __future__ import annotations

import inspect
import json
import math
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Concatenate, Protocol, TypedDict, Unpack, overload

from substantial._proto import checked, dumps, run
from substantial.cost import budget_proto
from substantial.durations import millis
from substantial.errors import (
    Blocking,
    ConfigError,
    Failure,
    InvalidArgument,
    ValueTooLarge,
)
from substantial.names import check_key
from substantial.settings import check_retention

if TYPE_CHECKING:
    from substantial.context import Context

_U32 = 1 << 32


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


@dataclass(frozen=True)
class Retry:
    """Exponential backoff for a step: every field is required but `deadline` (I-6)."""

    max_attempts: int
    initial: timedelta
    max: timedelta
    multiplier: float
    # The longest the step's attempts and backoffs may take in all, from its first attempt's
    # start; none unless given.
    deadline: timedelta | None = None

    def __post_init__(self) -> None:
        if not _is_int(self.max_attempts) or not 0 < self.max_attempts < _U32:
            raise InvalidArgument(f"max_attempts must be a positive int: {self.max_attempts!r}")
        if not isinstance(self.initial, timedelta) or not isinstance(self.max, timedelta):
            raise InvalidArgument("initial and max are timedeltas")
        if self.initial < timedelta(0) or self.max < self.initial:
            raise InvalidArgument(f"invalid backoff from {self.initial} to {self.max}")
        if isinstance(self.multiplier, bool) or not isinstance(self.multiplier, int | float):
            raise InvalidArgument(f"multiplier is a number, not {self.multiplier!r}")
        if not math.isfinite(self.multiplier) or self.multiplier < 1:
            raise InvalidArgument(f"multiplier must be at least 1: {self.multiplier!r}")
        # § s0a5x1qed.a@91e6p
        if self.deadline is not None and (
            not isinstance(self.deadline, timedelta) or self.deadline <= timedelta(0)
        ):
            raise InvalidArgument(f"deadline is a positive timedelta, not {self.deadline!r}")
        for d in (self.initial, self.max, self.deadline):
            if d is not None:
                millis(d)

    def policy(self) -> run.RetryPolicy:
        return run.RetryPolicy(
            max_attempts=self.max_attempts,
            initial_ms=millis(self.initial),
            max_ms=millis(self.max),
            multiplier=float(self.multiplier),
            deadline_ms=None if self.deadline is None else millis(self.deadline),
        )


class Permanent(Exception):
    """An error that fails a step at once, attempts left or not."""


class Workflow[**P, R]:
    """A workflow: a name, an optional version, and an async function of a context and the
    fields of a JSON object input."""

    def __init__(
        self,
        fn: Callable[Concatenate[Context, P], Awaitable[R]],
        *,
        name: str | None = None,
        version: int | None = None,
        step_timeout: timedelta | None = None,
        heartbeat_timeout: timedelta | None = None,
        retention: int | None = None,
        linger: timedelta | None = None,
        budget: Mapping[str, int] | None = None,
    ):
        if not inspect.iscoroutinefunction(fn):
            raise InvalidArgument(f"a workflow is an async function, not {fn!r}")
        if version is not None and (not _is_int(version) or not 0 <= version < _U32):
            raise InvalidArgument(f"a workflow version is an int in [0, 2**32), not {version!r}")
        if step_timeout is not None and millis(step_timeout) == 0:
            raise InvalidArgument(f"a workflow step_timeout is positive, not {step_timeout}")
        if heartbeat_timeout is not None and millis(heartbeat_timeout) == 0:
            raise InvalidArgument(
                f"a workflow heartbeat_timeout is positive, not {heartbeat_timeout}"
            )
        if retention is not None and not _is_int(retention):
            raise InvalidArgument(f"a workflow retention is whole days, an int, not {retention!r}")
        if linger is not None and not isinstance(linger, timedelta):
            raise InvalidArgument(f"a workflow linger is a timedelta, not {linger!r}")
        if budget is not None:
            budget_proto(budget)
        self.fn: Callable[..., Awaitable[R]] = fn
        self.name: str = check_key(
            "workflow name", getattr(fn, "__name__", None) if name is None else name
        )
        self.version = version
        # The timeout of its steps without their own, over the worker's `step_timeout`.
        self.step_timeout = step_timeout
        # The heartbeat timeout of its steps without their own; none unless set.
        self.heartbeat_timeout = heartbeat_timeout
        # How many whole days its runs are kept after they end, over the worker's `retention`.
        self.retention = retention
        # How long its runs linger after each suspension, over the worker's `linger`.
        self.linger = linger
        # The budget of its runs started without one of their own.
        self.budget = None if budget is None else dict(budget)
        self.__doc__ = fn.__doc__
        self.__wrapped__ = fn

    def __repr__(self) -> str:
        version = "" if self.version is None else f" version {self.version}"
        return f"<workflow {self.name}{version}>"

    async def run(self, c: Context, input_json: bytes) -> bytes:
        """Runs the code on a JSON object input, and encodes its value."""
        fields = json.loads(input_json)
        if not isinstance(fields, dict):
            raise InvalidArgument(f"an input is a JSON object, not {fields!r}")
        value = await self.fn(c, **fields)
        try:
            data = dumps(value)
        except (TypeError, ValueError) as e:
            # § esrj9sk56.a@c81zt
            raise Blocking(Failure("Json", f"the value of {self.name}: {e}")) from None
        # § h8wg39cct.e@9sn8v
        try:
            return checked(data)
        except ValueTooLarge as e:
            raise Blocking(Failure("ValueTooLarge", str(e))) from None
        # § end h8wg39cct.e


class _WorkflowDecorator(Protocol):
    def __call__[**P, R](
        self, fn: Callable[Concatenate[Context, P], Awaitable[R]], /
    ) -> Workflow[P, R]: ...


class _WorkflowOptions(TypedDict, total=False):
    name: str | None
    version: int | None
    step_timeout: timedelta | None
    heartbeat_timeout: timedelta | None
    retention: int | None
    linger: timedelta | None
    budget: Mapping[str, int] | None


@overload
def workflow[**P, R](
    fn: Callable[Concatenate[Context, P], Awaitable[R]], /, **options: Unpack[_WorkflowOptions]
) -> Workflow[P, R]: ...
@overload
def workflow(**options: Unpack[_WorkflowOptions]) -> _WorkflowDecorator: ...
def workflow(
    fn: Callable[..., Awaitable[Any]] | None = None,
    /,
    *,
    name: str | None = None,
    version: int | None = None,
    step_timeout: timedelta | None = None,
    heartbeat_timeout: timedelta | None = None,
    retention: int | None = None,
    linger: timedelta | None = None,
    budget: Mapping[str, int] | None = None,
) -> Workflow[..., Any] | _WorkflowDecorator:
    """`@workflow`, `@workflow(...)` or `workflow(fn, ...)`."""

    # § cdcy5jsgf@ybr6k
    def declare(f: Callable[..., Awaitable[Any]]) -> Workflow[..., Any]:
        return Workflow(
            f,
            name=name,
            version=version,
            step_timeout=step_timeout,
            heartbeat_timeout=heartbeat_timeout,
            retention=retention,
            linger=linger,
            budget=budget,
        )

    return declare if fn is None else declare(fn)


class Workflows:
    """The workflows a worker serves, by name and version."""

    def __init__(self, workflows: Iterable[Workflow[..., Any]]) -> None:
        self.by_key: dict[tuple[str, int | None], Workflow[..., Any]] = {}
        if isinstance(workflows, str | Workflow) or not isinstance(workflows, Iterable):
            raise ConfigError(f"a worker serves a list of workflows, not {workflows!r}")
        for w in workflows:
            if not isinstance(w, Workflow):
                raise ConfigError(f"a worker serves workflows, not {w!r}")
            check_key("workflow name", w.name)
            key = (w.name, w.version)
            if key in self.by_key:
                raise ConfigError(f"workflow {w.name!r} version {w.version!r} given twice")
            self.by_key[key] = w
        if not self.by_key:
            raise ConfigError("a worker needs at least one workflow")
        # The core keeps one retention per name.
        self.retentions: dict[str, int | None] = {}
        for (name, _), w in self.by_key.items():
            if w.retention is not None:
                check_retention(w.retention, f"the retention of workflow {name!r}")
            # § one pnctq6tx8.a@dekpz
            if self.retentions.setdefault(name, w.retention) != w.retention:
                raise ConfigError(f"the versions of workflow {name!r} give different retentions")
        # The core keeps one linger per name.
        self.lingers: dict[str, timedelta | None] = {}
        for (name, _), w in self.by_key.items():
            # § one q6qn4p3r6@yne9z
            if w.linger is not None and w.linger < timedelta(0):
                raise ConfigError(f"the linger of workflow {name!r} is negative: {w.linger!r}")
            # § one q6qn4p3r6.a@f7y06
            if self.lingers.setdefault(name, w.linger) != w.linger:
                raise ConfigError(f"the versions of workflow {name!r} give different lingers")

    # § one pjrbw31h4@zsvz4
    def get(self, name: str, version: int | None) -> Workflow[..., Any] | None:
        return self.by_key.get((name, version))

    def served(self) -> list[tuple[str, list[int], bool]]:
        """Each name served: its versions, and whether its runs without a version are."""
        names = sorted({name for name, _ in self.by_key})
        return [
            (
                name,
                sorted(v for n, v in self.by_key if n == name and v is not None),
                (name, None) in self.by_key,
            )
            for name in names
        ]
