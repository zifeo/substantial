"""Loops and compression (I-12): the state goes to the next run."""

from __future__ import annotations

import dataclasses
import types
import typing
from typing import Any

from substantial._proto import checked, dumps, json_value, run
from substantial.child import encode
from substantial.errors import ContinuedAsNew, InvalidArgument, NotCompressible, ProtocolError
from substantial.scheduler import Shared, decode_json


def should_continue_as_new(shared: Shared, upgrade: bool) -> bool:
    """Whether the run continues at this boundary: past the threshold, or, for a loop that
    upgrades, served in a higher version than its own."""
    asked = run.Call.ShouldContinue(highest=upgrade)
    value = decode_json(shared.expect(run.Call(should_continue_as_new=asked), "value"))
    if not isinstance(value, bool):
        raise shared.protocol(f"should_continue_as_new answered {value!r}")
    return value


def _fields(state: Any) -> Any:
    if dataclasses.is_dataclass(state) and not isinstance(state, type):
        return dataclasses.asdict(state)
    return state


def _encode(value: Any, what: str) -> bytes:
    # § hy3f1z5jj.c@f2c88
    try:
        data = dumps(value)
    except (TypeError, ValueError) as e:
        raise NotCompressible(f"{what} does not serialize to JSON: {e}") from None
    return checked(data)


def _decode(hint: Any, value: Any) -> Any:
    """`value` as JSON gave it, with every dataclass `hint` names rebuilt: the hint itself, an
    optional one, or the items of a `list[...]` or the values of a `dict[str, ...]`."""
    if isinstance(hint, type) and dataclasses.is_dataclass(hint):
        if not isinstance(value, dict):
            raise ProtocolError(f"iterate answered {value!r} for {hint.__name__}")
        try:
            hints = typing.get_type_hints(hint)
        except NameError as e:
            raise InvalidArgument(
                f"the state of iterate, a {hint.__name__}, names a type that does not resolve: {e}"
            ) from None
        fields = {f.name: f for f in dataclasses.fields(hint)}
        decoded = {k: _decode(hints.get(k), v) for k, v in value.items()}
        state = hint(**{k: v for k, v in decoded.items() if k not in fields or fields[k].init})
        for k, v in decoded.items():
            if k in fields and not fields[k].init:
                # The constructor takes no such field, and a frozen dataclass refuses setattr.
                object.__setattr__(state, k, v)
        return state
    origin, args = typing.get_origin(hint), typing.get_args(hint)
    if origin in (typing.Union, types.UnionType):
        present = [a for a in args if a is not types.NoneType]
        if value is not None and len(present) == 1:
            return _decode(present[0], value)
    elif origin is list and len(args) == 1 and isinstance(value, list):
        return [_decode(args[0], v) for v in value]
    elif origin is dict and len(args) == 2 and isinstance(value, dict):
        return {k: _decode(args[1], v) for k, v in value.items()}
    return value


class Iteration:
    """`async for s in c.iterate(State())`: the same state object at each iteration."""

    def __init__(self, shared: Shared, init: Any, upgrade: bool) -> None:
        self._shared = shared
        self._init = init
        self._upgrade = upgrade
        self._state: Any = None
        self._started = False

    def __aiter__(self) -> Iteration:
        return self

    async def __anext__(self) -> Any:
        shared = self._shared
        if not self._started:
            self._started = True
            initial = encode(_fields(self._init), "the state of iterate")
            value = shared.expect(run.Call(iterate=json_value(initial)), "value")
            # § hy3f1z5jj@6f700
            self._state = _decode(type(self._init), decode_json(value))
            return self._state
        if should_continue_as_new(shared, self._upgrade):
            # § hy3f1z5jj@djxwj
            state = _encode(_fields(self._state), "the state of iterate")
            # § one hy3f1z5jj.b@14tnh
            raise ContinuedAsNew(None, None, shared.input, state, self._upgrade)
        return self._state
