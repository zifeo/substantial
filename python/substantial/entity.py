"""Keyed, synchronous state transitions on the namespace store."""

from __future__ import annotations

import hashlib
import inspect
import json
from collections.abc import Callable, Mapping
from typing import Any, overload

import rfc8785

from substantial._proto import SAFE, check_json
from substantial.clock import REAL
from substantial.errors import InvalidArgument, LayoutError, StoreError
from substantial.names import check_key, check_name
from substantial.observe import ObserverRaised
from substantial.plan import ulid
from substantial.stores import Created, Store, StoreFailure, Written

_HOT = 32


def _encode(value: Any, limit: int = 1048576) -> bytes:
    if inspect.iscoroutine(value):
        value.close()
        raise InvalidArgument("entity methods must be synchronous")
    try:
        check_json(value, canonical=True)
        data = rfc8785.dumps(value)
    except (ValueError, TypeError, RecursionError, rfc8785.CanonicalizationError) as e:
        raise InvalidArgument("invalid entity value") from e
    if len(data) > limit:
        raise InvalidArgument(f"entity value exceeds {limit} bytes")
    return data


def _check_entity_depth(value: Any, left: int) -> None:
    """Reserve space for the head and receipt wrappers in the shared JSON depth limit."""
    if not isinstance(value, (dict, list, tuple)):
        return
    if not left:
        raise InvalidArgument("entity value nested too deeply")
    for child in value.values() if isinstance(value, dict) else value:
        _check_entity_depth(child, left - 1)


def _receipt(r: Any) -> bool:
    return (
        isinstance(r, dict)
        and isinstance(r.get("id"), str)
        and isinstance(r.get("command"), str)
        and "input" in r
        and "result" in r
    )


def _decode(data: bytes, archive_id: str | None = None) -> dict[str, Any]:
    try:
        obj = json.loads(data)
        if archive_id is not None:
            if _receipt(obj) and obj["id"] == archive_id:
                return obj
        else:
            rev, recent = obj["revision"], obj["recent"]
            if (
                type(rev) is int
                and 0 < rev <= SAFE
                and "state" in obj
                and isinstance(recent, list)
                and len(recent) == min(rev, _HOT)
                and all(_receipt(r) for r in recent)
                and len({r["id"] for r in recent}) == len(recent)
            ):
                return obj
    except (ValueError, KeyError, TypeError, RecursionError):
        pass
    raise LayoutError("invalid entity record")


class Entity[S]:
    """A definition shared by all keys. Handlers are synchronous and free of external effects."""

    def __init__(
        self,
        name: str,
        initial: Callable[[], S],
        *,
        commands: Mapping[str, Callable[..., Any]],
        queries: Mapping[str, Callable[..., Any]],
    ) -> None:
        self.name = check_key("entity name", name)
        self.initial = initial
        self._methods: dict[str, tuple[Callable[..., Any], bool]] = {}
        # § vdxb2d0qh@3081x
        for group, write in ((commands, True), (queries, False)):
            for method, fn in group.items():
                check_name("entity method", method)
                if (
                    method in self._methods
                    or method == "call"
                    or method.startswith("_")
                    or not callable(fn)
                    or inspect.iscoroutinefunction(fn)
                ):
                    raise InvalidArgument(f"duplicate, reserved or invalid entity method: {method}")
                self._methods[method] = (fn, write)


def entity[S](
    name: str,
    initial: Callable[[], S],
    *,
    commands: Mapping[str, Callable[..., Any]],
    queries: Mapping[str, Callable[..., Any]],
) -> Entity[S]:
    """Define a family of independently addressed entities."""
    return Entity(name, initial, commands=commands, queries=queries)


class EntityRef[S]:
    """A client bound to one business key. Supply a stable request_id for retries."""

    def __init__(self, store: Store, definition: Entity[S], key: str) -> None:
        # § wsaa51a3v@46g1e
        self._store = store
        self._definition = definition
        name = check_key("entity name", definition.name)
        self._prefix = f"entities/v1/n-{name}/k-{check_key('entity key', key)}"
        self._head = self._prefix + "/head"

    def __getattr__(self, method: str) -> Callable[..., Any]:
        if method not in self._definition._methods:
            raise AttributeError(method)
        return lambda *args, request_id=None: self._invoke(method, args, request_id)

    @overload
    async def call[R](self, fn: Callable[[S], R], /, *, request_id: str | None = None) -> R: ...

    @overload
    async def call[I, R](
        self, fn: Callable[[S, I], R], value: I, /, *, request_id: str | None = None
    ) -> R: ...

    async def call[R](
        self, fn: Callable[..., R], /, *args: Any, request_id: str | None = None
    ) -> R:
        """Call the registered function by identity, keeping its return type."""
        names = [name for name, (f, _) in self._definition._methods.items() if f is fn]
        if len(names) != 1:
            raise InvalidArgument("expected a unique registered entity method")
        return await self._invoke(names[0], args, request_id)

    async def _invoke(self, method: str, args: tuple[Any, ...], request_id: str | None) -> Any:
        fn, write = self._definition._methods[method]
        if len(args) > 1 or (not write and request_id is not None):
            raise InvalidArgument("expected at most one input and a request ID only on commands")
        # Omitted and explicit null have one representation across the three clients.
        if not args and len(inspect.signature(fn).parameters) == 2:
            args = (None,)
        arg = _encode(args[0] if args else None, 65536)
        token = ulid(REAL.now().ms) if request_id is None else request_id
        if not isinstance(token, str) or not token:
            raise InvalidArgument("expected a nonempty request ID")
        try:
            rid = hashlib.sha256(token.encode()).hexdigest()
        except UnicodeError as e:
            raise InvalidArgument("invalid request ID") from e
        try:
            for _ in range(64):
                obj = await self._store.get(self._head)
                h = (
                    _decode(obj.data)
                    if obj
                    else {
                        "revision": 0,
                        "state": json.loads(_encode(self._definition.initial())),
                        "recent": [],
                    }
                )
                if not write:
                    # § vdxb2d0qh@td4ja
                    return json.loads(_encode(fn(h["state"], *([json.loads(arg)] if args else []))))
                # § y8tgynm7h@jwwgp
                recent = h["recent"]
                previous = next((r for r in recent if r["id"] == rid), None)
                if previous is None and h["revision"] > _HOT:
                    old = await self._store.get(f"{self._prefix}/r-{rid}")
                    if old:
                        previous = _decode(old.data, rid)
                if previous is not None:
                    # § yds1jy3mw@ag29h
                    if previous["command"] != method or _encode(previous["input"]) != arg:
                        raise InvalidArgument(
                            "request ID already used for another command or input"
                        )
                    return previous["result"]
                result = fn(h["state"], *([json.loads(arg)] if args else []))
                result = json.loads(_encode(result, 65536))
                receipt = {"id": rid, "command": method, "input": json.loads(arg), "result": result}
                _encode(receipt, 65536)
                # Detach the validated state before yielding to the archive write.
                h["state"] = json.loads(_encode(h["state"]))
                _check_entity_depth(h["state"], 126)
                _check_entity_depth(receipt, 125)
                if len(recent) == _HOT:
                    # Archive a committed reply before it leaves the head.
                    first = recent.pop(0)
                    key = check_key("request ID", first["id"])
                    await self._store.create(f"{self._prefix}/r-{key}", _encode(first), expiry=None)
                recent.append(receipt)
                h["revision"] += 1
                data = _encode(h, 4 << 20)
                if obj is None:
                    if isinstance(await self._store.create(self._head, data, expiry=None), Created):
                        return result
                elif isinstance(
                    await self._store.cas(self._head, data, obj.etag, expiry=None), Written
                ):
                    return result
            raise StoreError("entity contention, retry with the same request ID")
        except StoreFailure as e:
            raise StoreError(str(e)) from e
        except ObserverRaised as e:
            raise e.error from None
