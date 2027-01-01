"""Keyed, synchronous state transitions on the namespace store."""

from __future__ import annotations

import hashlib
import inspect
import json
import re
from collections.abc import Callable, Mapping
from copy import copy
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, ClassVar, overload

if TYPE_CHECKING:
    from substantial.context import Context

import rfc8785

from substantial._proto import SAFE, check_json
from substantial.clock import REAL, Clock
from substantial.errors import (
    InvalidArgument,
    LayoutError,
    StoreError,
    SubstantialError,
    WaitTimeout,
)
from substantial.names import check_key, check_name
from substantial.observe import ObserverRaised
from substantial.plan import ulid
from substantial.stores import Created, Object, Store, StoreFailure, Written

_HOT = 32
_DAY = 86400000


@dataclass(frozen=True)
class Lifetime:
    """Idle and retention in whole days. Retention also bounds retries."""

    idle: int | None
    retention: int | None
    standard: ClassVar[Lifetime]
    ephemeral: ClassVar[Lifetime]
    persistent: ClassVar[Lifetime]
    forever: ClassVar[Lifetime]

    async def receive(self, context: Context, name: str, deadline: datetime | None = None) -> Any:
        """Bound one durable wait by inactivity and, optionally, a fixed deadline."""
        # § c30h88akm@8zkyf
        timeout = timedelta(days=self.idle) if self.idle else None
        if deadline is not None:
            remaining = deadline - await context.now()
            if remaining <= timedelta(0):
                raise WaitTimeout("workflow deadline reached")
            timeout = min(remaining, timeout) if timeout else remaining
        return await context.receive(name, timeout=timeout)

    def __post_init__(self) -> None:
        # § a8nspca1x@z2a81
        for n in (self.idle, self.retention):
            if n is not None and (type(n) is not int or not 1 <= n <= 36500):
                raise InvalidArgument("expected whole days between 1 and 36500")
        if self.idle is not None and (self.retention is None or self.idle + self.retention > 36500):
            raise InvalidArgument("idle plus retention must fit in 36500 days")


Lifetime.standard = Lifetime(30, 30)
Lifetime.ephemeral = Lifetime(1, 1)
Lifetime.persistent = Lifetime(None, 30)
Lifetime.forever = Lifetime(None, None)


def entity_request_id(clock: Clock = REAL, generate: Callable[[int], str] = ulid) -> str:
    """Create once and save with the operation, including across process restarts."""
    # § hq7qdncxv@t7ftd
    ms = clock.now().ms
    return f"{ms}/{generate(ms)}"


# § rabbgjpb2@bpvww
class RevisionConflict(SubstantialError):
    def __init__(self, expected: int, actual: int) -> None:
        super().__init__(f"expected entity revision {expected}, found {actual}")
        self.expected = expected
        self.actual = actual


class EntityClosed(SubstantialError):
    pass


class RequestExpired(SubstantialError):
    pass


# § end rabbgjpb2


@dataclass(frozen=True)
class EntitySnapshot[S]:
    revision: int
    value: S
    closed: bool


def _check_window(token: str, days: int | None, now: int) -> None:
    # § hq7qdncxv@fqch0
    if days is None:
        return
    match = re.fullmatch(r"(0|[1-9][0-9]{0,15})/.+", token, re.DOTALL)
    if not match or int(match[1]) > now:
        raise InvalidArgument("expected a dated entity request ID")
    # § one yds1jy3mw.a@62yz4
    if now - int(match[1]) >= days * _DAY:
        raise RequestExpired("entity request expired")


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
        and ("expected" not in r or (type(r["expected"]) is int and 0 <= r["expected"] <= SAFE))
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
                and type(obj.get("closed", False)) is bool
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
        lifetime: Lifetime,
        commands: Mapping[str, Callable[..., Any]],
        queries: Mapping[str, Callable[..., Any]],
    ) -> None:
        self.name = check_key("entity name", name)
        if not isinstance(lifetime, Lifetime):
            raise InvalidArgument("expected an entity lifetime")
        self.lifetime = lifetime
        self.initial = initial
        self._methods: dict[str, tuple[Callable[..., Any], bool]] = {}
        # § vdxb2d0qh@b7p9e
        for group, write in ((commands, True), (queries, False)):
            for method, fn in group.items():
                check_name("entity method", method)
                if (
                    method in self._methods
                    or method in {"call", "if_revision", "snapshot", "close"}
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
    lifetime: Lifetime,
    commands: Mapping[str, Callable[..., Any]],
    queries: Mapping[str, Callable[..., Any]],
) -> Entity[S]:
    """Define a family of independently addressed entities."""
    return Entity(name, initial, lifetime=lifetime, commands=commands, queries=queries)


class EntityRef[S]:
    """A client bound to one business key. Supply a stable request_id for retries."""

    def __init__(
        self,
        store: Store,
        definition: Entity[S],
        key: str,
        clock: Clock = REAL,
        generate: Callable[[int], str] = ulid,
    ) -> None:
        self._clock = clock
        self._generate = generate
        # § wsaa51a3v@466de
        self._store = store
        self._definition = definition
        name = check_key("entity name", definition.name)
        self._prefix = f"entities/v1/n-{name}/k-{check_key('entity key', key)}"
        self._head = self._prefix + "/head"

        self._expected: int | None = None
        self._ready = False
        self._cache: tuple[int, bytes, str] | None = None

    def if_revision(self, expected: int) -> EntityRef[S]:
        if type(expected) is not int or not 0 <= expected <= SAFE:
            raise InvalidArgument("expected a nonnegative entity revision")
        ref = copy(self)
        ref._expected = expected
        return ref

    async def snapshot(self) -> EntitySnapshot[S]:
        return await self._invoke("$snapshot", (), None)

    async def close(self, *, request_id: str | None = None) -> None:
        await self._invoke("$close", (), request_id)

    def __getattr__(self, method: str) -> Callable[..., Any]:
        if method.startswith("_") or method not in self._definition._methods:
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

    async def _ensure_expiry(self, days: int | None, expiry: int | None) -> None:
        if days and not self._ready:
            await self._store.check_expiry([days, expiry] if expiry else [days])
            self._ready = True

    async def _invoke(self, method: str, args: tuple[Any, ...], request_id: str | None) -> Any:
        fn, write = (
            (lambda state: None, method == "$close")
            if method in ("$snapshot", "$close")
            else self._definition._methods[method]
        )
        policy = self._definition.lifetime
        days = policy.retention
        # § one wbcq2mqag@jwvjd
        expiry = policy.idle + days if policy.idle and days else None
        expected = self._expected
        if len(args) > 1 or (not write and request_id is not None):
            raise InvalidArgument("expected at most one input and a request ID only on commands")
        # Omitted and explicit null have one representation across the three clients.
        if not args and len(inspect.signature(fn).parameters) == 2:
            args = (None,)
        arg = _encode(args[0] if args else None, 65536)
        token = entity_request_id(self._clock, self._generate) if request_id is None else request_id
        if not isinstance(token, str) or not token:
            raise InvalidArgument("expected a nonempty request ID")
        if write:
            _check_window(token, days, self._clock.now().ms)
        try:
            rid = hashlib.sha256(token.encode()).hexdigest()
        except UnicodeError as e:
            raise InvalidArgument("invalid request ID") from e
        try:
            if write:
                await self._ensure_expiry(days, expiry)
            for attempt in range(64):
                hint = self._cache if not attempt and write and not days else None
                if hint and expected == hint[0]:
                    obj = Object(data=hint[1], etag=hint[2])
                else:
                    hint = None
                    obj = await self._store.get(self._head)
                h: dict[str, Any] = (
                    _decode(obj.data)
                    if obj
                    else {
                        "revision": 0,
                        "state": json.loads(_encode(self._definition.initial())),
                        "recent": [],
                    }
                )
                # § wbcq2mqag@bds2w
                lifetime = {"idle": policy.idle, "retention": days} if days else None
                if obj and h.get("lifetime") != lifetime:
                    raise InvalidArgument("entity lifetime mismatch")
                if obj and days and type(h.get("updated")) is not int:
                    raise LayoutError("invalid entity timestamp")
                age = self._clock.now().ms - h["updated"] if obj and days else 0
                keep = days if h.get("closed") else expiry
                if obj and keep and age >= keep * _DAY:
                    # Keep the old ETag for a conditional replacement until collection.
                    h = {
                        "revision": 0,
                        "state": json.loads(_encode(self._definition.initial())),
                        "recent": [],
                    }
                elif (
                    obj
                    and policy.idle
                    and age >= policy.idle * _DAY
                    and not h.get("closed")
                    and (write or method == "$snapshot")
                ):
                    # Fence writers that began before the idle deadline.
                    await self._ensure_expiry(days, expiry)
                    h["closed"] = True
                    h["updated"] += policy.idle * _DAY
                    sealed = await self._store.cas(
                        self._head, _encode(h, 4 << 20), obj.etag, expiry=days
                    )
                    if not isinstance(sealed, Written):
                        continue
                closed = h.get("closed", False)
                if obj and not days:
                    self._cache = (h["revision"], obj.data, obj.etag)
                # § end wbcq2mqag
                # § sk2fjszdq@hpgm1
                if method == "$snapshot":
                    # § vdxb2d0qh@cw09y
                    return EntitySnapshot(h["revision"], h["state"], closed)
                if not write:
                    # § vdxb2d0qh@0cre1
                    return json.loads(_encode(fn(h["state"], *([json.loads(arg)] if args else []))))
                # § end sk2fjszdq
                # § y8tgynm7h@xpasv
                recent = h["recent"]
                previous = next((r for r in recent if r["id"] == rid), None)
                if previous is None and h["revision"] > _HOT:
                    old = await self._store.get(f"{self._prefix}/r-{rid}")
                    if old:
                        previous = _decode(old.data, rid)
                # § sk2fjszdq@arjsg
                # § one ew6qe0x4m.a@xwr0y
                # silcrow:follow
                _check_window(token, days, self._clock.now().ms)
                # § ew6qe0x4m@k0fnn
                # § yds1jy3mw@cgfbw
                if previous is not None:
                    # § one yds1jy3mw.b@220eg
                    if previous.get("expected") != expected:
                        raise InvalidArgument("request ID already used with another revision")
                    if previous["command"] != method or _encode(previous["input"]) != arg:
                        raise InvalidArgument(
                            "request ID already used for another command or input"
                        )
                    return previous["result"]
                # § end yds1jy3mw
                if expected is not None and expected != h["revision"]:
                    raise RevisionConflict(expected, h["revision"])
                # § end ew6qe0x4m
                if closed:
                    raise EntityClosed("entity closed")
                if method == "$close":
                    h["closed"] = True
                # § end sk2fjszdq
                try:
                    result = fn(h["state"], *([json.loads(arg)] if args else []))
                    result = json.loads(_encode(result, 65536))
                except Exception:
                    if hint:
                        latest = await self._store.get(self._head)
                        if not latest or latest.etag != hint[2]:
                            continue
                    raise
                receipt = {"id": rid, "command": method, "input": json.loads(arg), "result": result}
                # § ew6qe0x4m@qc40z
                if expected is not None:
                    receipt["expected"] = expected
                # § end ew6qe0x4m
                _encode(receipt, 65536)
                # Detach the validated state before yielding to the archive write.
                h["state"] = json.loads(_encode(h["state"]))
                _check_entity_depth(h["state"], 126)
                _check_entity_depth(receipt, 125)
                if len(recent) == _HOT:
                    # Archive a committed reply before it leaves the head.
                    first = recent.pop(0)
                    key = check_key("request ID", first["id"])
                    await self._store.create(f"{self._prefix}/r-{key}", _encode(first), expiry=days)
                recent.append(receipt)
                # § wbcq2mqag@m0wm0
                h["revision"] += 1
                if days:
                    renewed = self._clock.now().ms
                    if (
                        "updated" in h
                        and policy.idle
                        and renewed - h["updated"] >= policy.idle * _DAY
                    ):
                        continue
                    h.update(lifetime=lifetime, updated=renewed)
                    _check_window(token, days, self._clock.now().ms)
                data = _encode(h, 4 << 20)
                ttl = days if h.get("closed") else expiry
                # § end wbcq2mqag
                # § end y8tgynm7h
                # § one wbcq2mqag@a0fy4, y8tgynm7h@cnj6z
                written = (
                    await self._store.create(self._head, data, expiry=ttl)
                    if obj is None
                    else await self._store.cas(self._head, data, obj.etag, expiry=ttl)
                )
                # § one wbcq2mqag@sfadw, y8tgynm7h@79p3n
                if isinstance(written, (Written, Created)):
                    if not days:
                        self._cache = (h["revision"], data, written.etag)
                    return result
                self._cache = None
            raise StoreError("entity contention, retry with the same request ID")
        except StoreFailure as e:
            raise StoreError(str(e)) from e
        except ObserverRaised as e:
            raise e.error from None
