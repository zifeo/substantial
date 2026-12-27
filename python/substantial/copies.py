"""What a chain recorded since a cursor, and its copies: a snapshot of a chain at rest, imported
into another namespace or back (I-17); and what a worker that settled leaves behind."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from substantial._proto import plan
from substantial.errors import (
    Apart,
    ApartEvent,
    ImportRefused,
    NotAtRest,
    ProtocolError,
    StoreError,
)


@dataclass(frozen=True)
class HistoryEvent:
    """An event of a run's history, with the segment that recorded it."""

    # The run of the segment: the chain's last run, or a failed run it resumes.
    run: str
    segment: int
    # When the segment was committed.
    at: datetime
    kind: str
    # The event's fields: times in RFC 3339, failures as {"type", "message", "retryable",
    # "details"}, a value of raw bytes as {"$bytes": <base64>}.
    data: dict[str, Any]


@dataclass(frozen=True)
class Rewound:
    """The chain goes on as `run`, a retry or a reset of the run before: that run's events are now
    `history`, those of them that `run` replays."""

    run: str
    history: list[HistoryEvent]


@dataclass(frozen=True)
class Gap:
    """The runs after `after` and before `before` are past their retention: the changes start with
    those of `before`. `after` is the cursor's run, `None` for a call without a cursor."""

    after: str | None
    before: str


@dataclass(frozen=True)
class Changes:
    """What a chain recorded since a cursor, in the order recorded: an event is of the run it names,
    a run after another one going on from it, compressed."""

    items: list[HistoryEvent | Rewound]
    # Where the next call goes on from: plain text, to keep.
    cursor: str
    # The runs whose changes are lost, if some are.
    gap: Gap | None


type Imported = Literal["created", "continued", "unchanged"]


@dataclass(frozen=True)
class Held:
    """A run another worker holds, alive or not: any worker may take it from `until` on, unless that
    one renews its lease before."""

    chain: str
    worker: str
    until: datetime


@dataclass(frozen=True)
class Settled:
    """What a worker that settled leaves behind: the runs due that it left to the workers that hold
    them."""

    held: list[Held] = field(default_factory=list)


def history_event(e: plan.HistoryEvent, at: Callable[[Any], datetime]) -> HistoryEvent:
    return HistoryEvent(
        run=e.run, segment=e.segment, at=at(e.at), kind=e.kind, data=json.loads(e.data)
    )


def changes_of(since: plan.Changes.Since, at: Callable[[Any], datetime]) -> Changes:
    items: list[HistoryEvent | Rewound] = []
    for change in since.changes:
        if change.WhichOneof("change") == "event":
            items.append(history_event(change.event, at))
        else:
            rewound = change.rewound
            items.append(Rewound(rewound.run, [history_event(e, at) for e in rewound.history]))
    gap = None
    if since.HasField("gap"):
        gap = Gap(since.gap.after if since.gap.HasField("after") else None, since.gap.before)
    return Changes(items, since.cursor, gap)


def imported_of(case: str, value: Any) -> tuple[Imported, list[str]]:
    """What an import did, and the workflows whose workers it wakes."""
    if case in ("created", "continued", "unchanged"):
        return case, list(value.workflows)  # type: ignore[return-value]
    if case == "not_at_rest":
        raise NotAtRest(value.chain, value.message)
    if case == "failed":
        raise StoreError(value.message)
    if case != "refused":
        raise ProtocolError(f"import answered {case}")

    def shown(name: str) -> ApartEvent | None:
        if not value.HasField(name):
            return None
        event = getattr(value, name)
        return ApartEvent(event.kind, json.loads(event.data))

    raise ImportRefused(
        Apart(
            chain=value.chain,
            run=value.run,
            event=value.event if value.HasField("event") else None,
            held=shown("held"),
            given=shown("given"),
            message=value.message,
        )
    )
