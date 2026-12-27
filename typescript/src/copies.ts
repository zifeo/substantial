// What a chain recorded since a cursor, and its copies: a snapshot of a chain at rest, imported into
// another namespace or back (I-17); and what a worker that settled leaves behind.
import {
  type Apart,
  type ApartEvent,
  ImportRefused,
  NotAtRest,
  ProtocolError,
  StoreError,
} from "./errors.ts";
import { type layout, parseJson, type plan } from "./proto.ts";

/** An event of a run's history, as its replay reads it. */
export interface HistoryEvent {
  /** The run whose segment recorded it: the chain's last run, or a failed run it resumes. */
  readonly run: string;
  readonly segment: number;
  /** When the segment was committed. */
  readonly at: Date;
  /** `step`, `step_retry`, `step_failed`, `timer`, `fired`, `message`, `child`, `sent`,
   * `published`, `budget_exceeded`, `completed`, `failed`, `cancelled`, `continued`, `watched` or
   * `patched`. */
  readonly kind: string;
  /** The event's fields: times in RFC 3339, failures as `{type, message, retryable, details}`, a
   * value of raw bytes as `{"$bytes": "<base64>"}`. */
  readonly data: Record<string, unknown>;
}

/** The chain goes on as `run`, a retry or a reset of the run before: that run's events are now
 * `history`, those of them that `run` replays. */
export interface Rewound {
  readonly kind: "rewound";
  readonly run: string;
  readonly history: HistoryEvent[];
}

/** The runs after `after` and before `before` are past their retention: the changes start with
 * those of `before`. `after` is the cursor's run, `undefined` for a call without a cursor. */
export interface Gap {
  readonly after: string | undefined;
  readonly before: string;
}

/** What a chain recorded since a cursor, in the order recorded: an event is of the run it names, a
 * run after another one going on from it, compressed. */
export interface Changes {
  readonly items: (HistoryEvent | Rewound)[];
  /** Where the next call goes on from: plain text, to keep. */
  readonly cursor: string;
  /** The runs whose changes are lost, if some are. */
  readonly gap: Gap | undefined;
}

/** What an import did: the chain was not there; the snapshot goes on from the copy that was there,
 * and is in its place; or the copy that was there is the same. */
export type Imported = "created" | "continued" | "unchanged";

/** A run another worker holds, alive or not: any worker may take it from `until` on, unless that
 * one renews its lease before. */
export interface Held {
  readonly chain: string;
  readonly worker: string;
  readonly until: Date;
}

/** What a worker that settled leaves behind. */
export interface Settled {
  /** The runs due that it left to the workers that hold them. */
  readonly held: Held[];
}

function date(at: layout.Time | undefined, what: string): Date {
  if (at === undefined) throw new ProtocolError(`${what} without a time`);
  return new Date(Number(at.ms));
}

function fields(data: Uint8Array): Record<string, unknown> {
  return parseJson(data) as Record<string, unknown>;
}

export function historyEvent(event: plan.HistoryEvent): HistoryEvent {
  return {
    run: event.run,
    segment: Number(event.segment),
    at: date(event.at, "a history event"),
    kind: event.kind,
    data: fields(event.data),
  };
}

export function heldOf(run: string, worker: string, until: layout.Time | undefined): Held {
  return { chain: run, worker, until: date(until, "a held run") };
}

export function changesOf(since: plan.Changes_Since): Changes {
  const items = since.changes.map(({ change }): HistoryEvent | Rewound => {
    if (change.case === "event") return historyEvent(change.value);
    if (change.case !== "rewound") throw new ProtocolError("an empty change");
    const { run, history } = change.value;
    return { kind: "rewound", run, history: history.map(historyEvent) };
  });
  const gap = since.gap && { after: since.gap.after, before: since.gap.before };
  return { items, cursor: since.cursor, gap };
}

export function notAtRest({ chain, message }: plan.NotAtRest): NotAtRest {
  return new NotAtRest(chain, message);
}

/** What an import did, and the workflows whose workers it wakes. */
export function importedOf(imported: plan.Imported["imported"]): [Imported, string[]] {
  switch (imported.case) {
    case "created":
    case "continued":
    case "unchanged":
      return [imported.case, imported.value.workflows];
    case "notAtRest":
      throw notAtRest(imported.value);
    case "failed":
      throw new StoreError(imported.value.message);
    case "refused": {
      const { chain, run, event, held, given, message } = imported.value;
      const shown = (e: plan.Imported_Shown | undefined): ApartEvent | undefined =>
        e && { kind: e.kind, data: fields(e.data) };
      const apart: Apart = {
        chain,
        run,
        event: event === undefined ? undefined : Number(event),
        held: shown(held),
        given: shown(given),
        message,
      };
      throw new ImportRefused(apart);
    }
    default:
      throw new ProtocolError("an empty import");
  }
}
