// A worker: the agent machine of I-23 driven against a store, and the replays it asks for.
import process from "node:process";
import { create } from "@bufbuild/protobuf";
import { type Clock, Inbox, REAL } from "./clock.ts";
import { type Held, heldOf, type Settled } from "./copies.ts";
import type { Core } from "./core.ts";
import { type Prices, pricesProto } from "./cost.ts";
import { Duration, seconds } from "./durations.ts";
import { ConfigError, CoreError, InvalidArgument, onlyOptions, ProtocolError } from "./errors.ts";
import { AgentMachine } from "./machines.ts";
import { type Metering, ObserverRaised, Scan, Skewed } from "./observe.ts";
import { agent, type boundary, type layout, run, time } from "./proto.ts";
import type { ReplayEvent } from "./replay.ts";
import { Replays } from "./replays.ts";
import type { Settings } from "./settings.ts";
import { perform } from "./stores/open.ts";
import type { Store } from "./stores/store.ts";
import type { Workflows } from "./workflow.ts";

type Event =
  | ReplayEvent
  | { readonly kind: "feed"; readonly id: bigint; readonly result: boundary.OpResult }
  | { readonly kind: "wake" }
  | { readonly kind: "wakeWorkflow"; readonly workflow: string }
  | { readonly kind: "shutdown"; readonly graceMs?: number }
  | { readonly kind: "drain"; readonly until: number }
  | {
      readonly kind: "started";
      readonly run: string;
      readonly head: Uint8Array;
      readonly etag: string;
    }
  | { readonly kind: "unreserve"; readonly run: string };

export interface DrainOptions {
  /** The horizon, from now: what is due by then is served. */
  readonly within: Duration;
}

/** The `within` of `drain`, checked. */
export function drainWithin(options: DrainOptions): Duration {
  onlyOptions(options, ["within"], "drain");
  const { within } = options;
  if (!(within instanceof Duration)) {
    throw new InvalidArgument(`within is a Duration, not ${within}`);
  }
  return within;
}

/** The name of a worker's loop task, before its id. */
export const LOOP = "worker ";

// How many times the core reissues an operation that still failed after the adapter's own
// retries (I-26).
const OP_RETRIES = 5;

function randomSeed(): Uint8Array {
  // § gpzydmca3.c@96et4
  return crypto.getRandomValues(new Uint8Array(32));
}

export function agentConfig(
  worker: string,
  workflows: Workflows,
  s: Settings,
  storeWaits: boolean,
  prices: Prices | undefined,
  seed?: Uint8Array,
): agent.AgentConfig {
  return create(agent.AgentConfigSchema, {
    prefix: "",
    worker,
    workflows: workflows.served().map(({ retention, linger, ...served }) => ({
      ...served,
      ...(retention === undefined ? {} : { retention: retentionOf(retention) }),
      // § one q6qn4p3r6.a@efapm
      lingerMs: BigInt((linger ?? s.linger).ms),
    })),
    concurrency: s.concurrency,
    claimTtlMs: BigInt(s.claimTtl.ms),
    claimSkewMs: BigInt(s.claimSkew.ms),
    maxIdleMs: BigInt(s.maxIdle.ms),
    duePage: s.duePage,
    duePages: s.duePages,
    opRetries: OP_RETRIES,
    seed: seed ?? randomSeed(),
    settings: {
      commitEveryMs: BigInt(s.commitEvery.ms),
      continueAsNewAfterSegments: BigInt(s.continueAsNewAfter.segments),
      continueAsNewAfterBytes: BigInt(s.continueAsNewAfter.bytes),
      dedupWindowMs: BigInt(s.dedupWindow.ms),
      retention: retentionOf(s.retention),
      ...(prices === undefined ? {} : { prices: pricesProto(prices) }),
      maxHistoryBytes: BigInt(s.maxHistoryBytes),
      maxHistoryEvents: BigInt(s.maxHistoryEvents),
      maxReplayInbox: BigInt(s.maxReplayInbox),
      maxSeen: BigInt(s.maxSeen),
      historyWarnPercent: s.historyWarnPercent,
    },
    blockedInitialMs: BigInt(s.blockedInitial.ms),
    blockedMaxMs: BigInt(s.blockedMax.ms),
    blockedMultiplier: s.blockedMultiplier,
    storeWaits,
    waitSeconds: s.wait.ms / 1000,
    lingering: s.lingering,
  });
}

function retentionOf(days: number): run.Retention {
  return create(run.RetentionSchema, { days });
}

function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

/** What a worker tells the namespace that made it. */
export interface WorkerHooks {
  /** It stopped for good: it shut down, or its loop died and was not restarted. */
  stopped(): void;
  /** A loop of it died with `error`, whether restarted or not. */
  died(error: unknown): void;
  /** It wrote the end of the run whose head is `key`. */
  ended(key: string): void;
}

/** What one life of a worker runs on: the test environment gives each its own. */
export interface Incarnation {
  readonly core: Core;
  /** Observed already when its `Substantial` has an observer. */
  readonly store: Store;
  readonly clock: Clock;
  readonly id: string;
  /** The core's seed, each replay's derived from it; a fresh one when undefined. */
  readonly seed?: Uint8Array;
}

/** An incarnation on the real clock, with a random id. */
export function realIncarnation(core: Core, store: Store): Incarnation {
  return { core, store, clock: REAL, id: hex(crypto.getRandomValues(new Uint8Array(8))) };
}

let wakeWorker: (worker: Worker) => void;
let wakeWorkerOn: (worker: Worker, workflow: string) => void;
let restartWorker: (worker: Worker, incarnation: Incarnation) => void;
let leaveWorker: (worker: Worker, graceMs: number) => void;
let workerPending: (worker: Worker) => boolean;
let drainWorker: (worker: Worker, within: Duration) => void;
let endedWorker: (worker: Worker) => Promise<void>;
let reserveOn: (
  worker: Worker,
  run: string,
  workflow: string,
  version: number | undefined,
) => layout.Lease | undefined;
let startedOn: (worker: Worker, run: string, head: Uint8Array, etag: string) => void;
let unreserveOn: (worker: Worker, run: string) => void;

/** The lease a start of this process creates the run's head with, `undefined` when `worker` does
 * not take the run at once or its loop does not run. It asks the loop's machine at once: in a
 * test environment, the loop runs only while the environment settles. */
export function reserve(
  worker: Worker,
  run: string,
  workflow: string,
  version: number | undefined,
): layout.Lease | undefined {
  return reserveOn(worker, run, workflow, version);
}

/** The head a reserved start created, and the etag its create answered. */
export function started(worker: Worker, run: string, head: Uint8Array, etag: string): void {
  startedOn(worker, run, head, etag);
}

/** A reserved start that created no head. */
export function unreserve(worker: Worker, run: string): void {
  unreserveOn(worker, run);
}

/** Wakes `worker` at once for a full scan of every workflow it serves. */
export function wake(worker: Worker): void {
  wakeWorker(worker);
}

/** Wakes `worker` at once on `workflow`, as after a start or a send from this process: it lists
 * that workflow's due entries alone. */
export function wakeOn(worker: Worker, workflow: string): void {
  wakeWorkerOn(worker, workflow);
}

/** Starts `worker` again as `incarnation`, its last life abandoned. */
export function restart(worker: Worker, incarnation: Incarnation): void {
  restartWorker(worker, incarnation);
}

/** Shuts `worker` down with a grace of `graceMs`, without waiting for it. */
export function leave(worker: Worker, graceMs: number): void {
  leaveWorker(worker, graceMs);
}

/** Whether `worker` has events it has not taken yet. */
export function pending(worker: Worker): boolean {
  return workerPending(worker);
}

/** Asks `worker` to drain within `within`, without waiting for it. */
export function startDrain(worker: Worker, within: Duration): void {
  drainWorker(worker, within);
}

/** Its loop's end, its error thrown if it died. */
export function ended(worker: Worker): Promise<void> {
  return endedWorker(worker);
}

/** Runs the workflows it is given, from its creation: `await using` it,
 * `shutdown()` it, or `serve()` it until a SIGTERM or a Ctrl-C. */
export class Worker {
  readonly #workflows: Workflows;
  readonly #settings: Settings;
  readonly #hooks: WorkerHooks;
  readonly #metering: Metering;
  readonly #reincarnate: (() => Incarnation) | undefined;
  #events = new Inbox<Event>();
  #loop: Promise<void> = Promise.resolve();
  #running = false;
  #failure: { error: unknown } | undefined;
  #leaving = false;
  #wakePending = false;
  #clock: Clock = REAL;
  /** The machine of the running loop. */
  #machine: AgentMachine | undefined;
  #id = "";
  /** The runs due that a drain left to the workers that hold them, by chain, until it replays one. */
  readonly #held = new Map<string, Held>();
  /** The horizon of a drain asked for, which a life Chaos starts in place of another drains to. */
  #drainUntil: number | undefined;

  /** `reincarnate` gives the life a loop that dies is restarted as; none, it stays dead. */
  constructor(
    incarnation: Incarnation,
    reincarnate: (() => Incarnation) | undefined,
    workflows: Workflows,
    settings: Settings,
    hooks: WorkerHooks,
    metering: Metering,
  ) {
    this.#workflows = workflows;
    this.#settings = settings;
    this.#hooks = hooks;
    this.#metering = metering;
    this.#reincarnate = reincarnate;
    this.#start(incarnation, true);
  }

  static {
    wakeWorker = (worker) => worker.#wake();
    // § one c46hgkfse@j1b4e
    wakeWorkerOn = (worker, workflow) => worker.#events.push({ kind: "wakeWorkflow", workflow });
    restartWorker = (worker, incarnation) => worker.#start(incarnation, true);
    leaveWorker = (worker, graceMs) => worker.#leave(graceMs);
    workerPending = (worker) => !worker.#events.empty;
    drainWorker = (worker, within) => worker.#drain(within);
    endedWorker = (worker) => worker.#ended();
    reserveOn = (worker, run, workflow, version) => {
      const machine = worker.#machine;
      return machine?.reserve(run, workflow, version, time(worker.#clock.now()));
    };
    startedOn = (worker, run, head, etag) =>
      worker.#events.push({ kind: "started", run, head, etag });
    unreserveOn = (worker, run) => worker.#events.push({ kind: "unreserve", run });
  }

  #start(incarnation: Incarnation, checkExpiry: boolean): void {
    const { core, store, clock, id } = incarnation;
    const waits = store.capabilities.wait;
    const s = this.#settings;
    // § q6qn4p3r6.b@ffxs4
    for (const { name, linger } of this.#workflows.served()) {
      if ((linger ?? s.linger).ms > 0 && s.lingering === 0) {
        throw new ConfigError(`workflow ${JSON.stringify(name)} lingers, and lingering is 0`);
      }
    }
    // § end q6qn4p3r6.b
    const prices = this.#metering.prices;
    const config = agentConfig(id, this.#workflows, s, waits, prices, incarnation.seed);
    let machine: AgentMachine;
    try {
      machine = new AgentMachine(core, config);
    } catch (e) {
      // The config is the worker's: one the core refuses, such as prices in a currency outside
      // ISO 4217, is a ConfigError where the worker starts.
      if (e instanceof CoreError && e.kind === "INVALID") throw new ConfigError(e.detail);
      throw e;
    }
    let first: agent.AgentCommand;
    try {
      first = machine.next(time(clock.now()));
    } catch (e) {
      machine.close();
      throw e;
    }
    const events = new Inbox<Event>();
    if (this.#drainUntil !== undefined) events.push({ kind: "drain", until: this.#drainUntil });
    this.#events = events;
    this.#clock = clock;
    this.#id = id;
    this.#wakePending = false;
    this.#failure = undefined;
    this.#running = true;
    const host = { store, stepTimeout: s.stepTimeout, metering: this.#metering };
    const replays = new Replays(core, this.#workflows, events, host, clock);
    const life = { served: false };
    const loop = clock.spawn(
      () => this.#run(machine, replays, first, clock, store, events, checkExpiry, life),
      `${LOOP}${id}`,
    );
    this.#loop = loop.settled.then(() => {
      if (this.#events !== events) return;
      this.#running = false;
      try {
        loop.result();
      } catch (error) {
        // § pgv9r1j12@yxt84
        console.error(`substantial: worker ${id} died:`, error);
        this.#hooks.died(error);
        if (life.served && !this.#leaving && this.#reincarnate !== undefined) {
          // § pgv9r1j12.c@0m1k3
          try {
            this.#start(this.#reincarnate(), false);
            return;
          } catch (e) {
            console.error(`substantial: worker ${id} could not restart:`, e);
            this.#hooks.died(e);
            this.#failure = { error: e };
          }
        } else {
          // § pgv9r1j12.d@hnf2b
          this.#failure = { error };
        }
      }
      this.#hooks.stopped();
    });
  }

  /** The id its loop writes in its leases, new at each restart, which `run.holder()` names. */
  get id(): string {
    // § one e7ebw8rxp@8atx6
    return this.#id;
  }

  /** Whether its loop runs: neither shut down nor dead. */
  get alive(): boolean {
    // § pgv9r1j12.a@497mc
    return this.#running;
  }

  /** The error that killed its loop, else `undefined`: what a readiness probe reads. */
  get error(): unknown {
    // § pgv9r1j12.a@yw0pr
    return this.#failure?.error;
  }

  #wake(): void {
    if (!this.#wakePending) {
      this.#wakePending = true;
      this.#events.push({ kind: "wake" });
    }
  }

  async #ended(): Promise<void> {
    // A restart replaces the loop awaited.
    for (let loop = this.#loop; ; loop = this.#loop) {
      await loop;
      if (loop === this.#loop) break;
    }
    // § one cjtegwkna.a@p2dbx
    if (this.#failure !== undefined) throw this.#failure.error;
  }

  /** Starts no new replay and lets the steps in flight end within `shutdownGrace`. */
  shutdown(): Promise<void> {
    this.#leave();
    return this.#ended();
  }

  #leave(graceMs?: number): void {
    this.#leaving = true;
    this.#events.push(graceMs === undefined ? { kind: "shutdown" } : { kind: "shutdown", graceMs });
  }

  /** Serves every run due now or within `within`, those its own work makes due, and those of a
   * crashed worker whose claim expires by then, then stops as `shutdown` does once nothing is due
   * by then and nothing is in flight; throws the worker's error if it died. */
  drain(options: DrainOptions): Promise<void> {
    this.#drain(drainWithin(options));
    return this.#ended();
  }

  /** Drains what is due now, and says which of it another worker holds: once it returns, every other
   * run it serves, those its own work started included, has ended, is blocked, or waits on a
   * message or on a later time. The worker has stopped then, as after `drain`. */
  async settle(): Promise<Settled> {
    // § z9vdfgcg9@6s368
    await this.drain({ within: seconds(0) });
    return { held: [...this.#held.values()] };
  }

  #drain(within: Duration): void {
    // § cjtegwkna@k3gbp
    this.#drainUntil = this.#clock.now() + within.ms;
    this.#events.push({ kind: "drain", until: this.#drainUntil });
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.shutdown();
  }

  /** Runs until a SIGTERM or a Ctrl-C (SIGINT), or until `shutdown()`, then shuts down. */
  async serve(): Promise<void> {
    // § dh7y75pvn.a@hyktz
    // § k6m3smdpk@zh24g
    const terminate = () => this.#leave();
    process.on("SIGTERM", terminate);
    // § end k6m3smdpk
    process.on("SIGINT", terminate);
    try {
      await this.#ended();
    } finally {
      process.off("SIGTERM", terminate);
      process.off("SIGINT", terminate);
    }
  }

  async #run(
    machine: AgentMachine,
    replays: Replays,
    first: agent.AgentCommand,
    clock: Clock,
    store: Store,
    events: Inbox<Event>,
    checkExpiry: boolean,
    life: { served: boolean },
  ): Promise<void> {
    let grace = 0;
    let graceEnds: number | undefined;
    // A start reserves only while the loop runs: in a `testing.Env`, while the environment
    // settles.
    this.#machine = machine;
    try {
      if (checkExpiry) {
        // § cfdckf61n.c@e1g5a
        // Before it serves anything: a run written with a retention no rule expires would never be
        // removed. A `create` or `open` a crash stops halfway leaves its probe keys, `probe/<id>/`,
        // which only their expiry of 1 day removes.
        const retentions = this.#workflows.served().flatMap(({ retention: r }) => r ?? []);
        await store.checkExpiry([...retentions, this.#settings.retention, 1]);
        // § end cfdckf61n.c
      }
      for (let command = first; ; command = machine.next(time(clock.now()))) {
        const c = command.command;
        switch (c.case) {
          case "store": {
            const { id, op } = c.value;
            if (op === undefined) throw new ProtocolError("store command without an op");
            clock.spawn(async () => {
              try {
                const result = await perform(store, op);
                // Only an end's write carries an expiry; the wait reads the end from the store.
                const cas = op.op.case === "cas" ? op.op.value : undefined;
                if (result.result.case === "written" && cas?.expiryDays !== undefined) {
                  this.#hooks.ended(cas.key);
                }
                events.push({ kind: "feed", id, result });
              } catch (e) {
                if (!(e instanceof ObserverRaised)) throw e;
                events.push({ kind: "died", error: e.error });
              }
            }, "store op");
            break;
          }
          case "replay":
            if (c.value.input === undefined) throw new ProtocolError("replay without input");
            this.#held.delete(c.value.run);
            replays.spawn(c.value.run, c.value.input, c.value.dueAt);
            life.served = true;
            break;
          case "committed":
            replays.committed(c.value);
            break;
          case "arrived":
            replays.arrived(c.value);
            break;
          case "resume":
            replays.resume(c.value);
            break;
          case "release":
            replays.release(c.value);
            break;
          case "claimed":
            replays.claimed(c.value);
            break;
          case "held": {
            const { run: chain, worker, until } = c.value;
            this.#held.set(chain, heldOf(chain, worker, until));
            break;
          }
          case "scanned":
            // After its observer heard of it: one that throws at each scan would restart it forever.
            this.#metering.tell(new Scan(c.value.workflow, c.value.due));
            life.served = true;
            break;
          case "skewed": {
            const { run: left, current, segmentAt, now } = c.value;
            if (segmentAt === undefined || now === undefined) {
              throw new ProtocolError(`skewed ${left} without its times`);
            }
            const [at, clockNow] = [new Date(Number(segmentAt.ms)), new Date(Number(now.ms))];
            console.error(
              `substantial: run ${current} of chain ${left} left alone: this worker's clock, ` +
                `${clockNow.toISOString()}, is behind its last segment, ${at.toISOString()}, ` +
                "by more than claim_skew",
            );
            // The agent released the run already: telling is all there is to do.
            // § yp7fv5sa7.c@7bpdc
            this.#metering.tell(new Skewed(left, current, at, clockNow));
            break;
          }
          case "stopReplay":
            replays.stop(c.value);
            break;
          case "waitUntil": {
            let at = Number(c.value.ms);
            const pastGrace = graceEnds !== undefined && replays.running.size > 0;
            if (graceEnds !== undefined && pastGrace) {
              at = Math.min(at, clock.now() + Math.max(0, graceEnds - clock.elapsed()));
            }
            if (events.empty) await clock.wait([events.signal()], at);
            const event = events.take();
            if (event === undefined) {
              if (graceEnds !== undefined && pastGrace && clock.elapsed() >= graceEnds) {
                // § dh7y75pvn.b@d179a
                replays.stopAll();
                graceEnds = clock.elapsed() + grace;
              }
              break;
            }
            switch (event.kind) {
              case "feed":
                machine.feed(event.id, event.result);
                break;
              case "commit":
                machine.commit(event.chain, event.commit);
                break;
              case "claim":
                machine.claim(event.chain);
                break;
              case "ended":
                if (!event.paused) replays.running.delete(event.chain);
                machine.replayEnded(event.chain, event.end);
                break;
              case "started":
                machine.started(event.run, event.head, event.etag);
                break;
              case "unreserve":
                machine.unreserve(event.run);
                break;
              case "wake":
                this.#wakePending = false;
                machine.wake();
                break;
              case "wakeWorkflow":
                machine.wakeWorkflow(event.workflow);
                break;
              case "died":
                throw event.error;
              case "drain":
                machine.drain(time(event.until));
                break;
              case "shutdown":
                if (graceEnds === undefined) {
                  // § dh7y75pvn@q4qtc
                  grace = event.graceMs ?? this.#settings.shutdownGrace.ms;
                  graceEnds = clock.elapsed() + grace;
                  machine.shutdown();
                }
                break;
            }
            break;
          }
          case "stop":
            return;
          default:
            throw new ProtocolError("empty agent command");
        }
      }
    } finally {
      replays.stopAll();
      // A restarted worker's next life may hold its own machine already.
      if (this.#machine === machine) this.#machine = undefined;
      machine.close();
    }
  }
}
