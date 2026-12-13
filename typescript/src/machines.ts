// Typed wrappers over the machines of the core: run, agent and plan (I-23).
import {
  create,
  fromBinary,
  type Message,
  type MessageInitShape,
  toBinary,
} from "@bufbuild/protobuf";
import type { GenMessage } from "@bufbuild/protobuf/codegenv2";
import { type Core, Kind } from "./core.ts";
import {
  CoreError,
  LayoutError,
  NonDeterminism,
  ProtocolError,
  Trap,
  ValueTooLarge,
} from "./errors.ts";
import { agent, type boundary, type layout, plan, run } from "./proto.ts";

const ERROR_KINDS = [
  "UNSPECIFIED",
  "NON_DETERMINISM",
  "INVALID",
  "ENDED",
  "CORRUPT",
  "LAYOUT",
  "VALUE_TOO_LARGE",
];

export function coreError(e: boundary.CoreError): Error {
  const kind = ERROR_KINDS[e.kind] ?? String(e.kind);
  if (kind === "NON_DETERMINISM") return new NonDeterminism(e.message);
  if (kind === "LAYOUT") return new LayoutError(e.message);
  if (kind === "VALUE_TOO_LARGE") return new ValueTooLarge(e.message);
  return new CoreError(kind, e.message);
}

type Oneof = { case: string; value: unknown } | { case: undefined; value?: undefined };
type Response = Message & { response: Oneof };
type Answer<R extends Response, K extends string> = Extract<R["response"], { case: K }>["value"];

/** A machine of the core, dropped with `sub_drop` by `close`. */
class Machine<Req extends Message, Res extends Response> {
  readonly #core: Core;
  readonly #request: GenMessage<Req>;
  readonly #response: GenMessage<Res>;
  #id: number | undefined;

  constructor(
    core: Core,
    kind: Kind,
    input: Uint8Array,
    request: GenMessage<Req>,
    response: GenMessage<Res>,
  ) {
    this.#core = core;
    this.#request = request;
    this.#response = response;
    this.#id = core.newMachine(kind, input);
    // An input the core refuses fails here, not at the first call.
    const refused = core.refused(this.#id);
    if (refused === undefined) return;
    this.close();
    let answer: agent.AgentResponse;
    try {
      // Every response has its CoreError as field 1: any of them decodes it.
      answer = fromBinary(agent.AgentResponseSchema, refused);
    } catch (e) {
      throw new ProtocolError(`undecodable refusal: ${e instanceof Error ? e.message : e}`);
    }
    if (answer.response.case !== "error") throw new ProtocolError("a refusal without its error");
    throw coreError(answer.response.value);
  }

  close(): void {
    if (this.#id !== undefined) {
      const id = this.#id;
      this.#id = undefined;
      this.#core.dropMachine(id);
    }
  }

  protected expect<K extends Exclude<Res["response"]["case"], "error" | undefined>>(
    request: Req,
    expected: K,
  ): Answer<Res, K> {
    if (this.#id === undefined) {
      throw new ProtocolError("a call on a dropped machine");
    }
    let out: Res;
    try {
      out = fromBinary(this.#response, this.#core.call(this.#id, toBinary(this.#request, request)));
    } catch (e) {
      if (e instanceof Trap) throw e;
      throw new ProtocolError(`undecodable response: ${e instanceof Error ? e.message : e}`);
    }
    const answer = out.response;
    if (answer.case === "error") {
      throw coreError(answer.value as boundary.CoreError);
    }
    if (answer.case !== expected) {
      // § b80k2s0e4.a@gfptd
      throw new ProtocolError(`expected ${expected}, got ${answer.case}`);
    }
    return answer.value as Answer<Res, K>;
  }
}

/** The run machine of one replay. */
export class RunMachine extends Machine<run.RunRequest, run.RunResponse> {
  constructor(core: Core, input: run.RunInput) {
    const data = toBinary(run.RunInputSchema, input);
    super(core, Kind.RUN, data, run.RunRequestSchema, run.RunResponseSchema);
  }

  call(call: run.Call, now: layout.Time): run.Called {
    const value = create(run.RunRequest_MakeCallSchema, { call, now });
    return this.expect(
      create(run.RunRequestSchema, { request: { case: "call", value } }),
      "called",
    );
  }

  stepEnded(
    call: bigint,
    attempt: number,
    outcome: run.Outcome,
    charges: layout.Amount[],
    now: layout.Time,
  ): void {
    const value = create(run.RunRequest_StepEndedSchema, { call, attempt, outcome, charges, now });
    this.expect(create(run.RunRequestSchema, { request: { case: "stepEnded", value } }), "done");
  }

  satisfied(call: bigint): void {
    this.expect(
      create(run.RunRequestSchema, { request: { case: "satisfied", value: call } }),
      "done",
    );
  }

  arrived(messages: run.InboxMessage[], cost: layout.Cost): void {
    const value = create(run.RunRequest_ArrivedSchema, { messages, cost });
    this.expect(create(run.RunRequestSchema, { request: { case: "arrived", value } }), "done");
  }

  /** The messages of `AgentCommand.arrived`, cancels that reached the run while its replay runs. */
  interrupted(messages: run.InboxMessage[]): void {
    const value = create(run.RunRequest_InterruptedSchema, { messages });
    this.expect(create(run.RunRequestSchema, { request: { case: "interrupted", value } }), "done");
  }

  next(now: layout.Time): run.Next {
    return this.expect(
      create(run.RunRequestSchema, { request: { case: "next", value: now } }),
      "next",
    );
  }

  /** The answer to `Next.store`, never a failed one. */
  stored(result: boundary.OpResult): void {
    this.expect(
      create(run.RunRequestSchema, { request: { case: "stored", value: result } }),
      "done",
    );
  }

  /** The answer to `Next.claim`, once the agent holds the run's claim. */
  claimed(): void {
    this.expect(create(run.RunRequestSchema, { request: { case: "claimed", value: {} } }), "done");
  }

  /** A lingering run's wakeup, once the machine answered `idle` after a suspension that lingers. */
  resume(resume: run.RunResume): void {
    this.expect(
      create(run.RunRequestSchema, { request: { case: "resume", value: resume } }),
      "done",
    );
  }
}

/** The agent machine of one worker. */
export class AgentMachine extends Machine<agent.AgentRequest, agent.AgentResponse> {
  constructor(core: Core, config: agent.AgentConfig) {
    const data = toBinary(agent.AgentConfigSchema, config);
    super(core, Kind.AGENT, data, agent.AgentRequestSchema, agent.AgentResponseSchema);
  }

  #done(request: MessageInitShape<typeof agent.AgentRequestSchema>["request"]): void {
    this.expect(create(agent.AgentRequestSchema, { request }), "done");
  }

  next(now: layout.Time): agent.AgentCommand {
    const request = create(agent.AgentRequestSchema, { request: { case: "next", value: now } });
    return this.expect(request, "command");
  }

  feed(id: bigint, result: boundary.OpResult): void {
    const value = create(agent.AgentRequest_FeedSchema, { id, result });
    this.#done({ case: "feed", value });
  }

  commit(runId: string, commit: run.Commit): void {
    const value = create(agent.AgentRequest_RunCommitSchema, { run: runId, commit });
    this.#done({ case: "commit", value });
  }

  claim(runId: string): void {
    this.#done({ case: "claim", value: runId });
  }

  replayEnded(runId: string, end: agent.ReplayEnd): void {
    const value = create(agent.AgentRequest_ReplayEndedSchema, { run: runId, end });
    this.#done({ case: "replayEnded", value });
  }

  wake(): void {
    this.#done({ case: "wake", value: {} });
  }

  wakeWorkflow(workflow: string): void {
    this.#done({ case: "wakeWorkflow", value: workflow });
  }

  shutdown(): void {
    this.#done({ case: "shutdown", value: {} });
  }

  drain(until: layout.Time): void {
    this.#done({ case: "drain", value: until });
  }

  /** The lease a start of this process creates the run's head with, when the agent takes the run
   * at once. */
  reserve(
    runId: string,
    workflow: string,
    version: number | undefined,
    now: layout.Time,
  ): layout.Lease | undefined {
    const value = create(agent.AgentRequest_ReserveSchema, {
      run: runId,
      workflow,
      now,
      ...(version === undefined ? {} : { version }),
    });
    const request = create(agent.AgentRequestSchema, { request: { case: "reserve", value } });
    return this.expect(request, "reserved").lease;
  }

  started(runId: string, head: Uint8Array, etag: string): void {
    const value = create(agent.AgentRequest_StartedSchema, { run: runId, head, etag });
    this.#done({ case: "started", value });
  }

  unreserve(runId: string): void {
    this.#done({ case: "unreserve", value: runId });
  }
}

/** The plan machine of one client action. */
export class PlanMachine extends Machine<plan.PlanRequest, plan.PlanResponse> {
  constructor(core: Core, input: plan.PlanInput) {
    const data = toBinary(plan.PlanInputSchema, input);
    super(core, Kind.PLAN, data, plan.PlanRequestSchema, plan.PlanResponseSchema);
  }

  next(): plan.PlanStep {
    return this.expect(
      create(plan.PlanRequestSchema, { request: { case: "next", value: {} } }),
      "step",
    );
  }

  feed(result: boundary.OpResult): void {
    const request = create(plan.PlanRequestSchema, { request: { case: "feed", value: result } });
    this.expect(request, "done");
  }
}
