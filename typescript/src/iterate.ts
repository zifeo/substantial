// Loops and compression (I-12): in TypeScript only the loop's state crosses a compression.
import { ContinuedAsNew, InvalidArgument, messageOf, NotCompressible } from "./errors.ts";
import { capped, decodeValue, jsonText, jsonValue } from "./proto.ts";
import { makeCall, type Shared } from "./scheduler.ts";

const encoder = new TextEncoder();

function shouldContinueAsNew(shared: Shared, highest: boolean): boolean {
  const call = makeCall({ case: "shouldContinueAsNew", value: { highest } });
  const value = decodeValue(shared.expect(call, "value"));
  if (typeof value !== "boolean") throw shared.protocol(`shouldContinueAsNew answered ${value}`);
  return value;
}

// A class instance is its own fields; anything else but an object goes as is, for the core to
// refuse.
function fields(state: unknown): unknown {
  const object = typeof state === "object" && state !== null && !Array.isArray(state);
  return object ? { ...state } : state;
}

function encodeState(state: unknown, error: (cause: string) => Error): Uint8Array {
  // § hy3f1z5jj.c@arzcr
  let json: Uint8Array;
  try {
    json = encoder.encode(jsonText(fields(state)));
  } catch (e) {
    throw error(messageOf(e));
  }
  // § end hy3f1z5jj.c
  // § h8wg39cct.c@jmvrr
  return capped(json, "the state of iterate");
}

/** Makes `target` hold the fields of `source` alone: a continued loop starts from the carried
 * state, never merged with the one the code rebuilt. */
// § hy3f1z5jj@sy5hn
function replaceFields(target: object, source: object): void {
  for (const key of Object.keys(target)) {
    // Only those the source lacks: a sealed state keeps its keys and stays writable.
    if (!Object.hasOwn(source, key)) delete target[key as keyof typeof target];
  }
  Object.assign(target, source);
}

/** The chain's input, which each run of a loop starts with. */
function chainInput(shared: Shared): Uint8Array {
  // § hy3f1z5jj.b@nsrwq
  const input = shared.start.input;
  return input?.kind.case === "json" ? input.kind.value : encoder.encode("{}");
}

/** `for await (const s of c.iterate(init))`: `init` itself at each iteration, its fields
 * replaced by those a previous run of the chain carried, if any. */
export class Iteration<S extends object> implements AsyncIterableIterator<S> {
  readonly #shared: Shared;
  readonly #state: S;
  readonly #upgrade: boolean;
  #started = false;

  constructor(shared: Shared, init: S, upgrade: boolean) {
    this.#shared = shared;
    this.#state = init;
    this.#upgrade = upgrade;
  }

  [Symbol.asyncIterator](): this {
    return this;
  }

  async next(): Promise<IteratorResult<S>> {
    const shared = this.#shared;
    if (!this.#started) {
      this.#started = true;
      const initial = encodeState(
        this.#state,
        (cause) => new InvalidArgument(`the state of iterate is not JSON: ${cause}`),
      );
      const value = shared.expect(
        makeCall({ case: "iterate", value: jsonValue(initial) }),
        "value",
      );
      const carried = decodeValue(value);
      if (typeof carried !== "object" || carried === null || Array.isArray(carried)) {
        throw shared.protocol(`iterate answered ${JSON.stringify(carried)}`);
      }
      replaceFields(this.#state, carried);
      return { value: this.#state, done: false };
    }
    // § hy3f1z5jj@xvp6w
    if (shouldContinueAsNew(shared, this.#upgrade)) {
      // § hy3f1z5jj.c@mayw9
      const state = encodeState(
        this.#state,
        (cause) => new NotCompressible(`the state of iterate does not serialize to JSON: ${cause}`),
      );
      // § one hy3f1z5jj.b@xfsaa
      throw new ContinuedAsNew(undefined, undefined, chainInput(shared), state, this.#upgrade);
    }
    return { value: this.#state, done: false };
  }
}
