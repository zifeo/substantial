// Short names for the code generated from proto/substantial, and the JSON values of the code.
import { create } from "@bufbuild/protobuf";
import canonicalize from "canonicalize";
import {
  type Failure,
  InvalidArgument,
  makeFailure,
  ProtocolError,
  ValueTooLarge,
} from "./errors.ts";
import {
  type Failure as LayoutFailure,
  type Time,
  TimeSchema,
  type Value,
  ValueSchema,
} from "./gen/substantial/layout/v1/layout_pb.ts";

export * as agent from "./gen/substantial/boundary/v1/agent_pb.ts";
export * as boundary from "./gen/substantial/boundary/v1/boundary_pb.ts";
export * as plan from "./gen/substantial/boundary/v1/plan_pb.ts";
export * as run from "./gen/substantial/boundary/v1/run_pb.ts";
export * as layout from "./gen/substantial/layout/v1/layout_pb.ts";

export function time(ms: number): Time {
  return create(TimeSchema, { ms: BigInt(ms) });
}

export function now(): Time {
  return time(Date.now());
}

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

function plain(value: object): boolean {
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === Array.prototype || proto === null;
}

// JSON.stringify would turn NaN into null, a Map into {} and a Date into a string through its
// toJSON, drop undefined in an object and write a hole of a sparse array as null: values are
// checked whole first, and refused instead. So is, in a `shared` value, one given to a run of any
// host, a number written as an integer that a Python or Rust run may refuse to write again.
function strict(root: unknown, shared: boolean): void {
  const seen = new Set<object>();
  const stack: unknown[] = [root];
  while (stack.length > 0) {
    const value = stack.pop();
    // § one z6zyx22ss@gb17q, aaev3rs1q.a@6vdkv
    if (typeof value === "number" && !Number.isFinite(value)) {
      throw new TypeError(`${value} is not a JSON number`);
    }
    // § one aaev3rs1q.e@pejrd, z6zyx22ss.f@8s2a1
    if (shared && typeof value === "number" && writtenPastSafe(value)) {
      throw new TypeError(
        `${value} is written as an integer past 2^53 - 1, which Python and Rust may refuse: give it as a string`,
      );
    }
    // § z6zyx22ss.b@3k1yf
    if (value === undefined) throw new TypeError("undefined is not JSON");
    if (typeof value === "function" || typeof value === "symbol" || typeof value === "bigint") {
      throw new TypeError(`a ${typeof value} is not JSON`);
    }
    if (typeof value === "object" && value !== null) {
      if (!plain(value)) {
        throw new TypeError(`a ${value.constructor?.name ?? "object"} is not a plain JSON object`);
      }
      // A cycle is left to JSON.stringify, which refuses it.
      if (seen.has(value)) continue;
      seen.add(value);
      if (Array.isArray(value)) {
        for (let i = 0; i < value.length; i++) {
          if (!(i in value)) throw new TypeError(`the hole at ${i} of a sparse array is not JSON`);
        }
      }
      stack.push(...Object.values(value));
    }
    // § end z6zyx22ss.b
  }
}

// From 1e21 on, a number is written with an exponent, which every host reads as a double.
function writtenPastSafe(value: number): boolean {
  return Math.abs(value) > Number.MAX_SAFE_INTEGER && Math.abs(value) < 1e21;
}

// JSON.stringify escapes half of a surrogate pair, which no UTF-8 reader takes back. The backslashes
// before are counted: a text that spells such an escape is whole.
const HALF_PAIR = /(?<!\\)(?:\\\\)*\\ud[89a-f]/;

/** The JSON text of a value of the code; `undefined` is `null`, as a function without result. */
export function jsonText(value: unknown, shared = false): string {
  const whole = value === undefined ? null : value;
  strict(whole, shared);
  // § one e1dc4dar4@y61q4
  const text = JSON.stringify(whole);
  // § z6zyx22ss.g@p040v
  if (HALF_PAIR.test(text)) throw new TypeError("a text holds half of a surrogate pair");
  // § end z6zyx22ss.g
  return text;
}

// Far larger values trap the core, which then fails every run of its worker (D1).
// § one h8wg39cct@9n0fx
export const MAX_VALUE = 64 * 1024 * 1024;

/** `json` itself, or `ValueTooLarge` naming `what`. */
export function capped(json: Uint8Array, what: string): Uint8Array {
  // § h8wg39cct@ss3y6
  if (json.length > MAX_VALUE) {
    throw new ValueTooLarge(
      `${what} is ${json.length} bytes of JSON, over the limit of ${MAX_VALUE} bytes`,
    );
  }
  return json;
}

/** The JSON bytes of a value of the code, or `InvalidArgument` or `ValueTooLarge` naming
 * `what`. */
export function encodeJson(value: unknown, what: string, shared = false): Uint8Array {
  // § h8wg39cct.c@gmycy
  let json: Uint8Array;
  // § one z6zyx22ss.c@06ngp
  try {
    json = encoder.encode(jsonText(value, shared));
  } catch (e) {
    throw new InvalidArgument(`${what} is not JSON: ${e instanceof Error ? e.message : e}`);
  }
  return capped(json, what);
}

/** The JSON bytes of a message, which a run of any host may read. */
export function encodeMessage(value: unknown): Uint8Array {
  return encodeJson(value, "the message", true);
}

/** As `encodeMessage`, canonical (RFC 8785): keys sorted, numbers as ECMAScript prints them. */
export function encodeCanonical(value: unknown, what: string): Uint8Array {
  // § aaev3rs1q.a@ea1pp
  let json: Uint8Array;
  try {
    // The strict text first: canonicalize alone would turn a Map into {}.
    // § one aaev3rs1q@dgsnc
    json = encoder.encode(canonicalize(JSON.parse(jsonText(value, true))));
  } catch (e) {
    throw new InvalidArgument(`${what} is not JSON: ${e instanceof Error ? e.message : e}`);
  }
  return capped(json, what);
}

export function jsonValue(json: Uint8Array): Value {
  return create(ValueSchema, { kind: { case: "json", value: json } });
}

/** A value of the code as recorded; `null` when absent. */
export function decodeValue(value: Value | undefined): unknown {
  if (value === undefined || value.kind.case === undefined) {
    return null;
  }
  if (value.kind.case !== "json") {
    throw new ProtocolError(
      `values other than inline JSON are not supported yet: ${value.kind.case}`,
    );
  }
  return parseJson(value.kind.value);
}

/** A failure of the core, its details decoded. */
export function failureFrom(f: LayoutFailure): Failure {
  return makeFailure(f.type, f.message, f.retryable, decodeValue(f.details));
}

/** The value of JSON bytes in UTF-8. */
export function parseJson(json: Uint8Array): unknown {
  return JSON.parse(decoder.decode(json));
}
