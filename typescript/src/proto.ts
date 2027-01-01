// Short names for the code generated from proto/substantial, and the JSON values of the code.
import { create } from "@bufbuild/protobuf";
import canonicalize from "canonicalize";
import {
  type Failure,
  InvalidArgument,
  makeFailure,
  messageOf,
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
function strict(root: unknown, shared: boolean, canonical = false): unknown {
  // Read each property once. A getter may return something else on a second read.
  const copies = new Map<object, Record<string, unknown>>();
  function checkText(text: string): void {
    // § one z6zyx22ss.g@mem5c, aaev3rs1q.a@480q3
    if (!text.isWellFormed()) throw new TypeError("a text holds half of a surrogate pair");
  }
  function checked(value: unknown): unknown {
    // § one z6zyx22ss@q9z2t, aaev3rs1q.a@fj094
    if (typeof value === "number" && !Number.isFinite(value)) {
      throw new TypeError(`${value} is not a JSON number`);
    }
    // § one aaev3rs1q.e@fjqbe, z6zyx22ss.f@znhxj
    if (shared && typeof value === "number" && writtenPastSafe(value)) {
      throw new TypeError(
        `${value} is written as an integer past 2^53 - 1, which Python and Rust may refuse: give it as a string`,
      );
    }
    // § z6zyx22ss.b@8d6s0
    if (value === undefined) throw new TypeError("undefined is not JSON");
    // § one aaev3rs1q.a@ppq0v
    if (typeof value === "function" || typeof value === "symbol" || typeof value === "bigint") {
      throw new TypeError(`a ${typeof value} is not JSON`);
    }
    if (typeof value === "string") checkText(value);
    if (typeof value === "object" && value !== null) {
      if (JSON.isRawJSON(value)) {
        // A raw primitive keeps its spelling except in canonical inputs. Even a number
        // normally written with an exponent can be a bare integer in the raw text.
        // Parsing can join an escape to a lone surrogate which UTF-8 encoding would replace.
        // § one z6zyx22ss.g@3hjrh, aaev3rs1q.a@m0ep9
        checkText(value.rawJSON);
        const primitive = checked(JSON.parse(value.rawJSON));
        // § one aaev3rs1q.a@kr5ax, z6zyx22ss.f@brkr9
        if (
          shared &&
          typeof primitive === "number" &&
          !Number.isSafeInteger(primitive) &&
          /^-?\d+$/.test(value.rawJSON)
        ) {
          throw new TypeError("a raw integer past 2^53 - 1 must be given as a string");
        }
        return canonical ? primitive : value;
      }
      if (!plain(value)) {
        throw new TypeError(`a ${value.constructor?.name ?? "object"} is not a plain JSON object`);
      }
      const known = copies.get(value);
      if (known !== undefined) return known;
      // No inherited setters or toJSON, even for a key spelled __proto__.
      const copy = Array.isArray(value) ? Object.setPrototypeOf([], null) : Object.create(null);
      copies.set(value, copy);
      return copy;
    }
    return value;
  }
  const result = checked(root);
  // A Map also visits the children added as we go. JSON.stringify refuses cycles.
  // § one z6zyx22ss.b@df52z, aaev3rs1q.a@51kzt
  for (const [source, copy] of copies) {
    const keys = Reflect.ownKeys(source);
    if (Array.isArray(source)) {
      // JSON visits even non-enumerable indices, and turns a missing one into null.
      const length = source.length;
      for (let i = 0; i < length; i++) {
        if (!Object.hasOwn(source, i))
          throw new TypeError(`the hole at ${i} of a sparse array is not JSON`);
        copy[i] = checked(source[i]);
      }
    }
    for (const key of keys) {
      if (typeof key === "symbol") throw new TypeError("a symbol is not JSON");
      if (Object.hasOwn(copy, key)) continue;
      checkText(key);
      // JSON never reads a hidden field, except a toJSON hook. Check hidden data
      // without invoking getters that could rewrite children still in the queue.
      const field = Object.getOwnPropertyDescriptor(source, key);
      if (!field) throw new TypeError("undefined is not JSON");
      if (field.enumerable) copy[key] = checked(Reflect.get(source, key));
      else if (Object.hasOwn(field, "value")) checked(field.value);
      else if (key === "toJSON") throw new TypeError("a hidden toJSON accessor is not JSON");
    }
  }
  return result;
}

// From 1e21 on, a number is written with an exponent, which every host reads as a double.
function writtenPastSafe(value: number): boolean {
  return Math.abs(value) > Number.MAX_SAFE_INTEGER && Math.abs(value) < 1e21;
}

/** The JSON text of a value of the code; `undefined` is `null`, as a function without result. */
export function jsonText(value: unknown, shared = false): string {
  const whole = strict(value === undefined ? null : value, shared);
  // § one e1dc4dar4@cbxas
  return JSON.stringify(whole);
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
  // § one z6zyx22ss.c@s63xn
  try {
    json = encoder.encode(jsonText(value, shared));
  } catch (e) {
    throw new InvalidArgument(`${what} is not JSON: ${messageOf(e)}`);
  }
  return capped(json, what);
}

/** The JSON bytes of a message, which a run of any host may read. */
export function encodeMessage(value: unknown): Uint8Array {
  return encodeJson(value, "the message", true);
}

/** As `encodeMessage`, canonical (RFC 8785): keys sorted, numbers as ECMAScript prints them. */
export function encodeCanonical(value: unknown, what: string): Uint8Array {
  let json: Uint8Array;
  try {
    // Keep the checked copy free of inherited toJSON hooks through canonicalization.
    // § one aaev3rs1q@fqdy7, e1dc4dar4.a@dm4s6
    json = encoder.encode(canonicalize(strict(value === undefined ? null : value, true, true)));
  } catch (e) {
    // § one z6zyx22ss.c@n0c91, aaev3rs1q.a@6dx62
    throw new InvalidArgument(`${what} is not JSON: ${messageOf(e)}`);
  }
  // § one h8wg39cct.c@tq8ez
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
