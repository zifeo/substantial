// node --test guests/luau-types/test.mjs, with GUEST the path of the module, prepared or as the build gives it.
import assert from "node:assert/strict";
import { test } from "node:test";
import { instance, load } from "../luau/drive.mjs";

const guest = load(process.env.GUEST);
const definitions = "export type Host = { charge: (self: Host, order: string) -> string }";
const check = (source, more) => instance(guest).types({ name: "flow", source, modules: {}, definitions, entry: null, ...more });
const said = (source, more) => check(source, more).mistakes.map((m) => `${m.module}:${m.line}:${m.column}: ${m.message}`);
const wrong = "return function(host, input) return host:chrage(input) end";

test("a script does not choose how it is checked", () => {
  const source = "--!nocheck\nlocal n: number = 'a'\nreturn n";
  // § one akh9wxdm1.c@2x14n
  assert.deepEqual(said(source), ["flow:2:19: Expected this to be 'number', but got 'string'"]);
});

test("a script without types is checked by the type of its entry", () => {
  assert.deepEqual(said(wrong), []);
  const entry = "(host: Host, input: any) -> ...any";
  // § one akh9wxdm1.d@f6qpt
  assert.deepEqual(said(wrong, { entry }), ["flow:1:37: Key 'chrage' not found in table 'Host'"]);
});

test("definitions that do not load are told apart", () => {
  assert.equal(check("return 1", { definitions: "declare x: Missing" }).definitions[0].module, "definitions");
  assert.equal(check("return 1", { entry: "(host: Hots) -> any" }).definitions[0].module, "entry");
});
