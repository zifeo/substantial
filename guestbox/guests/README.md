# The guests

One folder per language, each a `build.sh`, the sources it needs by digest (`sources`), its C or C++ entry and its prelude. `./build.sh <language>...` builds each into its crate of [`engines`](../engines) and compares it with `SHA256SUMS`. Git holds those of JavaScript and Luau. `luau-types` is no guest but the type checker of Luau, built the same way, as `types.wasm` of the crate of its engine.

## The contract

A guest is a WebAssembly module, no component. It exports:

| Export | |
| --- | --- |
| `memory` | |
| `guest_alloc(n) -> at`, `guest_free(at, n)` | For the texts that cross |
| `guest_start(at, n) -> u64`, `guest_answer(at, n) -> u64` | One turn: a JSON text in, a JSON text out, given as `at << 32 | n` and freed by the host |
| `guest_again(at, n) -> u64` | One turn too, for a script that ended with its value: its function, called with another input |
| `guest_watch() -> u64`, `guest_line() -> u32` | May be left out. A word, as `at << 32 \| value`, that the host writes once a script is out of time, for the guest to trap at the script's next line; and the line where a script that trapped was, 0 for none |
| `guest_panic() -> u64` | What the guest said before it trapped, never freed |
| `guest_prelude(at, n)` | May be left out. Loads the source of an embedder's prelude, before any script, in the place of one before |
| `wizer-initialize()` | Starts the engine, once, as the guest is prepared |

A type checker exports `memory`, `guest_alloc`, `guest_free`, `guest_panic` and `wizer-initialize` as a guest does, and `guest_types(at, n) -> u64` in the place of the turns.

Between two calls of an export, a guest keeps its state in its memory alone: the host gives each script the memory that a prelude left.

It imports `guestbox.function(at, n) -> u64`, a function of the embedder that answers at once, and what its C library asks of `wasi_snapshot_preview1`. The host serves the clock, the chance and an empty environment there, takes what the script prints from `fd_write` on the standard output, as soon as it is printed, and refuses the rest with an error number.

What crosses:

```jsonc
// guest_start
{ "name": "flow.py", "source": "...", "input": {}, "calls": ["fetch"], "functions": ["hash"],
  "variables": { "REGION": "eu" },
  "modules": { "attr.__init__": "...", "attr.converters": "..." } }   // `variables` and `modules` may be left out
// With `"check": true`, it loads the script, compiles its modules and calls nothing.
// guest_answer
{ "id": 0, "result": { "Ok": 1 } }
{ "id": 0, "result": { "Err": { "kind": "Timeout", "message": "...", "details": {} } } }   // `details` may be left out
// guest_again
{ "input": {} }
// what all three give
{
  "calls": [{ "id": 0, "name": "fetch", "args": ["https://..."], "line": 3 }],
  "dropped": [],     // ids of calls the script cancelled
  "end": null        // or { "Done": value }, or
                     // { "Failed": { "call": 0, "error": { "kind": "...", "message": "...", "line": 3 } } }
}
// guest_types
{ "name": "flow", "source": "...", "modules": { "prices": "..." }, "definitions": "declare ...",
  "entry": "(host: Host, input: any) -> ...any" }   // or null
{ "mistakes": [{ "module": "flow", "line": 1, "column": 8, "message": "..." }] }
{ "definitions": [{ "module": "definitions", "line": 1, "column": 1, "message": "..." }] }   // they do not load
// guestbox.function takes { "name": "hash", "args": [...] } and gives a `result` as above
```

- Ids count from 0, in the order the script made its calls, and go on from one call of its function to the next.
- The `line` of a call is the script's own that makes it, or `null`.
- `end.Failed.call` is the id of the call whose failure left the script uncaught, else `null`. `line` is a line of the script, or `null`.
- A key may be left out where its value is `[]` or `null`.
- Bytes are `{ "base64": ".." }`.
- The call `sleep` takes the seconds, and its answer is not read. In a shell it is a command as the others.
- The call `http` takes `{ "method", "url", "headers": [["name", "value"]], "body" }` and is answered with `{ "status", "headers": { "name": "value" }, "body" }`, a body a text, bytes or `null`. A redirect is answered as it is: the client of the language follows it.
- `modules` gives further sources by the name a script imports them under. In Python a name is dotted, a package's own source is under `<package>.__init__`, and a package without one is empty. A name of Python's own library is refused.

## The script and the prelude

A script defines its entry: `export default (host, input)` in JavaScript, `async def main(host, input)` in Python, and `return function(host, input)` in Luau. `host` has the embedder's calls and functions as methods. An embedder's prelude is a function of that `host` giving what the script gets in its place, in the same form: `export default (host, tools) => ...`, `def prelude(host, tools)`, `return function(host, tools)`. `tools` has two functions. `at_rest(f)` (`atRest` in JavaScript) calls `f` each time the script has nothing left to do before its turn is given, and lets it go on when `f` returns true. `fail(e)` ends the script with the error `e`. The prelude is called once, as the script starts: a script called again gets the same object. Luau has two things more, as it has no task of its own and no other way to a global by its name: `tools.beside(f)` runs `f` beside the script, which ends without waiting for it, and `_G`, which the script does not find, holds the globals.

## The type checker

`luau-types/cases` holds scripts, right and wrong, each with what Luau's checker says of it when it is built for the machine, in `expected`. After `build.sh`, `luau-types/native.sh dist/sources` builds that one from the same release and compares. `RECORD=1` writes them there instead, for a new case or a new release.
