# Guestbox

Run a script from a user, a project or an agent inside WebAssembly. Give it only the tools and files it needs. Each host can run all four prepared engines.

| Host | Shell · Bashkit | JavaScript · QuickJS-NG | Python · CPython | Luau | Execution limits |
| --- | :---: | :---: | :---: | :---: | --- |
| [Rust](#the-languages) | ✓ | ✓ | ✓ | ✓ | Wasmtime, CPU per turn |
| [Python](https://github.com/zifeo/substantial/blob/main/guestbox/python/README.md) | ✓ | ✓ | ✓ | ✓ | Same native host as Rust |
| [TypeScript on Node](https://github.com/zifeo/substantial/blob/main/guestbox/typescript/README.md) | ✓ | ✓ | ✓ | ✓ | Supervised Worker, optional sampled CPU, deadline and abort |
| [TypeScript in a browser](https://github.com/zifeo/substantial/blob/main/guestbox/typescript/README.md) | ✓ | ✓ | ✓ | ✓ | Web Worker, deadline and abort |

Every host limits guest linear memory and text. TypeScript's synchronous `start` needs an external supervisor to interrupt a script. Use `runInWorker` for isolated jobs. [Guestbox FS](https://github.com/zifeo/substantial/blob/main/guestbox/fs/README.md) shares files across engines. The TypeScript and Python SDKs are local development packages. See [its limits](#its-limits).

## What happens when the shell runs Python?

The shell image contains Bashkit. The host can register `python3`, `js` and `luau` independently by supplying the matching engine and a working copy. If a command is missing, the shell returns exit status `127`. A script can also return that status explicitly. Check `command -v python3` or inspect the shell result's `status`, even when the turn ended with `Done`.

```sh
cd /workspace
js -e 'fs("write", "value", "40")'
luau -e 'print(tonumber(fs("read", "value")) + 2)' > answer
python3 -c 'print(open("answer").read().strip())'
```

With the three commands registered this prints `42`. The shell passes arguments, stdin and its current directory to the host. The host runs a fresh guest, then returns its output and exit status to the shell. Only the working copy is shared. There is no automatic installation or search on the host's PATH.

## A script in turns

The Rust traits `Runtime` and `Session` expose the same turn protocol as `Guest` and `Running`. The built-in implementation is self-contained. An embedder can implement both traits in a separate crate and return `Err` from `start` if its backend cannot enforce a requested limit or capability. Each backend provides its own isolation and determinism guarantees.

A script runs in turns. It computes until it has to wait for a call, such as `fetch`, and hands its calls to the program. The program answers one, and the script goes on. Between two turns nothing of it runs, so the program may keep it, drop it, or replay it later with the same answers.

```rust
let guest = Guest::compile(guestbox::engines::JAVASCRIPT)?;
let script = Script {
    name: "sizes.js",
    source: "export default async (host, urls) => (await Promise.all(urls.map(host.fetch))).map((page) => page.length)",
    input: &json!(["https://example.com/a", "https://example.com/b"]),
    calls: &["fetch"],
    modules: Default::default(),
};
let limits = Limits { memory: 64 << 20, compute: Duration::from_millis(200), text: 1 << 20 };
let (mut running, mut turn) = guest.start(&script, limits, World::default())?;
let mut waiting = std::mem::take(&mut turn.calls);
while turn.end.is_none() {
    let call = waiting.remove(0);
    turn = running.answer(call.id, fetch(&call.args));
    waiting.append(&mut turn.calls);
}
let Some(End::Done(sizes)) = turn.end else { panic!("the script did not finish") };
```

`fetch` is a function of the program that gives a `Result<Value, Failure>`: the script itself reaches no network.

## A shared working copy

[Mount a tree](https://github.com/zifeo/substantial/blob/main/guestbox/fs/README.md) at `/workspace` and share edits between tools. Use the matching shell image from this tree. For a read-only review, expose a read-only view of the same revision.

## The languages

Each is a feature, and brings its engine, a crate of its own:

```sh
cargo add guestbox --features compile,javascript
cargo add serde_json
```

| Feature | Engine, in `guestbox::engines` | Crate |
| --- | --- | --- |
| `javascript` | `JAVASCRIPT` | `guestbox-javascript` |
| `luau` | `LUAU` | `guestbox-luau` |
| `luau-types` | `LUAU_TYPES`, which [checks types](#types) and runs nothing | `guestbox-luau` |
| `python` | `PYTHON` | `guestbox-python` |
| `shell` | `SHELL` | `guestbox-shell` |

`compile` adds the compiler that turns an engine into machine code. Leave it out of a program that loads engines [compiled before](#compiled-before).

Guestbox and its engines have the version of Substantial. The [releases](https://github.com/zifeo/substantial/releases) also hold the engines as files, `guestbox-<engine>-<version>.wasm`, for a host in another language: [the contract](https://github.com/zifeo/substantial/blob/main/guestbox/guests/README.md) says what they export and import.

## What a script finds

| | JavaScript | Python | Luau |
| --- | --- | --- | --- |
| Engine | QuickJS-NG | CPython | Luau |
| Entry | `export default async (host, input) => ..` | `async def main(host, input): ..` | `return function(host, input) .. end` |
| A call | `await host.fetch(url)` | `await host.fetch(url)` | `host:fetch(url)` |
| All, the first | `Promise.all`, `Promise.race` | `asyncio.gather`, `asyncio.wait`, `TaskGroup` | `host:all`, `host:race` |
| A failed call | `catch (e)`, `e.kind` | `except Failure as e`, `e.kind` | `pcall`, `e.kind` |
| Printed lines | `console.log` | `print` | `print` |
| A module of the embedder | `import x from "name"` | `import name` | `require("name")` |
| A variable of its environment | `process.env.REGION` | `os.environ["REGION"]` | `os.getenv("REGION")` |
| A request | `await fetch(url)` | `await fetch(url)`, from `guestbox` | `host:http({ .. })` |

The shell is [bashkit](https://github.com/everruns/bashkit), a bash with its own `sed`, `awk`, `jq`, `grep`, `find` and the rest, over files in memory. The embedder's calls are commands: `fetch https://example.com | jq .name`. It ends with `{ stdout, stderr, status }`.

JavaScript also has the names of the web that its authors take for granted: `URL`, `URLSearchParams`, `Headers`, `Response`, `TextEncoder`, `TextDecoder`, `atob`, `btoa`, and of `crypto` the random values and `subtle.digest`.

### Requests

A script makes requests where its embedder gives the call `http`: with `fetch` in JavaScript and Python, with `curl` and `wget` in a shell. Each is that call, `{ method, url, headers, body }`, which the embedder answers with `{ status, headers, body }` or refuses. A redirect is a call of its own, so no address goes unseen. Credentials stay with the embedder, which adds them to the request it makes.

The `fetch` of Python takes and gives what `httpx` does: `params`, `headers`, `json`, `data`, `content`, then `status_code`, `text`, `json()`, `raise_for_status()`.

### What crosses

- **Values** cross as JSON, and bytes as `{ "base64": ".." }`: a `Uint8Array`, the `bytes` of Python, a `buffer` of Luau, what a shell writes that is no text.
- **The environment** is what `World::variable` gives. It is for configuration: a script can send whatever it reads, so a secret stays with the embedder.
- **The printed lines** come in `Turn::printed`, also when a bound ends the script. A shell's are what it writes to both outputs.
- **A wait**, `setTimeout`, `asyncio.sleep` or `sleep`, is the call `sleep`. Without it, a wait is an error that says so.

- **The time and the chance** are the ones `World` gives. Without them, reading the clock or a random number is an error that says so.
- **Functions** of `World::function` answer at once, in the middle of a turn.
- **A prelude** of the embedder, in the script's language, gives scripts another object than `host`: `Guest::with_prelude` loads it once, and every script starts from there.
- **A check**, `Guest::check`, loads a script and calls nothing: it says what is wrong with one before its first use.

## Types

`Checker` reads a script and the modules it imports, and says each mistake in their types before anything runs: a call by a wrong name, a missing argument, a field that is not there. It suits a script that an agent just wrote, handed back with its mistakes. Luau has one, Luau's own:

```rust
let checker = Checker::compile(guestbox::engines::LUAU_TYPES)?;
let mistakes = checker.check(
    &Typed {
        name: "sizes.luau",
        source: "return function(host, url) return #host:fetsh(url) end",
        modules: Default::default(),
        definitions: "export type Host = { fetch: (self: Host, url: string) -> string }",
        entry: Some("(host: Host, input: any) -> ...any"),
    },
    limits,
)?;
assert_eq!(mistakes[0].to_string(), "sizes.luau:1:36: Key 'fetsh' not found in table 'Host'");
```

`definitions` is a `.d.luau`, as an editor reads. `entry` is the type of what the script returns: by it, a script that names no types is checked too. The check is strict whatever the script's comments ask. It has the bounds of a script, and one that passes them is `Error::Stopped`, never an empty list.

## Kept or started anew

The embedder chooses, call by call, and the script is the same. `Guest::start` starts it anew, from its prepared memory. `Running::again` calls the function of one that ended, which finds its globals as it left them:

```rust
let turn = match kept.as_mut().and_then(|running| running.again(&input)) {
    Some(turn) => turn,
    None => {
        let (running, turn) = guest.start(&script, limits, World::default())?;
        kept = Some(running);
        turn
    }
};
```

- **Anew** suits functions of many customers: nothing passes from one request to another.
- **Kept** saves most of the start and pays for it in memory, for one customer or one agent. Its requests share their globals: a cache, a table once parsed, the files and the variables of a shell.

`again` gives `None` for a script that an error or a bound ended, whose globals may be half changed. What a call left unanswered is given up before the next one.

A workflow of Substantial has the same choice in its `linger`: while it lasts, a run that waits goes on where it was, with no replay.

## Compiled before

`Guest::precompile` compiles a guest for the machine it runs on, and `Guest::open` loads it at once. `Guest::precompile_for` compiles for another, which a build does for the machines it deploys to:

```rust
let code = Guest::precompile_for(&wasm, "x86_64-unknown-linux-gnu", Some("x86-64-v2"))?;
```

The last argument is the least processor that will run it. `Guest::open` refuses the file on a lesser one. The feature `cross` adds the architectures other than the build's own.

## The bounds

`End` says how a script ended: `Done` with its value, `Failed` with the class, the message and the line of its error, or `Stopped` with the bound it passed, and its line where the engine tells it, as Luau does. A script cannot catch a bound. Processor time counts from one answer to the next, and `answer_within` answers a call without giving new time.

Threads of the program run any number of scripts at once. A turn runs on the thread that asks for it, on a stack of its own, and never waits.

## Its limits

- **Process isolation.** The engine runs in the host process. WebAssembly bounds guest memory. A vulnerability in the runtime could still affect the host. For untrusted workloads, isolate the worker at the operating system or virtual machine level.
- **A prelude hides nothing.** A script can find the bare calls behind it, most easily in Python. The embedder refuses there what a script must not do.
- **The bound on the time is a turn's.** An embedder that answers at once a thousand turns gives a script a thousand times that bound on its thread.
- **A number crosses as JSON.** A whole number past 2^53 may lose its last digits, in Python too.
- **The shell's own limits.** It has no `git`, and its `curl` passes over a flag it does not know. What a command writes is in `printed` once the command ends where its output is redirected or piped, so a bound that ends it before takes that along. Its `yes` stops at 10,000 lines, and `$RANDOM` gives the same series to every script where the embedder gives no chance.

## Substantial

[Substantial](https://github.com/zifeo/substantial/blob/main/README.md) is the first embedder: its script runners are workflows with its verbs, history and replays. Its preludes, in [`rust/src/script/preludes`](https://github.com/zifeo/substantial/tree/main/rust/src/script/preludes), give each language the verbs under the names of its host.

```python
import asyncio


async def main(c, input):
    async with c.saga():
        room = await c.book_room(input["city"])
        paid = await c.charge(input["card"], room["price"])
    async with asyncio.timeout(days(2)):
        await c.receive("arrived")
    return room
```

`book_room` and `charge` are steps of the embedder's, and the timeout of `asyncio` is a durable timer.

## Working on it

```sh
guests/build.sh                                  # the engines, from their sources: guests/README.md
cargo test --features cross
cargo run --release --features compile --example cost
cargo run --release --features compile --example held
```

The `LICENSES.md` of each engine, in [`engines`](https://github.com/zifeo/substantial/tree/main/guestbox/engines), carries the notices of what it holds: another source, or another crate in the shell's lockfile, changes it. The laws are in [docs/decisions](https://github.com/zifeo/substantial/blob/main/guestbox/docs/decisions/promises.md), and `AGENTS.md` says how to change them.
