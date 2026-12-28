# Guestbox

Runs a script that its program did not write, in JavaScript, Python, Luau or a shell, inside WebAssembly, within a memory and a processor time. It is meant for an agent's tools, a rule a customer edits, a plugin, or a workflow kept as text.

A script is a machine of turns. It computes until it waits, and gives the calls it made. The program answers one, and the script goes on. Between two turns nothing of it runs, so the program may keep it, drop it, or replay it later with the same answers.

```rust
let guest = Guest::compile(&std::fs::read("guests/dist/javascript.wasm")?)?;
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
```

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
- **A prelude** of the embedder, in the script's language, gives scripts another object than `host`. `guestbox-prepare --prelude` bakes it in.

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

`End` says how a script ended: `Done` with its value, `Failed` with the class, the message and the line of its error, or `Stopped` with the bound it passed. A script cannot catch a bound. Processor time counts from one answer to the next, and `answer_within` answers a call without giving new time.

Threads of the program run any number of scripts at once. A turn runs on the thread that asks for it, on a stack of its own, and never waits.

## Its limits

- **One process.** WebAssembly keeps a script in its own memory, and a flaw of the engine, wasmtime, would still reach the program. Code of real enemies runs in a program of its own, itself in a virtual machine or gVisor.
- **A prelude hides nothing.** A script can find the bare calls behind it, most easily in Python. The embedder refuses there what a script must not do.
- **The bound on the time is a turn's.** An embedder that answers at once a thousand turns gives a script a thousand times that bound on its thread.
- **A number crosses as JSON.** A whole number past 2^53 may lose its last digits, in Python too.
- **The shell's own limits.** It has no `git`, and its `curl` passes over a flag it does not know. What a command writes is in `printed` once the command ends where its output is redirected or piped, so a bound that ends it before takes that along. Its `yes` stops at 10,000 lines, and `$RANDOM` gives the same series to every script where the embedder gives no chance.

## Substantial

`substantial/` is the first embedder: workflows of [Substantial](../README.md) written as scripts, with its verbs, history and replays. `substantial/preludes/` gives each language the verbs under the names of its host, and a script of its Luau runner goes on unchanged.

```python
import asyncio
import json

async def main(c, input):
    async with c.saga():
        room = await c.book_room(input["city"])
        paid = await c.charge(input["card"], room["price"])
    async with asyncio.timeout(days(2)):
        await c.receive("arrived")
    report = await c.sh("jq -r .name | sed 's/^/Guest: /'", {"stdin": json.dumps(paid)})
    return report["stdout"]
```

`book_room`, `charge` and `sh` are steps of the embedder's `Kit`, the last one a shell in a sandbox of its own. The timeout of `asyncio` is a durable timer.

`Kit::definitions` writes the types of all a script finds, the steps and the functions of the kit among them, for its editor: a `.d.ts`, a `__builtins__.pyi` or a `.d.luau`. `Kit::signature` gives a step its own type.

```js
export default /** @type {Workflow<{ city: string }>} */ (async (c, input) => {
  const room = await c.book_room(input.city);
  await c.sleep(days(1));
});
```

```python
async def main(c: Context, input: dict[str, str]):
    room = await c.book_room(input["city"])
```

An embedder compiles a script of TypeScript to JavaScript before it gives it.

## Working on it

```sh
guests/build.sh                                  # the guests, from their sources: guests/README.md
substantial/prepare.sh                           # the same with Substantial's preludes
cargo test --workspace --features compile
cargo run --release --features compile --example cost
cargo run --release --features compile --example held
cargo run --release -p guestbox-substantial --example replays
```

The laws are in [docs/decisions](docs/decisions/promises.md), and `AGENTS.md` says how to change them.
