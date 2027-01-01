<a name="top"></a>

# Substantial

**Embeddable durable orchestration for Rust, Python and TypeScript.**

## Why

On Friday, CI builds and tests a container image. On Monday, a reviewer approves it. The CI job is gone and the branch has moved on. Which image do you deploy?

With Substantial, you write the whole release as one async function. On Friday, the worker records the image digest and exits. On Monday, the approval webhook starts a new process. It resumes the same run, checks that the approval matches and deploys **the image that passed on Friday**.

The run ID ties the build, approval and deployment together in one [history](#live-runs-history-and-retry). Your application supplies the code and the storage. Substantial handles retries, timers and the handoff between processes. There's no orchestration server to run.

## Try a restart

Try the same release in **Rust**, **Python**, **TypeScript** or **Luau**. Each example uses its own SQLite file. The two steps print what a build service and a deployment service would do.

Here is the entire workflow in Luau. The Rust worker supplies `build` and `deploy`. With a native SDK, the steps and workflow live in the same program.

```lua
return function(c, input)
  local image = c:build(input.commit)
  while c:receive("approved") ~= image do end
  c:deploy(image)
end
```

Choose a language, follow its setup instructions and run the example four times from the same directory. Each invocation starts a new process.

<details>
<summary>Rust</summary>

Use Rust 1.98 or later.

```sh
cargo new release-rust
cd release-rust
cargo add substantial --no-default-features --features sqlite
cargo add tokio --features macros,rt-multi-thread
cargo add anyhow
cargo add serde --features derive
```

Replace `src/main.rs` with the following program.

```rust
use substantial as s;

#[s::step]
async fn build(commit: &str) -> anyhow::Result<String> {
    println!("Building {commit}");
    Ok(format!("image-{commit}"))
}

#[s::step]
async fn deploy(image: &str) -> anyhow::Result<()> {
    println!("Deploying {image}");
    Ok(())
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Release { commit: String }

#[s::workflow]
async fn release(c: s::Context, input: Release) -> s::Result<()> {
    let image = build(&input.commit).await?;
    while c.receive::<String>("approved").await? != image {}
    deploy(&image).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let sub = s::Substantial::create("sqlite:release-rust.db").await?;
    let input = Release { commit: "a42".into() };
    let run = sub.start(release, input).id("release-a42").await?;
    if let Some(image) = std::env::args().nth(1) {
        match run.send("approved", &image).id(&format!("approval-{image}")).await {
            Ok(()) | Err(s::Error::RunEnded { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    sub.worker(release).preset(s::Preset::Script).settle().await?;
    println!("{:?}", run.status().await?);
    Ok(())
}
```

```sh
cargo run
cargo run -- image-b17
cargo run -- image-a42
cargo run -- image-a42
```

</details>

<details>
<summary>Python</summary>

Use Python 3.12 or later. Run `pip install substantial` and save this as `release.py`.

```python
import asyncio
import sys
import substantial as s

@s.step
async def build(commit: str) -> str:
    print("Building", commit)
    return f"image-{commit}"

@s.step
async def deploy(image: str) -> None:
    print("Deploying", image)

@s.workflow
async def release(c: s.Context, commit: str) -> None:
    image = await build(commit)
    while await c.receive("approved") != image:
        pass
    await deploy(image)

async def main():
    async with s.Substantial.create("sqlite:releases.db") as sub:
        run = await sub.start(release, {"commit": "a42"}, id="release-a42")
        if len(sys.argv) == 2:
            try:
                await run.send("approved", sys.argv[1], id=f"approval-{sys.argv[1]}")
            except s.RunEnded:
                pass  # A webhook can arrive again after deployment.
        await sub.worker([release], preset="script").settle()
        print(await run.status())

asyncio.run(main())
```

Run these commands in the same directory. Each starts a new process and exits.

```sh
python release.py            # Building a42, then suspended
python release.py image-b17  # suspended, the approval is for another image
python release.py image-a42  # Deploying image-a42, then completed
python release.py image-a42  # completed, even if the webhook is delivered twice
```

</details>

<details>
<summary>TypeScript on Node.js</summary>

Use Node.js 24 or later in an empty directory.

```sh
npm init -y
npm pkg set type=module
npm install substantial
```

Save this as `release.ts`.

```ts
import * as s from "substantial";

const build = s.step("build", async (commit: string) => {
  console.log("Building", commit);
  return `image-${commit}`;
});
const deploy = s.step("deploy", async (image: string) => {
  console.log("Deploying", image);
});

const release = s.workflow("release", async (c, { commit }: { commit: string }) => {
  const image = await build(commit);
  while ((await c.receive<string>("approved")) !== image) {}
  await deploy(image);
});

await using sub = await s.Substantial.create("sqlite:release-ts.db");
const run = await sub.start(release, { commit: "a42" }, { id: "release-a42" });
const image = process.argv[2];
if (image) {
  try {
    await run.send("approved", image, { id: `approval-${image}` });
  } catch (error) {
    if (!(error instanceof s.RunEnded)) throw error;
  }
}
await sub.worker([release], { preset: "script" }).settle();
console.log(await run.status());
```

```sh
node release.ts
node release.ts image-b17
node release.ts image-a42
node release.ts image-a42
```

</details>

<details>
<summary>Luau with a Rust worker</summary>

Use Rust 1.98 or later.

```sh
cargo new release-luau
cd release-luau
cargo add substantial --no-default-features --features sqlite,luau-runner
cargo add tokio --features macros,rt-multi-thread
cargo add anyhow serde_json
```

Save the script above as `release.lua` next to `Cargo.toml`. Replace `src/main.rs` with the following program.

```rust
use substantial as s;
use substantial::luau::{Kit, Limits};

async fn build(commit: String) -> anyhow::Result<String> {
    println!("Building {commit}");
    Ok(format!("image-{commit}"))
}

async fn deploy(image: String) -> anyhow::Result<()> {
    println!("Deploying {image}");
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let limits = Limits { memory: 16 << 20, code_time: s::seconds(1) };
    let release = Kit::new(limits)
        .step("build", build)
        .step("deploy", deploy)
        .script("release.lua", &std::fs::read_to_string("release.lua")?)?
        .workflow("release");
    let sub = s::Substantial::create("sqlite:release-luau.db").await?;
    let run = sub.start(&release, serde_json::json!({"commit": "a42"})).id("release-a42").await?;
    if let Some(image) = std::env::args().nth(1) {
        match run.send("approved", &image).id(&format!("approval-{image}")).await {
            Ok(()) | Err(s::Error::RunEnded { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    sub.worker(release).preset(s::Preset::Script).settle().await?;
    println!("{:?}", run.status().await?);
    Ok(())
}
```

```sh
cargo run
cargo run -- image-b17
cargo run -- image-a42
cargo run -- image-a42
```

</details>

| Invocation | What you see | Run status |
| --- | --- | --- |
| No argument | `Building a42` | Suspended |
| `image-b17` | The approval is for a different image. | Suspended |
| `image-a42` | `Deploying image-a42` | Completed |
| `image-a42` again | The webhook arrives twice. Nothing deploys again. | Completed |

`settle()` runs the work due now. The next process replays the function from the start. The recorded result of `build` supplies the image, so only the first command prints `Building`. In production, store the artifact in a registry, return its immutable digest and authenticate the webhook before sending approval.

If a process dies **before** recording a step's result, that step can run again. Pass the [step’s idempotency key](#steps) to external services that support it.

## Where does my workflow run?

The worker is the part of your application that executes workflow code. The native examples use the same language for the client, worker and workflow. The Luau example runs the workflow inside a Rust worker. Each SDK can also start a run, send messages and read results for workflows served by another worker through a shared store.

| What the worker executes locally | Rust worker | Python worker | TypeScript worker |
| --- | :---: | :---: | :---: |
| [Workflow in your application](#with-an-sdk) | Rust | Python | TypeScript |
| [Sandboxed workflows](#with-a-runner) in Luau (Lua), JavaScript, Python, Rust, and WebAssembly components | Yes | No | No |
| [Standalone Guestbox script](https://github.com/zifeo/substantial/tree/main/guestbox) inside a step (Shell, JavaScript, Python or Luau) | Yes | Yes¹ | Yes¹ |

¹ The Python and TypeScript Guestbox bindings are development packages. A script inside a step returns one result to the workflow. To let the script itself wait for messages, sleep and resume from history, use a [workflow runner](#runners).

All three SDKs use WebAssembly for Substantial's internal protocol. Only the Rust SDK currently loads a user-supplied workflow component. For example, a Python client can start a Rust workflow using a matching workflow declaration and read its result while a Rust worker executes it.

**Storage** · [S3, Postgres, Redis, SQLite, a local directory or memory for tests](#support-by-language-and-store)

**Deployment** · [One process, several machines or workers started on demand](#workers)

[Checkout in three languages](#with-an-sdk) · [The same checkout in a sandbox](#with-a-runner) · [Install](#install) · [Workflow rules](#rules-of-workflow-code) · [Reference](#reference)

<a name="with-an-sdk"></a>

## A checkout in three languages

A customer buys a gift. The recipient supplies the shipping address later. This example simulates both sides in one program and adds payment retries and a shipping delay. Save this version as `checkout.py`. The Rust and TypeScript versions follow below.

```python
import asyncio

import substantial as s


@s.step(retry=s.Retry(max_attempts=5, initial=s.seconds(1), max=s.minutes(1), multiplier=2))
async def charge(order: str, amount: int) -> str:
    print(f"charging {amount} for {order}")
    return f"pay-{order}"


async def ship(order: str, address: str) -> str:
    print(f"shipping {order} to {address}")
    return f"track-{order}"


@s.workflow
async def checkout(c: s.Context, order: str, amount: int) -> dict:
    payment = await charge(order, amount)
    address = await c.receive("address")
    await c.sleep(s.seconds(5))
    tracking = await c.step("ship", lambda: ship(order, address))
    return {"payment": payment, "tracking": tracking}


async def main() -> None:
    async with (
        s.Substantial.create("sqlite:shop.db") as sub,
        sub.worker([checkout], preset="script"),
    ):
        run = await sub.start(checkout, {"order": "a-42", "amount": 1999}, id="order-a-42")
        try:
            await run.send("address", "1 rue du Lac, Lausanne", id="address-a-42")
        except s.RunEnded:
            pass  # A restart can find the completed order.
        print(await run.result())


asyncio.run(main())
```

Run `python checkout.py`. To try a restart, press Ctrl+C a second after the charge appears on the **first run**, then run the command again. A full checkout prints these three lines.

```text
charging 1999 for a-42
shipping a-42 to 1 rue du Lac, Lausanne
{'payment': 'pay-a-42', 'tracking': 'track-a-42'}
```

After a restart, the shipping step runs once the five-second delay has elapsed. If the order already finished, you see just the saved receipt.

- `charge` makes up to five attempts with exponential backoff.
- `run.send` can arrive before `c.receive`. The store keeps the message until the workflow takes it. The order and address IDs make a restart safe to repeat.
- Neither a message wait nor a timer needs a running process. When a worker next starts, it can process pending messages and due timers.

Use a fresh order ID for another checkout. Each SDK example uses its own SQLite file so you can try the restart in all three languages. For a shared Postgres store, install `substantial[postgres]`, set `PGUSER` and `PGPASSWORD`, and choose an existing database and a namespace. For a local development database named `mydb`, use

```python
s.Substantial.create("postgres://localhost:5432/mydb/shop?tls=off&standby=none&connections=10", credentials="env")
```

<details>
<summary>The same in Rust</summary>

Run `cargo new shop`, then `cd shop`. Add the [Rust dependencies](#install), replace `src/main.rs` with this program and run `cargo run`.

```rust
use serde::{Deserialize, Serialize};
use substantial as s;

#[derive(Serialize, Deserialize)]
struct Order {
    order: String,
    amount: u32,
}

#[derive(Debug, Serialize, Deserialize)]
struct Receipt {
    payment: String,
    tracking: String,
}

#[s::step(retry = s::Retry { max_attempts: 5, initial: s::seconds(1), max: s::minutes(1), multiplier: 2.0, deadline: None })]
async fn charge(order: &str, amount: u32) -> anyhow::Result<String> {
    println!("charging {amount} for {order}");
    Ok(format!("pay-{order}"))
}

async fn ship(order: String, address: String) -> anyhow::Result<String> {
    println!("shipping {order} to {address}");
    Ok(format!("track-{order}"))
}

#[s::workflow]
async fn checkout(c: s::Context, Order { order, amount }: Order) -> s::Result<Receipt> {
    let payment = charge(&order, amount).await?;
    let address: String = c.receive("address").await?;
    c.sleep(s::seconds(5)).await?;
    let tracking = c.step("ship", move || ship(order.clone(), address.clone())).await?;
    Ok(Receipt { payment, tracking })
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let sub = s::Substantial::create("sqlite:shop-rust.db").await?;
    let worker = sub.worker(checkout).preset(s::Preset::Script).start()?;
    let order = Order { order: "a-42".into(), amount: 1999 };
    let run = sub.start(checkout, order).id("order-a-42").await?;
    match run.send("address", "1 rue du Lac, Lausanne").id("address-a-42").await {
        Ok(()) | Err(s::Error::RunEnded { .. }) => {}
        Err(error) => return Err(error.into()),
    }
    println!("{:?}", run.result().await?);
    worker.shutdown().await?;
    Ok(())
}
```

```text
charging 1999 for a-42
shipping a-42 to 1 rue du Lac, Lausanne
Receipt { payment: "pay-a-42", tracking: "track-a-42" }
```

`#[s::workflow]` makes `checkout` a value passed to the worker and to `start`; the run handle is typed by the workflow's result, so `result()` needs no annotation. A declared step takes references, made owned once at the call; an inline step's closure builds a fresh future for each attempt, so it clones what it moved in.

</details>

<details>
<summary>The same in TypeScript</summary>

With Node.js 24 or later, run `npm init -y`, `npm pkg set type=module` and `npm install substantial` in an empty directory. Save this as `checkout.ts`.

```ts
import * as s from "substantial";

const charge = s.step(
  "charge",
  async (order: string, amount: number) => {
    console.log(`charging ${amount} for ${order}`);
    return `pay-${order}`;
  },
  { retry: { maxAttempts: 5, initial: s.seconds(1), max: s.minutes(1), multiplier: 2 } },
);

async function ship(order: string, address: string) {
  console.log(`shipping ${order} to ${address}`);
  return `track-${order}`;
}

const checkout = s.workflow("checkout", async (c, { order, amount }: { order: string; amount: number }) => {
  const payment = await charge(order, amount);
  const address = await c.receive<string>("address");
  await c.sleep(s.seconds(5));
  const tracking = await c.step("ship", () => ship(order, address));
  return { payment, tracking };
});

await using sub = await s.Substantial.create("sqlite:shop-ts.db");
await using _worker = sub.worker([checkout], { preset: "script" });
const run = await sub.start(checkout, { order: "a-42", amount: 1999 }, { id: "order-a-42" });
try {
  await run.send("address", "1 rue du Lac, Lausanne", { id: "address-a-42" });
} catch (error) {
  if (!(error instanceof s.RunEnded)) throw error;
}
console.log(await run.result());
```

```text
charging 1999 for a-42
shipping a-42 to 1 rue du Lac, Lausanne
{ payment: 'pay-a-42', tracking: 'track-a-42' }
```

Run `node checkout.ts` or `deno run -A checkout.ts`. Steps and workflows take their name as the first argument, since bundlers rename functions. `await using` stops the worker, then closes the client, at the end of the module.

</details>

<a name="with-a-runner"></a>

## Run the same checkout in a sandbox

If the checkout arrives as a script at runtime, a Rust worker can load it into [Guestbox](https://github.com/zifeo/substantial/tree/main/guestbox#the-bounds). The script controls the order of steps and waits. The worker supplies `charge` and `ship` and sets memory and CPU limits. The example uses an in-memory store for a single run. Choose a [persistent store](#stores) to resume across restarts.

Run `cargo new shop-luau`, then `cd shop-luau`. Add the [Luau runner dependencies](#install). Save this as `checkout.lua` next to `Cargo.toml`.

```lua
return function(c, input)
  local payment = c:charge(input.order, input.amount)
  local address = c:receive("address")
  c:sleep(5)
  local tracking = c:ship(input.order, address)
  return { payment = payment, tracking = tracking }
end
```

<details>
<summary>The same in JavaScript</summary>

In `checkout.js`:

```js
export default async (c, input) => {
  const payment = await c.charge(input.order, input.amount);
  const address = await c.receive("address");
  await c.sleep(5);
  const tracking = await c.ship(input.order, address);
  return { payment, tracking };
};
```

The runner takes JavaScript: compile a script written in TypeScript before you give it to the program.

</details>

<details>
<summary>The same in Python</summary>

In `checkout.py`:

```python
async def main(c, input):
    payment = await c.charge(input["order"], input["amount"])
    address = await c.receive("address")
    await c.sleep(5)
    tracking = await c.ship(input["order"], address)
    return {"payment": payment, "tracking": tracking}
```

</details>

<details>
<summary>The Rust program that runs them</summary>

Replace `src/main.rs` with this program and run `cargo run`. A `Kit` holds the steps the script may call and its limits.

```rust
use serde_json::json;
use substantial as s;
use substantial::luau::{Kit, Limits, StepOptions};

async fn charge(order: String, amount: u32) -> anyhow::Result<String> {
    println!("charging {amount} for {order}");
    Ok(format!("pay-{order}"))
}

async fn ship(order: String, address: String) -> anyhow::Result<String> {
    println!("shipping {order} to {address}");
    Ok(format!("track-{order}"))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let retry = s::Retry { max_attempts: 5, initial: s::seconds(1), max: s::minutes(1), multiplier: 2.0, deadline: None };
    let limits = Limits { memory: 16 << 20, code_time: s::seconds(1) };
    let checkout = Kit::new(limits)
        .step_with("charge", StepOptions { retry: Some(retry), ..Default::default() }, charge)
        .step("ship", ship)
        .script("checkout.lua", &std::fs::read_to_string("checkout.lua")?)?
        .workflow("checkout");
    let sub = s::Substantial::create("memory://shop").await?;
    let worker = sub.worker(checkout.clone()).preset(s::Preset::Script).start()?;
    let run = sub.start(&checkout, json!({ "order": "a-42", "amount": 1999 })).id("order-a-42").await?;
    run.send("address", "1 rue du Lac, Lausanne").await?;
    println!("{}", run.result().await?);
    worker.shutdown().await?;
    Ok(())
}
```

For the others, only the kit and the file change: `substantial::javascript`, with the `javascript-runner` feature, or `substantial::python`, with `python-runner` and `memory: 64 << 20`, as the engine of Python is larger.

</details>

Each script prints the same two step messages as the native checkout, followed by the receipt as JSON. To change a script while a run waits, load the updated text and keep its calls compatible with the recorded history. You can also load [Rust workflows compiled to WebAssembly](#wasm-workflows).

## Contents

- [Why](#why)
- [Try a restart](#try-a-restart)
- [Where does my workflow run?](#where-does-my-workflow-run)
- [A checkout in three languages](#with-an-sdk)
- [Run the same checkout in a sandbox](#with-a-runner)
- [Deployment options](#deployment-options)
- [Install](#install)
- [How to read the snippets](#how-to-read-the-snippets)
- [Rules of workflow code](#rules-of-workflow-code)
- [Steps](#steps)
- [Sleeping and waiting](#sleeping-and-waiting)
- [Messages](#messages)
- [Children](#children)
- [Clients](#clients)
- [Entities](#entities)
- [Stores](#stores)
- [Support by language and store](#support-by-language-and-store)
- [Runners](#runners): [Wasm workflows](#wasm-workflows), [Scripts](#scripts)
- [Workers](#workers)
- [Polling and schedules](#polling-and-schedules)
- [Loops and continue as new](#loops-and-continue-as-new)
- [Undo and sagas](#undo-and-sagas)
- [Cancellation](#cancellation)
- [Live runs, history and retry](#live-runs-history-and-retry)
- [Versions](#versions)
- [Cost, budgets and observing](#cost-budgets-and-observing)
- [How it works](#how-it-works)
- [Reference](#reference)
- [Development](#development)
- [License](#license)

## Deployment options

| What you need | Where it runs |
| --- | --- |
| Resume a job on one machine | Embed a worker and keep a local [SQLite file](#stores). |
| Coordinate several services | Share a namespace. A Python workflow can start a [child](#children) served by a Rust worker. Each worker needs the code for the workflow version it serves. |
| Wake up only when work is due | [Start a worker on demand](#serve-from-a-short-program). Your scheduler or application must start it. A store alone cannot run code. |
| Wait for a person or a webhook | [Send a message](#messages) to a run by ID. Read [published progress](#clients) without waking it. |
| Keep state across workflows | Use an [entity](#entities) per business key. A command can require the revision you read and return its recorded reply on retry. |

For a shared deployment, choose a store by its [latency and durability guarantees](#support-by-language-and-store). On S3, workers poll for work and you pay per request. See [costs and budgets](#cost-budgets-and-observing).

<p align="right"><a href="#top">back to top ↑</a></p>

## Install

Substantial runs on Linux, macOS and WSL.

Python 3.12 or later:

```sh
uv add substantial            # or: pip install substantial
uv add "substantial[s3]"      # with S3 stores, or: pip install "substantial[s3]"
uv add "substantial[redis]"   # with Redis stores, or: pip install "substantial[redis]"
uv add "substantial[postgres]"   # with Postgres stores, or: pip install "substantial[postgres]"
```

The `s3` extra adds aiohttp, which sends the requests of `s3://` stores, and botocore, which signs them. The `redis` extra adds redis-py, which Redis stores need, and the `postgres` extra asyncpg, which Postgres stores need. SQLite stores need nothing more.

Rust 1.98 or later, with what the SDK example uses:

```sh
cargo add substantial --features sqlite
cargo add tokio --features macros,rt-multi-thread
cargo add serde --features derive
cargo add anyhow
```

For the example with a runner, in Lua:

```sh
cargo add substantial --features luau-runner
cargo add tokio --features macros,rt-multi-thread
cargo add anyhow serde_json
```

The snippets below also use `chrono` for dates, `futures` to read the stream of `runs`, and `serde_json`.

Redis, SQLite and Postgres stores each need the feature of their name: `cargo add substantial --features redis`, `sqlite` or `postgres`. The [Wasm runner](#wasm-workflows) needs the `wasm-runner` feature, which brings a compiler into the program. The [script runners](#scripts) need the `luau-runner`, `javascript-runner` or `python-runner` feature, each with its engine compiled once, when your program is built. `s3://` and `b3://` stores need the `s3` feature, on by default, which builds the AWS SDK: with only memory and directory stores, `cargo add substantial --no-default-features` leaves it out.

TypeScript, on Node 24 or later, or Deno, from [npm](https://www.npmjs.com/package/substantial):

```sh
npm install substantial
deno add npm:substantial
```

`s3://` stores also need the AWS SDK: `npm install @aws-sdk/client-s3`, or `deno add npm:@aws-sdk/client-s3`. Redis stores need `@redis/client`: `npm install @redis/client`, or `deno add npm:@redis/client`. Postgres stores need `pg`: `npm install pg`, or `deno add npm:pg`. SQLite stores need nothing more.

<p align="right"><a href="#top">back to top ↑</a></p>

## How to read the snippets

The API is the same in every host: `snake_case` in Python and Rust, `camelCase` in TypeScript. The snippets below are Python, with Rust and TypeScript folded under each, and Lua for the code of a script. A snippet sits inside a workflow unless it starts from `sub` or `run`. The Rust ones also build as [Wasm workflows](#wasm-workflows), with declared steps in place of the inline ones.

A script has the verbs under the names of its language's SDK, and differs in four ways:

- Its steps are methods of `c`, given by the program: there is no `c.step`, and `c.poll` takes the function that calls a step, without a name before it.
- A duration is a number of seconds, or `minutes(n)`, `hours(n)`, `days(n)`. In Python, it may also be a `timedelta`.
- In Lua, a verb is called with a colon, `c:sleep(5)`.
- In JavaScript, `c.saga(async (c) => ..)` gives a `c` of its own, whose steps it undoes, and `c.continueAsNewTo(workflow, input)` goes on as another workflow.

The library is imported as `s` (`import substantial as s`, `import * as s from "substantial"`, `use substantial as s;`): `s.` declares workflows and steps, and `c.`, the workflow's context, acts inside a run.

[The reference](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md) covers each host. [The integration guide](https://github.com/zifeo/substantial/blob/main/docs/integration.md) runs the worker inside a web service on several pods, and [the testing guide](https://github.com/zifeo/substantial/blob/main/docs/testing.md) tests workflows on a virtual clock.

<p align="right"><a href="#top">back to top ↑</a></p>

## Rules of workflow code

A run replays its function from the first line at every wakeup. Four rules follow.

- Side effects go in steps.
- The clock and randomness come from `c.now()`, `c.random()` and `c.uuid()`, which are recorded.
- The function makes the same calls on every replay, branching only on inputs, step results and messages.
- Values are JSON, up to 64 MiB each (`ValueTooLarge`).

A workflow's input is one JSON object. Python passes its fields as keyword arguments, TypeScript passes the object, and Rust deserializes it into a struct or a map.

More in [how a workflow runs](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-1-how-a-workflow-runs) and [the rules for workflow code](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-2-rules-for-workflow-code).

<p align="right"><a href="#top">back to top ↑</a></p>

## Steps

```python
@s.step(retry=s.Retry(max_attempts=5, initial=s.seconds(1), max=s.minutes(1), multiplier=2), timeout=s.minutes(10))
async def upload(archive: str, target: str) -> str:
    return await s3.put(archive, target, idempotency_key=s.step_key())

@s.step(timeout=s.hours(2), heartbeat_timeout=s.minutes(1))
async def export(table: str) -> int:
    rows = 0
    async for page in db.pages(table):
        rows += await upload_page(page)
        s.heartbeat()                                                                # alive: a hung page fails within a minute
    return rows

size = await c.step("size", lambda: os.path.getsize(archive))                       # an inline step
a, b = await asyncio.gather(fetch(url_a), fetch(url_b))                               # steps in parallel
sizes = await asyncio.gather(*[c.step("size", os.path.getsize, f) for f in files])   # arguments after the function
```

<details>
<summary>In Rust, TypeScript and Lua</summary>

```rust
#[s::step(retry = s::Retry { max_attempts: 5, initial: s::seconds(1), max: s::minutes(1), multiplier: 2.0, deadline: None }, timeout = s::minutes(10))]
async fn upload(archive: &str, target: &str) -> anyhow::Result<String> {
    s3.put(archive, target, s::step_key()).await
}

let size = c.step_blocking("size", move || fs::metadata(&archive).map(|m| m.len())).await?;   // an inline step, on a blocking thread
let (a, b) = tokio::try_join!(fetch(&url_a), fetch(&url_b))?;                                  // steps in parallel
```

```ts
const upload = s.step(
  "upload",
  async (archive: string, target: string) => s3.put(archive, target, { idempotencyKey: s.stepKey() }),
  { retry: { maxAttempts: 5, initial: s.seconds(1), max: s.minutes(1), multiplier: 2 }, timeout: s.minutes(10) },
);

const size = await c.step("size", async () => (await stat(archive)).size);   // an inline step
const [a, b] = await Promise.all([fetch(urlA), fetch(urlB)]);              // steps in parallel
```

```lua
local url = c:upload(archive, target)      -- a step of the program, with its retry and timeout
local pages = c:all({                      -- steps in parallel
  function() return c:fetch(url_a) end,
  function() return c:fetch(url_b) end,
})
local answer = c:race({                    -- the first to end, the others stop
  function() return c:ask(question) end,
  function() return c:receive("answer") end,
})
```

</details>

An inline step takes its name first. In Python, the function's arguments may follow it, since a lambda in a comprehension would read the loop's last value.

A crash during a step runs it again, so a step runs at least once. `s.step_key()` is the same for every attempt and replay: use it as an idempotency key, in your own Postgres too, since a step's writes and its record are separate commits. A worker paused past its lease may still be running a step while another runs it again. `raise s.Permanent(...)` fails a step without retrying it.

Every attempt has a timeout: the step's own, else its workflow's `step_timeout`, else the worker's, 5 minutes by default. A long step that calls `s.heartbeat()` as it progresses takes a `heartbeat_timeout` too, so an attempt that hangs fails long before its timeout.

`s.Retry(..., deadline=s.minutes(5))` bounds the retries as a whole: no attempt starts once 5 minutes passed since the first one started. A step out of attempts raises `StepFailed`, whose `cause` is the last attempt's failure, such as `StepTimeout`. More in [steps](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-6-steps).

<p align="right"><a href="#top">back to top ↑</a></p>

## Sleeping and waiting

```python
await c.sleep(s.hours(1))
await c.sleep_until(datetime(2026, 12, 24, 18, 0, tzinfo=UTC))
approved = await c.wait_until(lambda: len(approvers) >= 2, timeout=s.days(1))   # False after a day
```

<details>
<summary>In Rust, TypeScript and Lua</summary>

```rust
c.sleep(s::hours(1)).await?;
c.sleep_until(Utc.with_ymd_and_hms(2026, 12, 24, 18, 0, 0).unwrap()).await?;
let approved = c.wait_until(approvers.check(|a| a.len() >= 2)).timeout(s::days(1)).await?;   // false after a day
```

```ts
await c.sleep(s.hours(1));
await c.sleepUntil(new Date("2026-12-24T18:00:00Z"));
const approved = await c.waitUntil(() => approvers.length >= 2, { timeout: s.days(1) });   // false after a day
```

```lua
c:sleep(hours(1))
c:sleep_until(1798135200)                  -- in seconds since 1970, as c:now() gives them
local approved = c:wait_until(function() return #approvers >= 2 end, { timeout = days(1) })   -- false after a day
```

</details>

A sleep's end is fixed when it first runs, and a replay never sleeps again. `wait_until` checks its predicate after each message, child end and timer. More in [sleeping and waiting](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-8-sleeping-and-waiting).

<p align="right"><a href="#top">back to top ↑</a></p>

## Messages

```python
approvers: list[str] = []
c.handle("approve", approvers.append)        # every "approve" so far, then each new one
c.handle({"add": add, "remove": remove})     # several names bound together
by = await c.receive("by")                   # the next "by"
note = await c.receive("note", timeout=s.hours(1))   # or WaitTimeout after an hour
await c.send(other_chain, "note", "hello")   # to another run
await register(webhook, reply_to=c.chain)    # this run's id, for an answer
```

<details>
<summary>In Rust, TypeScript and Lua</summary>

```rust
let approvers = s::Var::new(Vec::<String>::new());                         // shared by handlers and predicates
c.handle("approve", approvers.handler(|a, name: String| a.push(name)))?;
c.handle_all(s::Handlers::new().on("add", add).on("remove", remove))?;
let by: u32 = c.receive("by").await?;
let note: String = c.receive("note").timeout(s::hours(1)).await?;
c.send(&other_chain, "note", "hello").await?;
register(webhook, c.chain().to_owned()).await?;
```

```ts
const approvers: string[] = [];
c.handle<string>("approve", (name) => approvers.push(name));
c.handle({ add, remove });
const by = await c.receive<number>("by");
const note = await c.receive<string>("note", { timeout: s.hours(1) });
await c.send(otherChain, "note", "hello");
await register(webhook, c.chain);
```

```lua
local approvers = {}
c:handle("approve", function(name) table.insert(approvers, name) end)
c:handle_all({ add = add, remove = remove })
local by = c:receive("by")
local note = c:receive("note", { timeout = hours(1) })
c:send(other_chain, "note", "hello")
c:register(webhook, c:chain())             -- a step of the program
```

</details>

Messages come from clients (`run.send`) or other runs (`c.send`), and a message id makes a resend delivered once.

Sending to a run that ended raises `RunEnded`, and to a chain that does not exist `RunNotFound`, from a run too.

Handlers bound together see their past messages in arrival order, across names. A run consumes one sender's messages in the order sent. Across a continue as new, a message that arrives as the run continues may be consumed after one sent later. More in [messages](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-9-messages).

<p align="right"><a href="#top">back to top ↑</a></p>

## Children

```python
check = await c.start(verify, {"archive": archive})     # a run of its own
ok = await check.result()
await other.cancel("not needed")                         # a child ends cancelled
await c.start(reindex, {"archive": archive}, abandon=True)  # goes on after this run ends
paid = await c.result("payment-42")                      # the end of any chain, a child or not
```

<details>
<summary>In Rust, TypeScript and Lua</summary>

```rust
let check = c.start(&verify, VerifyInput { archive }).await?;   // a run of its own
let ok = check.result().await?;
other.cancel("not needed").await?;
c.start(&reindex, ReindexInput { archive }).abandon().await?;
let paid: Paid = c.result("payment-42").await?;
```

```ts
const check = await c.start(verify, { archive });   // a run of its own
const ok = await check.result();
await other.cancel("not needed");
await c.start(reindex, { archive }, { abandon: true });
const paid = await c.result<Paid>("payment-42");
```

```lua
local check = c:start("verify", { archive = archive })   -- a run of its own
local ok = check:result()
other:cancel("not needed")
c:start("reindex", { archive = archive }, { abandon = true })
local paid = c:result("payment-42")
```

</details>

A parent cancels a child it started as a client would, its outcome recorded. A run's end, completed, failed or cancelled, cancels its children still running, except those started with `abandon`.

`c.result` awaits the end of any chain, without polling: the awaited run tells the waiting one when it ends. A child may start itself, for recursion over a tree, and may be a workflow of another language, through a stub of the same name. More in [starting other workflows](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-11-starting-other-workflows) and [workflows](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-5-workflows).

<p align="right"><a href="#top">back to top ↑</a></p>

## Clients

```python
sub = await s.Substantial.create("file:/var/lib/shop")   # or s.Substantial.open(url)
async with s.Substantial.open(url) as sub: ...           # closed at the end
run = await sub.start(checkout, {"order": "a-42", "amount": 1999}, id="order-a-42")
run = sub.run(checkout, "order-a-42")                 # a handle on an existing run
await run.send("address", "1 rue du Lac", id="address-a-42")
status = await run.status()       # pending, running, suspended, blocked, completed, failed, cancelled
result = await run.result(timeout=s.hours(2))
progress = await run.read("progress")                 # what the run published with c.publish
cart = await sub.start(shopping, {}, id="cart-7", message=s.Message("add", item, id="add-1"))   # starts or finds it, then sends
```

<details>
<summary>In Rust and TypeScript</summary>

```rust
let sub = s::Substantial::create("file:/var/lib/shop").await?;   // or s::Substantial::open(url)
let run = sub.start(checkout, order).id("order-a-42").await?;
let run = sub.run(checkout, "order-a-42");                // a handle on an existing run
run.send("address", "1 rue du Lac").id("address-a-42").await?;
let status = run.status().await?;                         // an s::RunStatus
let result = run.result().timeout(s::hours(2)).await?;
let progress: Option<Progress> = run.read("progress").await?;
let cart = sub.start(shopping, Cart {}).id("cart-7").message(s::Message::new("add", item).id("add-1")).await?;
```

```ts
await using sub = await s.Substantial.create("file:/var/lib/shop");   // or s.Substantial.open(url); closed at the end of the scope
let run = await sub.start(checkout, { order: "a-42", amount: 1999 }, { id: "order-a-42" });
run = sub.run(checkout, "order-a-42");                    // a handle on an existing run
await run.send("address", "1 rue du Lac", { id: "address-a-42" });
const status = await run.status();
const result = await run.result({ timeout: s.hours(2) });
const progress = await run.read("progress");
const cart = await sub.start(shopping, {}, { id: "cart-7", message: { name: "add", value: item, id: "add-1" } });
```

</details>

`create` makes the namespace or opens it; `open` refuses one that does not exist. A start given a `message` sends it once the run is created or found, so the first event of a cart both starts it and lands in it. A Rust `Substantial` is freed when dropped. More in [creating and opening a namespace](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-16-creating-and-opening-a-namespace) and [starting and following runs](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-17-starting-and-following-runs).

<p align="right"><a href="#top">back to top ↑</a></p>

## Entities

A release **workflow** waits for a build and an approval, calls external services and eventually finishes. A repository **entity** can remember the approved commit across many releases. A query reads its committed state. A command changes that state and records its reply in the same write.

Here a new repository receives its first push. The reviewer saw commit `abc123` at entity revision 1. Save that observation with the request ID so a retry repeats the same command, even if the first reply was lost.

```ts
const repository = s.entity("repository", {
  lifetime: s.Lifetime.forever,
  initial: () => ({ commit: "", approved: false }),
  commands: {
    update(state, commit: string) {
      state.commit = commit;
      state.approved = false;
    },
    approve(state, commit: string) {
      if (state.commit !== commit) return false;
      state.approved = true;
      return true;
    },
  },
  queries: { status: state => state },
});
const repo = sub.entity(repository, "project-42");
await repo.withId("push-17").update("abc123");
const seen = { id: "review-91", revision: 1, commit: "abc123" };
const review = repo.withId(seen.id).ifRevision(seen.revision);
const accepted = await review.approve(seen.commit);
const retried = await review.approve(seen.commit); // the recorded reply, even at revision 2
const status = await repo.status();
```

In an application, read the commit and revision with `await repo.snapshot()` when displaying the review. If another push arrives before the first approval, `approve` raises `RevisionConflict`. A retry uses the saved observation.

Choose a lifetime explicitly. `Lifetime.standard` closes the entity after 30 idle days and keeps it for another 30. Save a dated `sub.entityRequestId()` with the operation for bounded retries. The example uses `forever` for permanent deduplication with application IDs.

Methods run synchronously on the calling client. A conflicting command may compute again. Keep external effects in workflow steps. See [entities in all three hosts](https://github.com/zifeo/substantial/blob/main/docs/entities.md) for the retry contract, storage lifetime and request costs.

<p align="right"><a href="#top">back to top ↑</a></p>

## Stores

| URL | Store |
| --- | --- |
| `s3://<endpoint>/<bucket>/<ns>?region=<r>` | an S3 bucket with conditional writes, object tags and lifecycle rules filtered by tag: AWS, MinIO, Ceph RGW 8.1 or later |
| `postgres://<host>:<port>/<database>/<ns>?tls=on&standby=none&connections=10` | the Postgres you already run; `tls`, `standby` and `connections` are required; a write is acknowledged once on the disk of the primary, and with `standby=sync` of its synchronous standby. A failover to an asynchronous standby can lose acknowledged writes |
| `redis://<host>:<port>/<ns>?db=0&replicas=0`, `redis+sentinel://`, `redis+cluster://` | Redis or Valkey 7.2 or later with `appendonly yes` and `appendfsync always`, one server, Sentinel or a cluster; a write is acknowledged once on the disk of the primary and of `replicas` replicas, all those online on Sentinel and a cluster |
| `sqlite:<path>` | a SQLite file, for the processes of one machine |
| `file:<path>` | a directory, for development and one machine |
| `memory://<ns>` | memory, in the process, for tests |

```python
sub = await s.Substantial.open("s3://s3.eu-central-1.amazonaws.com/shop/prod?region=eu-central-1",
                               credentials="env")
sub = await s.Substantial.open(url, credentials=role_keys)   # a function returning s.Credentials
sub = await s.Substantial.open("rediss+sentinel://10.0.0.1:26379,10.0.0.2:26379/shop?master=main&db=0&replicas=all",
                               credentials=s.Password("...", username="shop"))
```

<details>
<summary>In Rust and TypeScript</summary>

```rust
let sub = s::Substantial::open(url).credentials(s::Credentials::Env).await?;
let sub = s::Substantial::open(url).credentials(s::Credentials::provider(role_keys)).await?;
let sub = s::Substantial::open(redis_url)
    .credentials(s::Credentials::Password { password: "...".into(), username: Some("shop".into()) })
    .await?;
```

```ts
const sub = await s.Substantial.open(url, { credentials: "env" });
const sub = await s.Substantial.open(url, { credentials: roleKeys });
const sub = await s.Substantial.open(redisUrl, {
  credentials: new s.Password({ password: "...", username: "shop" }),
});
```

</details>

S3 takes `"env"` (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`), explicit `s.Credentials(...)`, or a function, sync or async, returning keys with an optional `expires_at`. The function is called at open and again within 5 minutes of that expiry, for roles and other temporary keys. `s3+http://` reaches a local server.

Redis takes none, `"env"` (`REDIS_PASSWORD`, `REDIS_USERNAME`), a password, or such a function returning one (`s::Credentials::password_provider` in Rust). Postgres requires `"env"` (`PGUSER`, `PGPASSWORD`), a password with its user name, or such a function. SQLite takes none. A URL never holds a credential.

`s3://` is HTTPS and `s3+http://` plain HTTP. `rediss://`, `rediss+sentinel://` and `rediss+cluster://` are Redis over TLS, and the others plain text. Postgres verifies the server's certificate with `tls=on`.

The first open of a Postgres store creates the schema `substantial` and its tables. A role that may not create them gets a `ConfigError` with the statements to run.

An ended run stays readable by its id, and its id is refused to a new start, for 30 days after it ends. A worker or a workflow can set a `retention` in whole days instead (Python `retention=30`, TypeScript `retention: 30`, Rust `.set("retention", "30d")` or `.with_retention(30)`). Each run counts its retention from its own end, whatever its children do, and a run that has not ended is kept. Past it, S3 and Redis remove the run by themselves, and the processes that open a file or a SQL store sweep it daily.

On S3, the bucket needs one lifecycle rule per retention in use, and one for 1 day, which the checks at open use. A worker verifies them when it starts, with `s3:GetLifecycleConfiguration`, and fails with the JSON of the rules to add. Bucket versioning is optional. Never delete keys under a namespace yourself. More in [creating and opening a namespace](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-16-creating-and-opening-a-namespace).

When a store fails, each request is tried up to 5 times. A client then raises `StoreError`, and a `start` or a `send` sent again with the same id creates once. A worker drops the replay and takes the run up again once its lease ends, 30 seconds later, running again a step whose result was not recorded.

<p align="right"><a href="#top">back to top ↑</a></p>

## Support by language and store

Every language opens every store with the same guarantees, so workers and clients in all three can share a namespace. The first table says what to install, the second where the languages differ, the third what each store asks of you.

| Store | Python | Rust | TypeScript |
| --- | --- | --- | --- |
| `s3://` | the `s3` extra | the `s3` feature, on by default | `@aws-sdk/client-s3` |
| `postgres://` | the `postgres` extra | the `postgres` feature | `pg` |
| `redis://`, Sentinel, cluster | the `redis` extra | the `redis` feature | `@redis/client` |
| `sqlite:` | built in | the `sqlite` feature | built in, `node:sqlite` |
| `memory://`, `file:` | built in | built in | built in |

| Language | Python | Rust | TypeScript |
| --- | --- | --- | --- |
| Runs on | CPython 3.12 to 3.15 | Rust 1.98 or later | Node 24 or later, Deno |
| A blocking step | a plain `def`, run in a thread | `c.step_blocking`, run in a thread | not supported: it holds the event loop, so keep steps async |
| A step past its timeout or cancelled | stops at its `await`; a thread, at its next `s.heartbeat()` | stops at its `.await`; a thread, at its next `s::heartbeat()` | stops where it uses `s.stepSignal()` |
| Tests on a virtual clock, and the replay tester | built in | the `testing` feature | built in |
| [Wasm workflows](#wasm-workflows) | not supported | write and serve them | not supported |
| [Scripts](#scripts) in Lua, JavaScript and Python | not supported | serve them, with the feature of each language | not supported |

| Store | Shared by | Another process's start, message or cancel is seen | Written at each step | What to know |
| --- | --- | --- | --- | --- |
| `s3://` | any machine | when the worker next looks, every 30 s in the `service` preset | the whole run | billed by request; one lifecycle rule per retention, and one for 1 day |
| `file:` | one machine | when the worker next looks, every `max_idle` | the whole run | for development |
| `memory://` | one process | does not apply | the whole run | lost when the process ends |
| Redis | any machine | at once | what changed | `maxmemory-policy noeviction`; every run stays in memory until it expires; Sentinel and a cluster need 2 replicas per primary to go on after a failover |
| `sqlite:` | one machine | within about 20 ms | what changed | a local disk, never a network share; one writer at a time |
| `postgres://` | any machine | at once | what changed | a UTF-8 database; PgBouncer in transaction mode is refused; `connections` is the most each `Substantial` opens |

- **Your own process.** A start or a message sent through the worker's own `Substantial` is seen at once on every store.
- **Steps that follow each other within a second** share one look for messages. Where a message is not seen at once, a cancel or a message then takes effect up to a second later, and a run that ends first does not see it.
- **Memory.** A Redis or a SQL store keeps up to 64 MiB of the runs it wrote last, to send only what changed.
- **Permissions.** A Redis user restricted by ACL needs [these commands](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-26-store-adapters), `STRLEN`, `SETRANGE` and `ZMSCORE` among them. A Postgres role needs `USAGE` on the schema `substantial`, and `SELECT`, `INSERT`, `UPDATE` and `DELETE` on its tables.
- **SQLite in TypeScript** holds the event loop while each commit reaches the disk, a few milliseconds. Node 24.0 prints an experimental warning, and Bun has no `node:sqlite`.
- **SQLite in Rust** is compiled in, so a build needs a C compiler. Cargo allows one version of `libsqlite3-sys` in a build, so sqlx or diesel on another version do not resolve with it.
- **Postgres over TLS** trusts the system's certificate authorities in Python and Rust, or those of `SSL_CERT_FILE`, and Node's in TypeScript, with those of `NODE_EXTRA_CA_CERTS`.
- **Tested on.** The store tests of each language run on Postgres 18, Valkey 9.2 and RustFS 1.1.0.

<p align="right"><a href="#top">back to top ↑</a></p>

## Runners

Register a function directly when you ship the workflow with your application. Use a runner when you want to load a script or a WebAssembly component separately. Each runner is an optional feature of the Rust SDK. One Rust worker can serve several runners and native workflows together.

| | [SDK](#with-an-sdk) | [Wasm runner](#wasm-workflows) | [Script runners](#scripts) |
| --- | --- | --- | --- |
| A workflow is | a function in Rust, Python or TypeScript | a WebAssembly component | the text of a script, in Lua, JavaScript or Python |
| It changes with | a deploy of the worker | a build of the module alone | an edit of the text |
| Served by | a worker of its language | a Rust worker, feature `wasm-runner` | a Rust worker, features `luau-runner`, `javascript-runner`, `python-runner` |
| Its steps are | functions beside it | functions of the module, which reach what the worker gives them | functions the worker gives |
| It suits | the workflows of your product | large workflows shipped as projects of their own | one procedure written for one task, by a person or an agent |

All have the verbs of the Rust host: steps with their retry and undo, side by side or not, sleeps, messages and handlers, children, `wait_until`, loops, continuations, polls, schedules, sagas, versions and cost. The tests compare them in pairs: a workflow in Lua or JavaScript with the same one in Rust, and one in Python with the same one in JavaScript, each going on from the history the other recorded. A Wasm workflow records the same events as the Rust one built from its source.

### Wasm workflows

The Wasm runner loads a workflow compiled to WebAssembly from its bytes, when the worker starts or later, and runs it isolated from the worker.

A Wasm workflow is written with the crate `substantial` itself, as a `cdylib`. The same source also builds as a native workflow, as long as its `#[workflow]` takes no option, since the worker gives a Wasm workflow its name and settings:

```rust
use serde::Deserialize;
use substantial as s;

#[derive(Deserialize)]
struct Input {
    name: String,
}

#[s::step]
async fn greet(name: &str) -> Result<String, std::io::Error> {
    Ok(format!("hello {name}"))
}

#[s::workflow]
async fn greeting(c: s::Context, input: Input) -> s::Result<String> {
    c.sleep(s::days(1)).await?;
    greet(&input.name).await
}

s::export!(greeting, steps = [greet]);
```

It is compiled for `wasm32-unknown-unknown`, then made a component of the world in [`wit/workflow.wit`](https://github.com/zifeo/substantial/blob/main/wit/workflow.wit):

```sh
cargo build --release --target wasm32-unknown-unknown
wasm-tools component new target/wasm32-unknown-unknown/release/greeting.wasm -o greeting.wasm
```

A worker with the `wasm-runner` feature loads it and serves it as any workflow, within the memory and the time between two verbs it is given:

```rust
use substantial::wasm::{Limits, Module};

let limits = Limits { memory: 64 << 20, code_time: s::seconds(1) };
let module = Module::new(&std::fs::read("greeting.wasm")?, limits, |_| Ok(()))?;
let greeting = module.workflow("greeting");
let worker = sub.worker(greeting.clone()).preset(s::Preset::Service).start()?;
sub.start(&greeting, serde_json::json!({ "name": "Ada" })).await?;
```

A module loaded after its worker started runs within a workflow of the worker's own, which calls `Module::run` with the run's context, for instance on the module its input names by digest.

A Wasm workflow has no network, clock or filesystem. Its workflow code calls only Substantial's verbs, each recorded, and its steps only the interfaces the worker adds with the closure of `Module::new`, a wasmtime linker, whose functions may be async.

Each replay and each step attempt runs in an instance of its own. A module that traps, or passes its memory, gives `WasmTrap` while the worker goes on: a step fails with it, and the workflow's code blocks its run. So does workflow code past its processor time, which bounds no step: a step has its timeout. A step past its timeout fails with `StepTimeout` as any step, and an error of the worker's own interface traps its step, so a failure that may pass comes back as a value of that interface.

A step is one declared with `#[s::step]` and listed in `export!`: `c.step` and `c.poll`, which take a closure, exist only natively, and `c.poll_step` polls a declared step. Any language with a component toolchain can target the world in `wit/`; the SDK is in Rust. A value JSON cannot hold, such as a NaN, is refused before it leaves the module, as in every host. The decisions are in [the Wasm workflow notes](https://github.com/zifeo/substantial/blob/main/docs/decisions/wasm-workflows.md).

### Scripts

A script runner takes a workflow as the text of a script, without a compile step: a person or an agent writes one, runs it and corrects it while the run waits. In Lua, whose calls wait without a word for it:

```lua
return function(c, input)
  for state in c:iterate({ turn = 0, notes = {} }) do
    state.turn = state.turn + 1
    local fast = c:start("agent", { task = "fast" })
    local slow = c:start("agent", { task = "slow" })
    c:wait_until(function() return fast:done() or slow:done() end)
    table.insert(state.notes, c:sh("git rev-parse HEAD"))
    if state.turn == input.turns then return state.notes end
  end
end
```

The program says what its scripts find beside Substantial's verbs, here a step `sh`, the memory they may hold and the processor time they may take between two verbs that a run records. A step runs outside the sandbox, with the rights of the program: `sh` gives a script the whole machine, so give it only to scripts you trust. `agent`, which the script starts, is any workflow, of the program or of another. It needs the `luau-runner` feature:

```rust
use substantial::luau::{Kit, Limits};

async fn sh(command: String) -> std::io::Result<String> {
    let ran = tokio::process::Command::new("sh").arg("-c").arg(command).output().await?;
    Ok(String::from_utf8_lossy(&ran.stdout).into_owned())
}

let limits = Limits { memory: 16 << 20, code_time: s::seconds(1) };
let script = Kit::new(limits).step("sh", sh).script("review.lua", &source)?;
let review = script.workflow("review");
let worker = sub.worker((review.clone(), agent)).preset(s::Preset::Script).start()?;
let run = sub.start(&review, serde_json::json!({ "turns": 3 })).await?;
```

A script that arrives after its worker started runs within a workflow of the program's own, which takes the text from its input, makes a script of it with `Kit::script` and calls `script.run(c, input)`. One workflow then serves every script.

The step `sh` above also needs the `process` feature of tokio.

`c:saga` undoes the steps that a failure leaves behind, with the undo the program gives beside each, and `c:all` runs steps side by side:

```lua
return function(c, input)
  c:saga(function()
    c:reserve_seat(input.show)
    c:charge(input.card)
  end)
  c:all({
    function() c:print_ticket(input.show) end,
    function() c:send_receipt(input.email) end,
  })
end
```

```rust
let kit = Kit::new(limits)
    .step("reserve_seat", reserve_seat)
    .undo("reserve_seat", release_seat)   // takes the seat reserved, then the arguments of the step
    .step("charge", charge)
    .step("print_ticket", print_ticket)
    .step("send_receipt", send_receipt);
```

In JavaScript and in Python, the workflow has the names of that language's host:

```js
export default async (c, input) => {
  const seat = await c.reserve_seat(input.show);
  await Promise.all([c.print_ticket(seat), c.send_receipt(input.email)]);
  await c.sleep(days(1));
  return seat;
};
```

```python
import asyncio

async def main(c, input):
    async with c.saga():
        seat = await c.reserve_seat(input["show"])
        await c.charge(input["card"])
    await asyncio.gather(c.print_ticket(seat), c.send_receipt(input["email"]))
    return seat
```

The kit is the same, from `substantial::javascript` with the `javascript-runner` feature, or from `substantial::python` with `python-runner`. JavaScript runs on QuickJS-NG and Python on CPython with its standard library, the parts that need a file, a thread or a network left out. A script of TypeScript is compiled to JavaScript before the program gives it to the kit.

Every script runs inside WebAssembly through [Guestbox](https://github.com/zifeo/substantial/tree/main/guestbox). The runtime shares the worker's process. For untrusted workloads, isolate the worker and restrict the files and operations exposed to the script.

A script in Lua runs on [Luau](https://luau.org), the Lua that Roblox built to run the code of strangers. The syntax of Lua 5.1 is all a script needs, as in the examples here. What Luau adds is there for who wants it: `+=`, `continue`, text with values inside, and types that an editor checks, in a file named `.luau`.
For a step from `String` to `f64`, the kit infers the signature in all three languages and checks the JSON result before recording success and on replay. See [calling a model from a step](https://github.com/zifeo/substantial/blob/main/docs/model-steps.md) for examples with a worker's own Rust, TypeScript and Python clients.

A script reaches the verbs, what the program gives it, and the part of its language that a replay repeats: no clock, no chance, no file, no network. A loop is written as one and compresses itself. A bug names the script's line and blocks the run, which goes on once the script is corrected. `run.try_with(script.workflow("review"))` says beforehand whether a run accepts the correction, without running anything.

`kit.write_types("scripts")` writes the types of all a script finds beside the scripts, where their editor reads them. For Lua, `kit.check_types("review.lua", &source)`, with the feature `luau-types`, gives the mistakes of a script before anything runs, such as a step called by a wrong name, each with its line: what an agent needs to correct the script it wrote. More in [Scripts](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-32-scripts) and [the notes](https://github.com/zifeo/substantial/blob/main/docs/decisions/script-workflows.md).

<p align="right"><a href="#top">back to top ↑</a></p>

## Workers

```python
async with sub.worker([checkout], preset="script"):                             # inside a script
    ...

await sub.worker([checkout, verify], preset="service", concurrency=32).serve()   # a long-lived process
```

<details>
<summary>In Rust and TypeScript</summary>

```rust
let worker = sub.worker(checkout).preset(s::Preset::Script).start()?;
sub.worker((checkout, verify)).preset(s::Preset::Service).set("concurrency", 32).serve().await?;
```

```ts
await using _worker = sub.worker([checkout], { preset: "script" });
await sub.worker([checkout, verify], { preset: "service", concurrency: 32 }).serve();
```

</details>

Choose one of two presets and override individual settings as needed. `script` runs one replay at a time and checks for work at least once a second when idle. `service` allows 16 concurrent replays and can wait up to 30 seconds between idle checks on S3. The call you make (`serve`, `drain` or `settle`) determines when the worker returns.

Both presets use the same defaults for these policies.

- Set `retention` on a workflow to keep its finished runs for a specific number of days. The worker supplies a fallback of 30 days. A run waiting for a message stays active.
- Set `timeout` on a step to bound each attempt. Otherwise the workflow's `step_timeout` applies, then the worker's default of five minutes.
- The worker's `continue_as_new_after` controls when [loops](#loops-and-continue-as-new) compress history. The default is 1,000 segments or 8 MiB.

Keep these defaults consistent across workers serving the same workflow. See [worker settings](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-18-workers) for all overrides.

`serve()` stops on SIGTERM or Ctrl-C, letting steps in flight end. A worker logs a warning for each run that ends failed or cancelled. A worker that dies logs at once, fails the `result()` waits of its process and, once it has served, starts again under a new id. The runs of a worker that crashed are taken over by the others within 35 seconds. More in [workers](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-18-workers).

### Drain a scheduled job

A job run on a schedule, such as a Kubernetes CronJob, drains instead of serving:

```python
await sub.worker([nightly, report], preset="script").drain(within=s.minutes(2))
```

<details>
<summary>In Rust and TypeScript</summary>

```rust
sub.worker((nightly, report)).preset(s::Preset::Script).drain(s::minutes(2)).await?;
```

```ts
await sub.worker([nightly, report], { preset: "script" }).drain({ within: s.minutes(2) });
```

</details>

`drain` serves every run due now or within 2 minutes, and takes over the runs of crashed workers whose leases expire by then. It returns once nothing is due within that horizon and nothing is in flight; between two jobs no worker lists the store. A schedule it serves needs a `backfill` of at least the job's period divided by the cron's. More in [workers](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-18-workers) and [the integration guide](https://github.com/zifeo/substantial/blob/main/docs/integration.md).

### Serve from a short program

A command-line program that runs and exits settles: `settle` serves what is due, the runs its own work starts included, then returns.

```python
async with s.Substantial.open("file:/var/lib/shop") as sub:
    run = await sub.start(checkout, {"order": "a-42", "amount": 1999}, id="order-a-42")
    settled = await sub.worker([checkout], preset="script").settle()
    print(await run.status())   # completed; suspended on a sleep or a message; blocked on a bug
    print(settled.held)         # the due runs that another live or crashed worker still holds
```

<details>
<summary>In Rust and TypeScript</summary>

```rust
let sub = s::Substantial::open("file:/var/lib/shop").await?;
let run = sub.start(checkout, order).id("order-a-42").await?;
let settled = sub.worker(checkout).preset(s::Preset::Script).settle().await?;
println!("{:?}", run.status().await?);   // Completed; Suspended on a sleep or a message; Blocked on a bug
println!("{:?}", settled.held);
```

```ts
await using sub = await s.Substantial.open("file:/var/lib/shop");
const run = await sub.start(checkout, { order: "a-42", amount: 1999 }, { id: "order-a-42" });
const settled = await sub.worker([checkout], { preset: "script" }).settle();
console.log(await run.status());   // completed; suspended on a sleep or a message; blocked on a bug
console.log(settled.held);
```

</details>

Read `status` before `result`, which waits for the run's end: a suspended run goes on at a later call of the program, once its sleep is over or its message is there. A program that waits for the end instead asks `result(raise_on_block=True)` (TypeScript `{ raiseOnBlock: true }`, Rust `.raise_on_block()`), which raises `RunBlocked` with the error when a bug blocks the run.

### Linger on a run

A run that waits on its children can linger: its worker keeps its code paused and its lease for a while after each suspension, so the next wakeup resumes it with no read of its head and no replay.

```python
@s.workflow(linger=s.minutes(1))
async def pipeline(c: s.Context, order: str) -> str:
    job = await c.start(pack, {"order": order})
    return await job.result()
```

<details>
<summary>In Rust and TypeScript</summary>

```rust
#[s::workflow(linger = s::minutes(1))]
async fn pipeline(c: s::Context, input: Order) -> s::Result<String> {
    let job = c.start(&pack, input).await?;
    job.result().await
}
```

```ts
const pipeline = s.workflow("pipeline", async (c, { order }: { order: string }) => {
  const job = await c.start(pack, { order });
  return await job.result();
}, { linger: s.minutes(1) });
```

</details>

A run started through the `Substantial` of a worker that serves it, and a child its worker serves, are created with that worker's lease when it has room under `concurrency`, so their first replay reads nothing.

While a run lingers its worker renews its lease every `claim_ttl / 2`, 240 writes an hour, and another worker leaves its wakeups alone. Linger pays where a deployment routes each chain's wakeups to one process, which `run.holder()` names by `worker.id`. A worker lingers on `lingering` runs at most, 1,000 by default, and lets them go when it stops or drains. More in [workers](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-18-workers).

<p align="right"><a href="#top">back to top ↑</a></p>

## Polling and schedules

```python
url = await c.poll("export_url", provider.export_url, job, every=s.minutes(1), timeout=s.hours(2))   # None after 2 hours


@s.workflow
async def nightly(c: s.Context) -> None:
    async for at in c.schedule():                     # 03:00 in Zurich, missed nights backfilled
        await c.start(report, {"day": f"{at:%Y-%m-%d}"}, id=f"report-{at:%Y-%m-%d}")

await sub.schedule(nightly, "nightly", s.Cron("0 3 * * *", "Europe/Zurich"), revision=1, backfill=7)
```

<details>
<summary>In Rust, TypeScript and Lua</summary>

```rust
let url: Option<String> = c
    .poll("export_url", move || { let job = job.clone(); async move { provider::export_url(&job).await } })
    .every(s::minutes(1))
    .timeout(s::hours(2))
    .await?;

#[s::workflow]
async fn nightly(c: s::Context) -> s::Result<()> {
    c.schedule(|c, at| async move {
        let day = at.format("%Y-%m-%d").to_string();
        c.start(&report, Report { day: day.clone() }).id(&format!("report-{day}")).await?;
        Ok(ControlFlow::Continue(()))
    })
    .await
}

sub.schedule(nightly, "nightly", Some(s::Cron::new("0 3 * * *", "Europe/Zurich")?), 1)
    .backfill(7)
    .await?;
```

```ts
const url = await c.poll("export_url", () => provider.exportUrl(job), {
  every: s.minutes(1),
  timeout: s.hours(2),
});

export const nightly = s.workflow("nightly", async (c) => {
  for await (const at of c.schedule()) {
    const day = at.toISOString().slice(0, 10);
    await c.start(report, { day }, { id: `report-${day}` });
  }
});

await sub.schedule(nightly, "nightly", new s.Cron("0 3 * * *", "Europe/Zurich"), { revision: 1, backfill: 7 });
```

```lua
local url = c:poll(function() return c:export_url(job) end, { every = minutes(1), timeout = hours(2) })

c:schedule(function(at)                    -- in seconds since 1970
  local day = math.floor(at / days(1))
  c:start("report", { day = day }, { id = "report-" .. day })
end)
```

</details>

`poll` tries a step until it returns a value, sleeping between tries, each try recorded.

A schedule is a run looping on `c.schedule()`, configured by `sub.schedule`. Every pod can call it at startup, and a config applies only if its revision is higher. Fires missed while no worker ran come oldest first, up to `backfill` of them (5 unless given, 7 nights here), and clock changes fire once. More in [polling](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-30-polling) and [schedules](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-31-schedules).

<p align="right"><a href="#top">back to top ↑</a></p>

## Loops and continue as new

```python
@dataclass
class Walk:
    after: str | None = None             # the loop's state, a JSON object

async for w in c.iterate(Walk()):
    page = await list_page(source, after=w.after)
    if not page:
        break
    await copy_files(page, target)
    w.after = page[-1]
```

<details>
<summary>In Rust, TypeScript and Lua</summary>

```rust
let walk = c
    .iterate(Walk::default(), |_, mut w| {
        let (source, target) = (source.clone(), target.clone());
        async move {
            let page = list_page(source, w.after.clone()).await?;
            if page.is_empty() {
                return Ok(ControlFlow::Break(w));
            }
            copy_files(page.clone(), target).await?;
            w.after = page.last().cloned();
            Ok(ControlFlow::Continue(w))
        }
    })
    .await?;
```

```ts
class Walk {
  after: string | null = null;           // JSON has no undefined
}

for await (const w of c.iterate(new Walk())) {
  const page = await listPage(source, w.after);
  if (page.length === 0) break;
  await copyFiles(page, target);
  w.after = page.at(-1) ?? null;
}
```

```lua
for w in c:iterate({}) do
  local page = c:list_page(source, w.after)
  if #page == 0 then break end
  c:copy_files(page, target)
  w.after = page[#page]
end
```

</details>

A restart can replay the whole current history, even for a loop that has been idle for months. `iterate` limits history size. A deployment alone does not end an iteration or discard earlier calls.

Once the history passes a threshold, `iterate` continues the run as a new one carrying the loop's state, and only it, so a loop can run forever on a short history. `await c.continue_as_new(input)` does it by hand.

A child started in one turn is awaited in a later one through its chain id, kept in the state: `c.child(state.job)` gives its handle back.

For a change of workflow, see [the explicit handoff](#versions).

<details>
<summary>Opting into upgrades for numbered versions</summary>

A loop keeps its version through its continuations. `c.iterate(Walk(), upgrade=True)` (TypeScript `{ upgrade: true }`, Rust `.upgrade()`) moves it at its next iteration to the highest version of its workflow the worker serves. `c.schedule(upgrade=True)` does the same for a schedule, which `sub.schedule` with the new version then moves instead of raising `RunExists`. More in [loops and compression](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-12-loops-and-compression) and [schedules](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-31-schedules).

</details>

<p align="right"><a href="#top">back to top ↑</a></p>

## Undo and sagas

```python
@s.step(undo=refund)                   # refund(payment, card, amount)
async def charge(card: str, amount: int) -> str: ...

async with c.saga():                   # on an error, undo the steps inside, then raise it again
    payment = await charge(card, amount)
    await reserve(items)

await c.rollback("fraud")              # undo every step so far, most recent first; the run fails
```

<details>
<summary>In Rust, TypeScript and Lua</summary>

```rust
#[s::step(undo = refund)]                 // refund(payment, card, amount)
async fn charge(card: &str, amount: u32) -> anyhow::Result<String> { ... }

let payment = c
    .saga(|_| async move {                // on an error, undo the steps inside, then return it again
        let payment = charge(&card, amount).await?;
        reserve(&items).await?;
        Ok(payment)
    })
    .await?;

return Err(c.rollback("fraud").await);    // undo every step so far, most recent first; the run fails
```

```ts
const charge = s.step("charge", chargeCard, { undo: refund });   // refund(payment, card, amount)

await c.saga(async () => {               // on an error, undo the steps inside, then throw it again
  const payment = await charge(card, amount);
  await reserve(items);
});

await c.rollback("fraud");               // undo every step so far, most recent first; the run fails
```

```lua
local payment = c:saga(function()          -- on a failure, undo the steps inside, then raise it again
  local payment = c:charge(card, amount)   -- the program gives its undo: .undo("charge", refund)
  c:reserve(items)
  return payment
end)

c:rollback("fraud")                        -- undo every step so far, most recent first; the run fails
```

</details>

An undo receives the step's result then its arguments, and runs with the step's retry. More in [undo, rollback and sagas](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-10-undo-rollback-and-sagas).

<p align="right"><a href="#top">back to top ↑</a></p>

## Cancellation

```python
await run.cancel("not needed")         # from a client

try:
    await c.wait_until(lambda: len(approvers) >= 2)
except s.Cancelled:
    await c.rollback("cancelled")
```

<details>
<summary>In Rust, TypeScript and Lua</summary>

```rust
run.cancel("not needed").await?;      // from a client

match c.wait_until(approvers.check(|a| a.len() >= 2)).await {
    Err(s::Error::Cancelled(_)) => return Err(c.rollback("cancelled").await),
    other => other?,
};
```

```ts
await run.cancel("not needed");       // from a client

try {
  await c.waitUntil(() => approvers.length >= 2);
} catch (e) {
  if (!(e instanceof s.Cancelled)) throw e;
  await c.rollback("cancelled");
}
```

```lua
c:saga(function()                          -- a cancel undoes its steps, and no pcall catches it
  c:reserve(items)
  c:wait_until(function() return #approvers >= 2 end)
end)
```

</details>

A cancelled run raises `Cancelled` where it waits, and a step already running is interrupted, its outcome dropped. A step its runtime cannot stop, a thread, ends at its next `s.heartbeat()`, which raises `Abandoned`. Undos are never cancelled. More in [cancellation](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-13-cancellation).

<p align="right"><a href="#top">back to top ↑</a></p>

## Live runs, history and retry

```python
async for info in sub.runs(checkout):        # pending, waiting on time or messages, blocked, every version
    print(info.run, info.version, info.waiting_on, info.due_at, info.error)

for event in await run.history():            # the events its replays read
    print(event.segment, event.at, event.kind, event.data)

try:
    await run.result()
except s.RunFailed:
    ...                                      # fix the code, or wait out the outage
    await run.retry()                        # recorded steps return their values, the failed step runs again

await run.retry(keep=3)                      # an ended run reset: its first 3 events kept, the rest run again

@s.workflow
async def refund(c: s.Context, order: str) -> None:
    if not await c.step("eligible", is_eligible, order):
        raise s.Fail("NotEligible", f"order {order} is past its refund window")   # ends the run failed
```

<details>
<summary>In Rust and TypeScript</summary>

```rust
use futures::TryStreamExt;

let mut runs = sub.runs(&checkout);
while let Some(info) = runs.try_next().await? {
    println!("{} {:?} {} {:?}", info.run, info.version, info.waiting_on, info.due_at);
}
for event in run.history().await? {
    println!("{} {} {} {}", event.segment, event.at, event.kind, event.data);
}
if run.result().await.is_err() {
    run.retry().await?;
}
run.retry().keep(3).await?;                  // an ended run reset

return Err(s::Error::fail("NotEligible", format!("order {order} is past its refund window")));
```

```ts
for await (const info of sub.runs(checkout)) console.log(info.run, info.version, info.waitingOn, info.dueAt);
for (const event of await run.history()) console.log(event.segment, event.at, event.kind, event.data);
try {
  await run.result();
} catch (e) {
  if (!(e instanceof s.RunFailed)) throw e;
  await run.retry();
}
await run.retry({ keep: 3 });                // an ended run reset

throw new s.Fail("NotEligible", `order ${order} is past its refund window`);
```

```lua
fail("NotEligible", "order " .. order .. " is past its refund window")   -- ends the run failed
```

</details>

A bug of the code, an exception it lets out or a change its history does not match, blocks the run instead of failing it. The steps that ended before an exception are recorded, so no try repeats them, and nothing of what the code did after them; a change that its history does not match records nothing. The worker logs a warning and tells its observer, `status` reads `blocked`, and `runs` lists the run with its error. The run is tried again with a backoff until a deploy fixes or rolls back the code, then goes on from those steps. One case asks more of the fix: a bug that left a saga has run its undos, so the fixed code must still leave that saga by a failure, or the run stays blocked with `NonDeterminism`. In a Lua script a bug undoes nothing, nor does a Wasm module that traps, and the corrected code goes on inside its saga.

A run fails only with an outcome Substantial recorded: a step out of attempts, a budget passed, a rollback, or `s.Fail`, which the code raises on purpose.

`runs` reads a workflow's queue, never its histories: ended runs are not listed, though one that just ended may be for a moment.

`retry` starts a new run of the chain that replays the failed one without its failure, so a payment that succeeded is not charged again and the failed step gets a fresh retry budget. `s.step_key()` stays the same. `retry(keep=n)` resets an ended run, completed, failed or cancelled, to its first `n` events of `history()` and runs the code live from there. More in [starting and following runs](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-17-starting-and-following-runs).

### Follow a run, or move it

Use a [typed projection](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#following-a-workflow) for the latest published value. Use `changes` with a saved cursor when you need to follow the events of a run. A snapshot and import let you resume a copy in another namespace.

```python
seen = await run.changes()                   # every event since the chain's first run
later = await run.changes(seen.cursor)       # what came since: a view reads only what is new

text = await run.snapshot()                  # the run, its messages and its open children, as JSON
await laptop.import_(text)                   # another namespace, on any store: a worker there goes on with it
```

<details>
<summary>In Rust and TypeScript</summary>

```rust
let seen = run.changes(None).await?;
let later = run.changes(Some(&seen.cursor)).await?;

let text = run.snapshot().await?;
laptop.import(&text).await?;
```

```ts
const seen = await run.changes();
const later = await run.changes(seen.cursor);

const text = await run.snapshot();
await laptop.import(text);
```

</details>

`changes` goes through the runs that a loop compressed, and says when a retry or a reset took back what a view already shows. `import` puts a copy back over the one it came from, and refuses, naming the event where they part, when both went on. More in [starting and following runs](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-17-starting-and-following-runs).

<p align="right"><a href="#top">back to top ↑</a></p>

## Versions

When a worker restarts, it runs your code against the calls already recorded. You can change how a step builds an image and keep its contract. Runs that already built one reuse their recorded result. Changing the order of workflow calls can break replay.

**For a replacement**, give the new workflow a different name. Register both functions on a worker and start new work with the new function and a fresh ID. Leave the original in place until its runs finish. No version numbers are required.

**For a long-lived run**, choose a point where the old workflow can hand over. Here the build service sends a digest. The review workflow takes responsibility for the approval. Both workflows return the same type to the client.

```python
@s.workflow
async def review_image(c: s.Context, image: str) -> str:
    while await c.receive("approved") != image:
        pass
    return image

@s.workflow
async def await_build(c: s.Context, repo: str) -> str:
    digest = await c.receive("built")
    await c.continue_as_new({"image": f"{repo}@{digest}"}, workflow=review_image)
    raise AssertionError("a handoff does not return")

# In your application, with an open client:
async with sub.worker([await_build, review_image], preset="service"):
    run = await sub.start(await_build, {"repo": "api"}, id="release-42")
    await run.send("built", "a42", id="build-1")
    await run.send("approved", "api@a42", id="approval-1")
    print(await run.result())  # api@a42
```

The handoff starts a fresh history and passes the input you supply. Unconsumed messages follow the chain. Pass any state you already took from messages explicitly. After a restart, `sub.run(await_build, "release-42")` still addresses that chain. Starting `review_image` with the same ID raises `RunExists`.

The original code must still replay up to the handoff. Inserting it before an already recorded step can itself cause `NonDeterminism`. For a running loop, one safe place is a new command on its existing message channel. Deploy the branch on every worker serving the loop before sending that command. [This test](https://github.com/zifeo/substantial/blob/main/python/tests/test_replay_tester.py) starts with two completed iterations, then deploys the handoff and checks that neither build runs twice.

**Before deploying**, replay the live runs of both names against the proposed code. The tester reads the store, runs workflow code in memory and executes no steps. This example uses an open client for the same local store as `url`.

```python
workflows = [await_build, review_image]
ids = {info.run for wf in workflows async for info in sub.runs(wf)}
if ids:
    reports = await s.testing.replay(url, workflows, runs=sorted(ids))
    for report in reports:
        if report.outcome == "diverged":
            raise RuntimeError(f"{report.run}: {report.error}")
```

Use the current `info.run` for replay. The original chain ID remains the client address. Replay checks only the calls already recorded. Test the first message after the handoff too, since the successor may have no history yet.

<details>
<summary>Small edits and numbered versions</summary>

For an extra call within an existing workflow, `c.patched` records the new path when first reached live. Older histories replay past the insertion on the old path. In a loop, the same patch ID can keep returning false on later messages in that run. Keep the old branch while older histories need it and keep the marker call while any history still contains it.

```python
if c.patched("fraud-check"):
    await c.step("fraud", check_fraud, order)
```

If clients must keep one workflow name, register both numbered definitions on the same worker. Start new orders with `checkout_v2`. Keep each implementation compatible with the histories recorded under its own version. The live listing for one name includes all versions, so give the tester both implementations.

```python
@s.workflow(name="checkout", version=2)
async def checkout_v2(c: s.Context, order: str, amount: int) -> dict: ...
```

In Rust, TypeScript and Luau

```rust
#[s::workflow(name = "checkout", version = 2)]
async fn checkout_v2(c: s::Context, input: Order) -> s::Result<Receipt> { ... }

if c.patched("fraud-check")? {
    check_fraud(order.clone()).await?;
}
```

```ts
const checkoutV2 = s.workflow("checkout", async (c, input: Order) => { ... }, { version: 2 });

if (c.patched("fraud-check")) await checkFraud(order);
```

```lua
-- The program gives the version: script.workflow("checkout").with_version(2)
if c:patched("fraud-check") then c:check_fraud(order) end
```

</details>

More in [workflows](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-5-workflows) and [testing](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-19-testing).

<p align="right"><a href="#top">back to top ↑</a></p>

## Cost, budgets and observing

```python
@s.step
async def summarize(text: str) -> str:
    reply = await llm.complete(text, idempotency_key=s.step_key())
    s.charge("USD", reply.cost_nano_usd)                 # this attempt's spend, integer nano-dollars
    return reply.text

@s.workflow(budget={"requests": 5_000, "USD": 2_000_000_000})   # each run: 5,000 store requests, $2
async def digest(c: s.Context, urls: list[str]) -> str:
    summary = await summarize(" ".join(urls))
    cost = await c.cost()                                # recorded, as c.now() is
    c.log.info("%d requests, %s", cost.requests, cost.amounts)
    return summary

def observe(event: s.Observed) -> None:                  # an s.StoreOp, s.Attempt, s.Replay or s.Scan
    print(event)                                         # forward to your metrics

sub = await s.Substantial.open("s3://s3.us-east-1.amazonaws.com/acme/prod?region=us-east-1", credentials="env",
                               prices=s.Prices("aws-s3-standard-us-east-1-2026-11-09"), observe=observe)
run = await sub.start(digest, {"urls": urls}, budget={"USD": 5_000_000_000})   # over the workflow's
```

<details>
<summary>In Rust, TypeScript and Lua</summary>

```rust
#[s::step]
async fn summarize(text: String) -> anyhow::Result<String> {
    let reply = llm::complete(&text, &s::step_key()).await?;
    s::charge("USD", reply.cost_nano_usd)?;
    Ok(reply.text)
}

#[s::workflow(budget = [("requests", 5_000), ("USD", 2_000_000_000)])]
async fn digest(c: s::Context, input: Digest) -> s::Result<String> {
    let summary = summarize(input.urls.join(" ")).await?;
    let cost = c.cost().await?;
    c.log.info(format!("{} requests, {:?}", cost.requests, cost.amounts));
    Ok(summary)
}

let sub = s::Substantial::open("s3://s3.us-east-1.amazonaws.com/acme/prod?region=us-east-1")
    .credentials(s::Credentials::Env)
    .prices(s::Prices::named("aws-s3-standard-us-east-1-2026-11-09")?)
    .observe(|event: &s::Observed| println!("{event:?}"))
    .await?;
let run = sub.start(&digest, input).budget([("USD", 5_000_000_000)]).await?;
```

```ts
const summarize = s.step("summarize", async (text: string) => {
  const reply = await llm.complete(text, { idempotencyKey: s.stepKey(), signal: s.stepSignal() });
  s.charge("USD", reply.costNanoUsd);                    // a bigint
  return reply.text;
});

const digest = s.workflow("digest", async (c, input: { urls: string[] }) => {
  const summary = await summarize(input.urls.join(" "));
  const cost = await c.cost();
  c.log.info(`${cost.requests} requests`, cost.amounts);
  return summary;
}, { budget: { requests: 5_000n, USD: 2_000_000_000n } });

const sub = await s.Substantial.open("s3://s3.us-east-1.amazonaws.com/acme/prod?region=us-east-1", {
  credentials: "env",
  prices: new s.Prices("aws-s3-standard-us-east-1-2026-11-09"),
  observe: (event) => console.log(event),
});
const run = await sub.start(digest, { urls }, { budget: { USD: 5_000_000_000n } });
```

```lua
local summary = c:summarize(table.concat(input.urls, " "))   -- the step charges, in the program
local cost = c:cost()
c:log("info", cost.requests .. " requests")
```

</details>

The core counts each run's store requests, the adapter's retries included, and with `prices` their money. Steps add what they charge, and children their totals.

A run past a limit of its budget raises `s.BudgetExceeded` where it waits or calls next, may still roll back or publish, and ends failed.

`observe` gets every store operation, step attempt, replay and scan, to feed any metrics system. More in [cost and charges](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-27-cost-and-charges), [budgets](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-28-budgets) and [observing](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-29-observing).

<p align="right"><a href="#top">back to top ↑</a></p>

## How it works

- **Embedded coordination.** Workers and clients coordinate through the store alone, with six operations: an exclusive create, a compare-and-set naming an ETag, a get, a list, a delete, and an expiry in days that every write carries.
- **One head per chain.** A chain of runs is one object, its head, rewritten at every commit only if it is still the value its writer read, so of two workers racing on a run one wins. A worker leases a run in its head before it runs a step, and finds due runs, timers and messages by listing the entries of each workflow it serves, one prefix per workflow. Every run stays readable by its id, the runs a chain continued from in archives.
- **Checked at open.** Opening a namespace refuses a store that accepts two creates of one key, writes under an ETag that is not the key's, or brings a deleted key back, as an S3-compatible store ignoring conditional writes would.
- **Removed by the store.** An ended run expires with its retention: S3 lifecycle rules, Redis expiries and the daily sweep of a file or SQL store remove it, so a namespace stops growing. On a versioned bucket, old versions stay until a rule of yours removes them. Values are stored as they are, so use the store's encryption, and give write access only to processes you trust with every run. A namespace is not an archive: keep what must last, such as a job's outcome, in your own storage, and large data such as audio in your own bucket, its key in the run.
- **What it costs.** On S3 a run costs its requests: a commit is one write of its head, a wakeup one read. An idle worker of the `service` preset lists each workflow it serves every 30 s, $0.43 a month per workflow. The per-verb counts and the monthly cost of typical workflows are in [the architecture](https://github.com/zifeo/substantial/blob/main/docs/architecture.md).
- **One core.** The protocol lives in a core compiled to WebAssembly, with no I/O, clock or randomness of its own. Every host loads the same module and only runs your code and talks to the store, so a namespace can be shared by workers and clients in all three languages.

```mermaid
flowchart LR
  subgraph P["Your processes, in Rust, Python or TypeScript"]
    C["Clients<br/>start, send, result"]
    W["Workers<br/>run workflows and steps"]
  end
  S[("Store<br/>memory, directory, SQLite,<br/>Postgres, Redis or S3")]
  C <-->|"create, compare-and-set,<br/>get, list, delete"| S
  W <-->|"create, compare-and-set,<br/>get, list, delete"| S
```

A wakeup, as one worker sees it:

```mermaid
sequenceDiagram
  participant W as Worker
  participant S as Store
  W->>S: list the due runs of a workflow
  W->>S: lease the run in its head
  W->>W: replay the function from its first line
  Note over W: recorded steps return their values, nothing runs again
  W->>W: run the first step with no record
  W->>S: commit the head, only if it is still the value read
```

What each verb does to the store, its round trips, its failure behaviour and its monthly cost on S3 are in [the architecture](https://github.com/zifeo/substantial/blob/main/docs/architecture.md). The store contract and the core's boundary are in [the reference](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-22-for-implementers).

<p align="right"><a href="#top">back to top ↑</a></p>

## Reference

| What | Where |
| --- | --- |
| Every call in Rust, Python and TypeScript | [Actions in each host](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-21-actions-in-each-host) |
| Every interface, numbered | [The reference](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md) |
| Worker inside a web service on several pods | [The integration guide](https://github.com/zifeo/substantial/blob/main/docs/integration.md) |
| Tests on a virtual clock | [The testing guide](https://github.com/zifeo/substantial/blob/main/docs/testing.md) |
| Store operations and monthly cost on S3 | [The architecture](https://github.com/zifeo/substantial/blob/main/docs/architecture.md) |
| Why Wasm workflows work as they do | [The Wasm workflow notes](https://github.com/zifeo/substantial/blob/main/docs/decisions/wasm-workflows.md) |
| Why scripts work as they do | [The script notes](https://github.com/zifeo/substantial/blob/main/docs/decisions/script-workflows.md), and [those of Luau](https://github.com/zifeo/substantial/blob/main/docs/decisions/luau-workflows.md) |

| Store URL | Credentials |
| --- | --- |
| `s3://<endpoint>/<bucket>/<ns>?region=<r>` | `"env"` (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`), `s.Credentials(...)`, or a function |
| `postgres://<host>:<port>/<database>/<ns>?tls=on&standby=none&connections=10` | `"env"` (`PGUSER`, `PGPASSWORD`), a password with its user name, or a function |
| `redis://`, `redis+sentinel://`, `redis+cluster://` | none, `"env"` (`REDIS_PASSWORD`, `REDIS_USERNAME`), a password, or a function |
| `memory://<ns>`, `file:<path>`, `sqlite:<path>` | none |

| Errors | Raised when |
| --- | --- |
| `ValueTooLarge` | a value passes 64 MiB |
| `StepFailed` | a step is out of attempts, or raised `Permanent`; `cause` is the last attempt's failure |
| `StepTimeout` | an attempt passes its timeout: the `cause` of a `StepFailed` |
| `WaitTimeout` | a `receive` or a `result` with a timeout passes it; `blocked` holds the error of a blocked run |
| `RunBlocked` | `result(raise_on_block=True)` of a run a bug of its code blocks |
| `NotAtRest` | a `snapshot` or an `import` of a chain that a worker holds |
| `ImportRefused` | an `import` over a copy that did something else since; `apart` says where they part |
| `RunEnded` | a message or a cancel is sent to a run that ended |
| `RunNotFound` | no run has this id |
| `RunExists` | `start` uses an id taken by another workflow, version, input or budget, or `sub.schedule` a new version without `upgrade` |
| `RunFailed` | `result()` of a run that failed or was cancelled |
| `Cancelled` | a cancelled run waits |
| `Abandoned` | a step in a thread reaches `s.heartbeat()` after its attempt was abandoned |
| `BudgetExceeded` | a run passes a limit of its budget |
| `StoreError` | the store failed after the retries |
| `ConfigError` | a setting, a URL or a store that cannot be used |
| `WasmTrap` | a Wasm module traps or passes its memory or time |

Every error is in [the reference](https://github.com/zifeo/substantial/blob/main/docs/interfaces.md#i-20-errors).

| Worker setting | Overrides the preset's |
| --- | --- |
| `concurrency`, `max_idle`, `shutdown_grace`, `claim_ttl`, `continue_as_new_after`, `step_timeout`, `retention`, `linger`, `lingering` | value, by name, in `sub.worker(...)` |

Defaults stated above: step attempt timeout 5 minutes, retention 30 days, `backfill` 5, `lingering` 1,000, takeover of a crashed worker's runs within 35 seconds.

<p align="right"><a href="#top">back to top ↑</a></p>

## Development

`mise install` installs the toolchain CI runs, as `mise.toml` and `mise.lock` pin it.

```sh
cargo test --workspace
uv run pytest
npm ci && npm run check && npm test
```

The tests run against every store, S3 on a local RustFS, Redis on Valkey standalone, with Sentinel and as a cluster, and Postgres with a synchronous standby, all in `dev/compose.yaml`. Start them first: a test whose store does not answer fails, none is skipped.

```sh
docker compose -f dev/compose.yaml up -d --wait
guestbox/guests/build.sh   # once, for the engines of Python and of the shell, which git does not hold
cargo test --workspace --all-features  # with a C compiler; or uv run pytest, or npm test
```

`dev/stores.env` gives the tests of every host and `dev/cross` the URL and test credentials of each store; a variable set in the environment wins over its line there. The Rust tests of a Redis, SQLite or Postgres store need its feature. `cargo test -p substantial --no-default-features` runs the memory and directory stores alone, with no store to start.

Each host has two examples on a file or memory store, `first_workflow` and `backup`: `cargo run -p substantial --example first_workflow -- /tmp/demo`, `uv run python/examples/first_workflow.py /tmp/demo-py`, `node --conditions=substantial-source typescript/examples/first_workflow.ts /tmp/demo-ts`.

`rust/wasm`, `rust/proto`, `rust/redis` and `rust/sql` are symlinks to the folders of the same name at the root, so that the published crate carries them. `npm run gen` regenerates the TypeScript protobuf code from `proto/`.

<p align="right"><a href="#top">back to top ↑</a></p>

## License

[MPL-2.0](https://github.com/zifeo/substantial/blob/main/LICENSE)
