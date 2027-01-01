# Entities

Use a workflow for one review. Use an entity to remember which revision of a repository can be approved across reviews. The caller binds a name and a business key in an opened namespace. Binding does no I/O.

A **query** projects a single committed snapshot. It can return a field, a derived value or the state itself. Before the first command it sees the initial state. Changes to its local copy are discarded.

A **command** applies a synchronous function to a private copy of that state and returns a value. The store commits the new state and reply together. Competing writers can calculate concurrently. Only one can commit against a given revision. Other writers read again and recalculate, up to 64 attempts. Different keys proceed independently. The commit order can differ from the order clients started their calls.

The calling client executes the code. It needs access to the store and the definition. There is no worker, mailbox, remote dispatch, persistent process or idle polling for these calls. Use a trusted client and keep the handlers deterministic. Keep network calls, expensive work, clocks and other effects outside the calculation.

## The same counter in three hosts

Each example adds two to one key with request ID `invoice/credit/0`. Running all three against the same namespace applies the increment once. All three return the same original reply, even if a later command changed the total.

### TypeScript

```ts
const counter = s.entity("counter", {
  initial: () => ({ total: 0 }),
  commands: {
    add(state, n: number) {
      state.total += n;
      return state.total;
    },
  },
  queries: { total: state => state.total },
});
const account = sub.entity(counter, "customer-42");
const reply: number = await account.withId("invoice/credit/0").add(2);
const current: number = await account.total();
```

### Python

```python
def add(state: dict[str, int], n: int) -> int:
    state["total"] += n
    return state["total"]

counter = s.entity(
    "counter",
    lambda: {"total": 0},
    commands={"add": add},
    queries={"total": lambda state: state["total"]},
)
account = sub.entity(counter, "customer-42")
reply = await account.add(2, request_id="invoice/credit/0")
current = await account.total()
```

For static checking, use `await account.call(add, 2, request_id="invoice/credit/0")`. This form takes a uniquely registered function and preserves its argument and result types.

### Rust

```rust
use serde::{Deserialize, Serialize};
use substantial as s;

#[derive(Default, Serialize, Deserialize)]
struct Counter {
    total: i64,
}

async fn credit(sub: &s::Substantial) -> s::Result<(i64, i64)> {
    let counter = s::entity("counter", Counter::default)?;
    let account = sub.entity(&counter, "customer-42")?;
    let reply = account.with_id("invoice/credit/0")?
        .command("add", 2_i64, |state, n| {
            state.total += *n;
            Ok(state.total)
        }).await?;
    let current = account.query(|state| state.total).await?;
    Ok((reply, current))
}
```

## Calling from a workflow

Perform the call **inside a step**. Give each business operation a unique ID and keep it across retries. A query made in a step returns its recorded value on replay. Run a new step for a fresh reading.

```ts
const credit = s.step("credit", async (creditId: string, amount: number) => {
  return account.withId(creditId).add(amount);
});
```

Use `s.stepKey()` alone only if run IDs are unique for the lifetime of the entity and the step issues one command on that key. Reusing a run ID after workflow retention can reproduce the same step key and recover an earlier reply. For several commands, include a distinct stable suffix per operation.

A command without an explicit ID gets a fresh ID per call. Reuse an explicit ID when retrying after a timeout, process failure or store error. The same ID with a different command or canonical input raises `InvalidArgument`. The reply is the original value, including `false` or `null`. An exception before the write leaves the state unchanged. After an ambiguous write failure, retry with the same ID to learn the outcome.

## Shared format and lifetime

The stored document can nest at most 127 JSON arrays or objects along any path. This leaves 126 levels for state and 124 for command inputs and replies. All hosts check the limit before committing a change so another host can read it.

- Use the same initial value, state schema, command names, input and result types in each host. The caller owns compatibility. An incompatible state schema needs a separate name and an explicit migration.
- Names and keys use the run ID alphabet. Command names use the step name alphabet. Use simple identifiers across SDKs. Pass zero or one JSON input, wrapping multiple fields in an object. Entities use canonical JSON. State is limited to 1 MiB and a command receipt including its input and reply to 64 KiB.
- The namespace holds `entities/v1/n-{name}/k-{key}/head`. Its fields are `revision`, `state` and `recent`. Revision increases on every successful command, including one that leaves the state unchanged. Each receipt records `id`, `command`, `input` and `result`. The ID is the lowercase SHA-256 digest of the nonempty UTF-8 request ID, which can include path separators.
- The last 32 receipts stay in the head. Before evicting the oldest, a writer creates its immutable copy at `r-{id}` beside the head. A crash here can leave a redundant copy of an already committed reply. An unsuccessful proposed command never gets archived. Both kinds of objects outlive workflow retention and have no automatic expiry. Stored receipts grow with the number of commands. Keep sensitive data out of them and use references to larger values.

### Retention on S3

The revision counts commits. A query reads the current head, which replaces the previous state. Receipts support retries and cannot reconstruct past states. Keep current entity objects outside expiration rules. Deleting a receipt makes a later retry look like a new command. Workflow retention tags apply separately.

In a versioned bucket, each replacement can retain a noncurrent copy of the head. Set a retention policy for **noncurrent versions** according to your recovery needs. This is separate from the live receipt archive.

## S3 requests

Each direct call sends zero workflow messages. The table counts requests after opening the namespace. Estimates use the SDK's `aws-s3-standard-us-east-1-2026-11-09` price table, before storage, transfer, retries, versioning and additional workflow costs. A conditional create or replacement counts as a PUT. The observer reports actual attempts. A workflow's own history and budget do not include storage operations performed by an embedded client in the step body.

| Operation | GET | PUT attempts | USD per million operations |
| --- | ---: | ---: | ---: |
| Query or retry of a recent reply | 1 | 0 | 0.40 |
| Reusing a recent ID with different input | 1 | 0 | 0.40 |
| New command, first 32 | 1 | 1 | 5.40 |
| Command 33, first archive | 1 | 2 | 10.40 |
| New command after that | 2 | 2 | 10.80 |
| Retry of an archived reply | 2 | 0 | 0.80 |

Two commands against the same revision can take three GETs and three PUT attempts in the first 32 commits. The losing writer reads again and commits its recalculation. Two keys need only two GETs and two PUTs in total under the same conditions. An S3-compatible service can charge differently for failed conditions.

From the repository root with the test store running, the Node dependencies installed and the Python environment active, run `node dev/cross/entity-cost.mjs`. It creates a fresh test namespace, passes one entity between TypeScript, Rust and Python, checks the recorded replies and prints each phase's requests and estimated cost in nano-USD. The namespace setup line is separate. See the [entity decisions](decisions/entities.md).
