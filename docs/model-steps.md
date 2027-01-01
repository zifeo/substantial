# Calling a model from a step

A workflow sends a ticket reference to a step. The worker checks access to the referenced revision, loads the ticket, calls its own client and validates the response. The workflow uses only the validated value. This keeps the model, router, credentials and timeouts in the worker.

Keep prompts, raw responses, provider errors and secrets out of recorded arguments, results, logs and error messages. A script running in Guestbox can call only the operations its host exposes.

## Rust

Here the application supplies an asynchronous function that loads a ticket and returns a risk score. The worker checks the range. The workflow decides which scores need a human review.

```rust
use std::future::Future;
use substantial::script::{Kit, Language};

fn install<L, F, Fut>(kit: Kit<L>, score: F) -> Kit<L>
where
    L: Language,
    F: Fn(String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = anyhow::Result<f64>> + Send + 'static,
{
    kit.step("risk_v1", move |reference: String| {
        let pending = score(reference);
        async move {
            let p = pending.await.map_err(|_| anyhow::anyhow!("NoDecision"))?;
            anyhow::ensure!((0.0..=1.0).contains(&p), "InvalidProbability");
            Ok(p)
        }
    })
}
```

Call `install` with the kit for the script's language. Use `kit.write_types("scripts")?` to write the editor definitions.

| Script | Workflow call | Generated method |
| --- | --- | --- |
| Luau | `local p = c:risk_v1(input.ref)` | `risk_v1: (self: Context, arg1: string) -> number` |
| JavaScript | `const p = await c.risk_v1(input.ref)` | `risk_v1(arg1: string): Promise<number>` |
| Python | `p = await c.risk_v1(input["ref"])` | `def risk_v1(self, arg1: str, /) -> Future[float]` |

### What the kit checks

`step` and `step_with` infer a method when every argument and the success value is a supported scalar. They name positional arguments `arg1` through `arg6`. Rust aliases work too.

| Rust | Luau | TypeScript | Python |
| --- | --- | --- | --- |
| `String`, `char`, returned `&'static str` | `string` | `string` | `str` |
| `bool` | `boolean` | `boolean` | `bool` |
| Integer primitives | `number` | `number` | `int` |
| `f32`, `f64` | `number` | `number` | `float` |
| `()` | `nil` | `null` | `None` |
| `Option<T>` for a scalar | `T?` | `T \| null` | `T \| None` |

Missing arguments arrive as JSON null. Rust still checks the exact argument type, including integer ranges. With a custom Serde type the default method is dynamic. Use `.types(...)` and `.signature(...)` for records, enums and other application types. The editor trusts those declarations. Validate their shape in the application.

A manual signature may name parameters. The kit compares simple scalar parameter lists and scalar returns in the forms above with the Rust types, including when the signature comes first. Declaring a Rust string result as `number` fails configuration. A dynamic `serde_json::Value` declared as a number must serialize to a number. Returning `"0.25"` instead gives the step a non-retryable `Json` failure before it records a success. An incompatible result already in history blocks replay before the script can use it. Check open runs with `run.try_with` when changing a type.

Run the [shared contract tests](../rust/tests/scripts/contract.rs) from the repository root. The second command also exercises the editor definitions with `tsc` and `ty` on the path.

```sh
cargo test -p substantial --no-default-features --features testing,luau-types,javascript-runner,python-runner --test scripts contract::
cargo test -p substantial --no-default-features --features testing,luau-types,javascript-runner,python-runner --test scripts contract::external_type_checkers -- --ignored
```

## TypeScript

The application supplies `classify`, which checks access and calls the client. It returns the proposed destination as an unknown value. The worker accepts two exact strings. An invalid or unavailable answer goes to review.

```ts
import * as s from "substantial";

type Desk = "support" | "billing";
declare function classify(ref: string, signal: AbortSignal): Promise<unknown>;

const route = s.step("route_v1", async (ref: string): Promise<Desk> => {
  try {
    const desk = await classify(ref, s.stepSignal());
    if (desk === "support" || desk === "billing") return desk;
  } catch {
    // Keep client errors out of the history.
  }
  throw new s.Permanent("NoRoute");
});

const triage = s.workflow("triage", async (_c, { ref }: { ref: string }) => {
  try {
    return await route(ref);
  } catch (e) {
    if (e instanceof s.StepFailed) return "review" as const;
    throw e;
  }
});
```

## Python

Use the same two destinations. The application supplies an asynchronous `classify(ref)` that returns the proposed destination. The type annotation describes the validated result.

```python
from typing import Literal
import substantial as s

type Desk = Literal["support", "billing"]

@s.step
async def route_v1(ref: str, /) -> Desk:
    try:
        desk = await classify(ref)
    except Exception:
        raise s.Permanent("NoRoute") from None
    if desk == "support":
        return "support"
    if desk == "billing":
        return "billing"
    raise s.Permanent("NoRoute")

@s.workflow
async def triage(c: s.Context, ref: str) -> Desk | Literal["review"]:
    try:
        return await route_v1(ref)
    except s.StepFailed:
        return "review"
```

## Retries and replay

Choose one place to retry requests. The routing examples send failures to review. A recorded success replays locally. A crash between a billable request and its recording can repeat the request. Pass a stable step key to the client if the service supports deduplication. Version the operation when the answer's meaning or format changes.
