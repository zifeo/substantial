//! Handlers, polls, sagas and a rollback, whose one source builds both ways: natively, a workflow
//! of the host, and for wasm32, a Wasm workflow. `rust/tests/wasm.rs` serves both, and a script of
//! the same calls, and has each go on from what the others recorded.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use serde::{Deserialize, Serialize};
use substantial as s;

#[derive(Deserialize)]
pub struct Input {
    /// Reserved, then rolled back with the rest.
    pub last: Option<String>,
}

#[derive(Serialize)]
pub struct Output {
    items: Vec<String>,
    found: Option<String>,
    never: Option<String>,
    failed: String,
    charged: Option<String>,
}

type Done<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

#[s::step(undo = release)]
async fn reserve(item: &str, n: u32) -> Done<String> {
    s::charge("USD", 5)?;
    Ok(format!("{n} {item}"))
}

async fn release(kept: String, item: &str, n: u32) -> Done<()> {
    match item != "piano" && kept == format!("{n} {item}") {
        true => Ok(()),
        false => Err(format!("{kept} stays").into()),
    }
}

const TWICE: s::Retry = s::Retry {
    max_attempts: 2,
    initial: s::seconds(1),
    max: s::seconds(1),
    multiplier: 1.0,
    deadline: Some(s::minutes(5)),
};

#[s::step(retry = TWICE, timeout = s::minutes(1), heartbeat_timeout = s::seconds(30))]
async fn pay(amount: u32) -> Done<u32> {
    s::heartbeat()?;
    Err(format!("{amount} declined").into())
}

#[s::step]
async fn ready(tries: u32) -> Done<Option<String>> {
    Ok((tries == 2).then(|| "ready".to_owned()))
}

async fn order(c: s::Context) -> s::Result<u32> {
    reserve("chairs", 4).await?;
    (c.saga(|_| async { reserve("tables", 1).await })).await?;
    // The second goes later: two steps that end together are recorded in either order.
    let later = async {
        c.sleep(s::seconds(1)).await?;
        reserve("rugs", 1).await
    };
    let (a, b) = futures::future::join(reserve("lamps", 2), later).await;
    a?;
    b?;
    pay(9).await
}

#[s::workflow]
pub async fn ordering(c: s::Context, input: Input) -> s::Result<Output> {
    let (items, closed) = (s::Var::new(Vec::<String>::new()), s::Var::new(false));
    let handlers = s::Handlers::new()
        .on("add", items.handler(|items, item: String| items.push(item)))
        .on("close", closed.handler(|closed, how: bool| *closed = how));
    c.handle_all(handlers)?;
    c.wait_until(closed.check(|closed| *closed)).await?;
    c.log.info("closed");

    let tries = Arc::new(AtomicU32::new(0));
    let found = c.poll_step(move || ready(tries.fetch_add(1, Ordering::Relaxed)));
    let found = found.every(s::seconds(10)).timeout(s::minutes(1)).await?;
    let never = c.poll_step(|| ready(0));
    let never = never.every(s::seconds(10)).timeout(s::seconds(15)).await?;

    let failed = match c.saga(order).await {
        Err(s::Error::StepFailed { cause, .. }) => cause.message,
        other => format!("{:?}", other.is_ok()),
    };
    if let Some(last) = input.last {
        reserve(&last, 1).await?;
        return Err(c.rollback("no room").await);
    }
    let cost = c.cost().await?;
    Ok(Output {
        items: items.get(),
        found,
        never,
        failed,
        charged: cost.amounts.get("USD").map(u64::to_string),
    })
}

s::export!(ordering, steps = [reserve, pay, ready]);
