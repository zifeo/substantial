//! A Wasm workflow that fails as its input names: values JSON cannot hold at each crossing, a step's
//! errors, retryable or not, and a failure of its own.

// A native link would miss the host's imports, so a native build holds nothing.
#![cfg(target_family = "wasm")]

use std::ops::ControlFlow::{Break, Continue};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use substantial as s;

#[derive(Deserialize)]
struct Input {
    failure: String,
}

const TWICE: s::Retry = s::Retry {
    max_attempts: 2,
    initial: std::time::Duration::from_millis(1),
    max: std::time::Duration::from_millis(1),
    multiplier: 1.0,
    deadline: None,
};

#[s::step(retry = TWICE)]
async fn echo(x: f64) -> Result<f64, std::io::Error> {
    Ok(x)
}

#[s::step(retry = TWICE)]
async fn not_a_number() -> Result<f64, std::io::Error> {
    Ok(f64::NAN)
}

#[s::step(retry = TWICE)]
async fn failing() -> Result<(), std::io::Error> {
    Err(std::io::Error::other("failing"))
}

#[s::step(retry = TWICE)]
async fn permanent() -> Result<(), s::Permanent> {
    Err(s::Permanent::new("permanent"))
}

#[s::step(retry = TWICE)]
async fn wrapped() -> anyhow::Result<()> {
    Err(s::Permanent::new("permanent").into())
}

#[s::step]
async fn ready() -> anyhow::Result<Option<u32>> {
    Ok(Some(1))
}

/// The state of a loop.
#[derive(Serialize, Deserialize)]
struct Held {
    x: f64,
}

/// Not a whole number of milliseconds.
const FRACTION: Duration = Duration::from_micros(1500);

#[s::step(timeout = FRACTION)]
async fn hasty() -> anyhow::Result<()> {
    Ok(())
}

#[s::workflow]
async fn failures(c: s::Context, input: Input) -> s::Result<f64> {
    match input.failure.as_str() {
        "nan-result" => Ok(f64::NAN),
        "nan-message" => c.send(c.chain(), "x", f64::NAN).await.map(|()| 0.0),
        "huge-published" => c.publish("k", 1u64 << 60).map(|()| 0.0),
        "nan-arguments" => echo(f64::NAN).await,
        "nan-value" => not_a_number().await,
        "step-error" => failing().await.map(|()| 0.0),
        "step-permanent" => permanent().await.map(|()| 0.0),
        "step-wrapped" => wrapped().await.map(|()| 0.0),
        "fraction-sleep" => c.sleep(FRACTION).await.map(|()| 0.0),
        "fraction-receive" => c.receive("never").timeout(FRACTION).await,
        "fraction-wait" => (c.wait_until(|| true).timeout(FRACTION).await).map(|_| 0.0),
        "fraction-step" => hasty().await.map(|()| 0.0),
        "fraction-every" => {
            let poll = c.poll_step(ready).every(FRACTION);
            poll.timeout(s::seconds(1)).await.map(|_| 0.0)
        }
        "fraction-timeout" => {
            let poll = c.poll_step(ready).every(s::seconds(1));
            poll.timeout(FRACTION).await.map(|_| 0.0)
        }
        // A state JSON cannot hold, between two turns.
        "nan-state" => {
            let turn = |_, held: Held| async move {
                Ok(match held.x.is_nan() {
                    true => Break(Held { x: 1.0 }),
                    false => Continue(Held { x: f64::NAN }),
                })
            };
            Ok(c.iterate(Held { x: 0.0 }, turn).await?.x)
        }
        "own-failure" => Err(s::Error::Fail(s::Failure {
            kind: "Mine".into(),
            message: "mine".into(),
            retryable: false,
            details: Some(serde_json::json!({ "why": "mine" })),
        })),
        other => Err(s::Error::InvalidArgument(format!("no failure {other}"))),
    }
}

s::export!(
    failures,
    steps = [
        echo,
        not_a_number,
        failing,
        permanent,
        wrapped,
        ready,
        hasty
    ]
);
