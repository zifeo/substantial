//! A schedule, whose one source builds both ways: natively, a workflow of the host, and for wasm32,
//! a Wasm workflow. `rust/tests/wasm.rs` serves both, and a script of the same calls.

use std::ops::ControlFlow;

use substantial as s;

#[s::step]
async fn note(at: i64) -> Result<i64, std::io::Error> {
    Ok(at)
}

/// Runs until noon, UTC.
#[s::workflow]
pub async fn ticking(c: s::Context) -> s::Result<String> {
    c.schedule(|c, at| async move {
        let at = note(at.timestamp_millis()).await?;
        c.publish("last", at)?;
        Ok(match at % 86_400_000 >= 43_200_000 {
            true => ControlFlow::Break(()),
            false => ControlFlow::Continue(()),
        })
    })
    .await?;
    Ok("noon".into())
}

s::export!(ticking, steps = [note]);
