//! A Wasm workflow of every verb a Wasm workflow has, whose history a script of the same calls goes on
//! from, and the other way round (`rust/tests/wasm.rs`).

// A native link would miss the host's imports, so a native build holds nothing.
#![cfg(target_family = "wasm")]

use serde::{Deserialize, Serialize};
use substantial as s;

#[derive(Deserialize)]
struct Input {
    name: String,
}

#[derive(Serialize)]
struct Output {
    greeting: String,
    word: String,
    late: bool,
    patched: bool,
    drawn: bool,
}

#[s::step]
async fn greet(name: &str) -> Result<String, std::io::Error> {
    Ok(format!("hello {name}"))
}

#[s::workflow]
async fn shared_verbs(c: s::Context, input: Input) -> s::Result<Output> {
    let before = c.now().await?;
    c.sleep(s::seconds(1)).await?;
    c.sleep_until(before + s::seconds(2)).await?;
    c.publish("at", 1)?;
    let patched = c.patched("new")?;
    let late = c.receive::<String>("none").timeout(s::seconds(1)).await;
    let late = matches!(late, Err(s::Error::WaitTimeout));
    c.send(c.chain(), "word", "sent").id("w").await?;
    let drawn = c.random().await? < 1.0 && c.uuid().await?.len() == 36;
    let greeting = greet(&input.name).await?;
    let word = c.receive::<String>("word").await?;
    Ok(Output {
        greeting,
        word,
        late,
        patched,
        drawn,
    })
}

s::export!(shared_verbs, steps = [greet]);
