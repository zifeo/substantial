//! A loop with children, waits and a continuation, whose one source builds both ways: natively, a
//! workflow of the host, and for wasm32, a Wasm workflow. `rust/tests/wasm.rs` serves both, and a
//! script of the same calls, and has each go on from what the others recorded.

use std::ops::ControlFlow;

use serde::{Deserialize, Serialize};
use substantial as s;

#[derive(Clone, Deserialize, Serialize)]
pub struct Input {
    pub turns: u32,
    pub again: bool,
}

#[derive(Deserialize, Serialize)]
pub struct Ask {
    pub ask: String,
}

#[derive(Default, Deserialize, Serialize)]
struct State {
    turn: u32,
    long: String,
    notes: Vec<String>,
}

#[derive(Deserialize, Serialize)]
pub struct Output {
    notes: Vec<String>,
    long: String,
    paid: bool,
}

#[s::step]
async fn look(turn: u32) -> Result<String, std::io::Error> {
    Ok(format!("seen {turn}"))
}

/// Answers at once, but for `slow`, which waits for a message.
pub fn scout() -> s::Workflow<String> {
    s::Workflow::new("scout", |c: s::Context, input: Ask| async move {
        match input.ask.as_str() {
            "slow" => c.receive("answer").await,
            ask => Ok(format!("{ask} found")),
        }
    })
}

async fn turn(
    c: s::Context,
    mut state: State,
    Input { turns, again }: Input,
) -> s::Result<ControlFlow<State, State>> {
    state.turn += 1;
    let ask = |ask: &str| {
        let id = format!("{}.{again}.{}.{ask}", c.chain(), state.turn);
        c.start(&scout(), Ask { ask: ask.into() }).id(&id)
    };
    if state.turn == 1 {
        state.long = ask("long").await?.chain().to_owned();
    }
    let seen = look(state.turn).await?;
    let (fast, slow) = (ask("fast").await?, ask("slow").await?);
    let (a, b) = (fast.clone(), slow.clone());
    c.wait_until(move || a.done() || b.done()).await?;
    slow.cancel("the other answered").await?;
    let lost = match slow.result().await {
        Err(s::Error::RunFailed { status, .. }) => status.to_string(),
        other => format!("{:?}", other.is_ok()),
    };
    let late = c.wait_until(|| false).timeout(s::seconds(1)).await?;
    let found = c.result::<String>(fast.chain()).await?;
    let none = matches!(
        c.child::<String>("nobody").await,
        Err(s::Error::RunNotFound { .. })
    );
    (state.notes).push(format!("{seen}, {found}, {lost}, {late}, {none}"));
    c.publish("notes", &state.notes)?;
    Ok(match state.turn == turns {
        true => ControlFlow::Break(state),
        false => ControlFlow::Continue(state),
    })
}

#[s::workflow]
pub async fn searching(c: s::Context, input: Input) -> s::Result<Output> {
    let given = input.clone();
    let first = State::default();
    let end = (c.iterate(first, |c, state| turn(c, state, given.clone()))).await?;
    if input.again {
        let next = Input {
            turns: 1,
            again: false,
        };
        return Err(c.continue_as_new(next).await);
    }
    let long = c.child::<String>(&end.long).await?.result().await?;
    let paid = c.cost().await?.requests > 0;
    Ok(Output {
        notes: end.notes,
        long,
        paid,
    })
}

s::export!(searching, steps = [look]);
