//! The verbs of the host whose body is the script's.

use std::sync::Arc;

use serde_json::Value;
use substantial::{Context, Error, Result};

use super::time;
use crate::drive::Shared;
use crate::loops::Inside;

/// What a script says of the turn of a loop, or of a saga, that it took.
pub(crate) enum Next {
    Continue(Value),
    Break,
    Failed(Error),
}

pub(super) async fn iterate(
    ctx: Context,
    first: Value,
    upgrade: bool,
    inside: Inside<Next>,
) -> Result<Value> {
    use std::ops::ControlFlow::{Break, Continue};
    let inside = &inside;
    let looped = ctx.iterate(first, |_, state: Value| async move {
        match inside.turn(state).await {
            Next::Continue(state) => Ok(Continue(state)),
            Next::Failed(e) => Err(e),
            Next::Break => Ok(Break(Value::Null)),
        }
    });
    match upgrade {
        true => looped.upgrade().await,
        false => looped.await,
    }
}

pub(super) async fn fires(ctx: Context, upgrade: bool, inside: Inside<Next>) -> Result<Value> {
    use std::ops::ControlFlow::{Break, Continue};
    let inside = &inside;
    let looped = ctx.schedule(|_, at| async move {
        match inside.turn(time(at)).await {
            Next::Continue(_) => Ok(Continue(())),
            Next::Failed(e) => Err(e),
            Next::Break => Ok(Break(())),
        }
    });
    match upgrade {
        true => looped.upgrade().await?,
        false => looped.await?,
    }
    Ok(Value::Null)
}

pub(super) async fn saga(
    around: Context,
    shared: Arc<Shared>,
    key: u64,
    inside: Inside<Next>,
) -> Result<Value> {
    let ended = around.saga(|scoped| {
        shared.state().sagas.insert(key, scoped);
        async move {
            match inside.turn(Value::Null).await {
                Next::Failed(e) => Err(e),
                _ => Ok(Value::Null),
            }
        }
    });
    let ended = ended.await;
    shared.state().sagas.remove(&key);
    ended
}
