//! New code tried on a recorded history: replayed against a run machine that compares what each
//! call gives, up to where the history ends. No step runs and nothing is written.

use std::task::Poll;

use prost::Message;

use crate::client::Trial;
use crate::clock::Clock;
use crate::core::{Core, RunMachine};
use crate::error::{Error, Failure, Result};
use crate::proto::boundary::v1::{self as b, next::Next};
use crate::proto::layout::v1 as layout;
use crate::settings::Settings;
use crate::store::Store;
use crate::workflow::executor::Executor;
use crate::workflow::scheduler::Shared;
use crate::workflow::{Context, Untyped};

/// The head of `chain`, read once.
async fn head(store: &dyn Store, chain: &str) -> Result<Option<layout::Head>> {
    let key = format!("runs/{chain}");
    let read = store.get(&key).await;
    let Some(object) = read.map_err(|e| Error::StoreError(e.message))? else {
        return Ok(None);
    };
    let run =
        layout::Run::decode(object.bytes).map_err(|e| Error::LayoutError(format!("{key}: {e}")))?;
    match run.kind {
        Some(layout::run::Kind::Head(head)) => Ok(Some(head)),
        _ => Err(Error::InvalidArgument(format!(
            "{chain} is a later run of a chain, not a chain"
        ))),
    }
}

/// Replays the last run of `chain` with `workflow`; `None` without such a chain.
pub(crate) async fn trial(
    core: &Core,
    store: &dyn Store,
    chain: &str,
    workflow: &Untyped,
    settings: &Settings,
) -> Result<Option<Trial>> {
    let Some(head) = head(store, chain).await? else {
        return Ok(None);
    };
    let start = (head.start.clone())
        .ok_or_else(|| Error::LayoutError(format!("runs/{chain}: a head without a start")))?;
    // § one ct30ppb06.b@swq5s
    if start.workflow != workflow.name() {
        return Err(Error::InvalidArgument(format!(
            "{chain} is a run of {}, not of {}",
            start.workflow,
            workflow.name()
        )));
    }
    let last = head.waiting.as_ref().or(head.segments.last()).cloned();
    let (cost, polls) = last.map(|s| (s.cost, s.polls)).unwrap_or_default();
    let cost = cost.or(start.cost.clone()).unwrap_or_default();
    let clock = Clock::Real;
    let own = head.segments.iter().flat_map(|s| s.events.iter().cloned());
    let input = b::RunInput {
        run: head.run,
        history: head.resumed.into_iter().chain(own).collect(),
        next_n: head.segments.len() as u64,
        inbox: Vec::new(),
        now: Some(clock.now()),
        seed: vec![0; 32],
        worker: "trial".into(),
        settings: Some(super::agent::run_settings(settings, None)),
        cost: Some(cost),
        children: head.children,
        polls,
        strict: true,
        start: Some(start.clone()),
        ..b::RunInput::default()
    };
    let bytes = super::replay::input_bytes(start.input)?;
    let shared = Shared::new(
        RunMachine::new(core, &input)?,
        clock,
        &input,
        start.chain,
        bytes.clone(),
        workflow.step_timeout().unwrap_or(settings.step_timeout),
        workflow.heartbeat_timeout(),
    );
    let _released = super::replay::Released(shared.clone());
    let mut code = Some(workflow.start(Context::new(shared.clone()), bytes));
    let executor = Executor::new();
    loop {
        // The code goes to where it waits, so that every call the history answers is made.
        let polled =
            (code.as_mut()).map(|future| shared.run_code(|| executor.run(future.as_mut())));
        if let Some(Poll::Ready(result)) = polled {
            code = None;
            if !shared.diverged() {
                if let Some(error) = shared.take_code_failure() {
                    return Ok(Some(Trial::Fails(error)));
                }
                match super::replay::end_run(&shared, result) {
                    Ok(Ok(())) => {}
                    Ok(Err(error)) => return Ok(Some(Trial::Fails(error))),
                    Err(Error::NonDeterminism(m)) => return Ok(Some(differs(&shared, m))),
                    Err(e) => return Err(e),
                }
            }
        }
        if let Some(error) = shared.take_code_failure() {
            return Ok(Some(Trial::Fails(error)));
        }
        if let Some(message) = shared.divergence() {
            return Ok(Some(differs(&shared, message)));
        }
        if let Some(e) = shared.fatal() {
            return Err(Error::Protocol(format!("a call of the code failed: {e}")));
        }
        shared.evaluate_waits()?;
        match shared.next() {
            Ok(Next::Resolve(r)) => shared.resolve(r)?,
            Ok(Next::Deliver(m)) => shared.deliver(&m),
            Ok(Next::ChildEnded(child)) => shared.child_ended(child),
            Ok(Next::Blocked(f)) if f.r#type == "NonDeterminism" => {
                return Ok(Some(differs(&shared, f.message)));
            }
            Ok(Next::Blocked(f)) => return Ok(Some(Trial::Fails(f.try_into()?))),
            Err(Error::NonDeterminism(m)) => return Ok(Some(differs(&shared, m))),
            Err(e) => return Err(e),
            // The history is over: what the code does from there is new.
            Ok(_) => return Ok(Some(Trial::Same)),
        }
    }
}

fn differs(shared: &Shared, message: String) -> Trial {
    Trial::Differs(Failure {
        kind: "NonDeterminism".into(),
        message: shared.after_call(message),
        retryable: false,
        details: None,
    })
}
