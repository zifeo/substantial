//! The instance of a replay, which runs a Wasm workflow's code with Substantial's verbs.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use chrono::SecondsFormat;
use futures::future::BoxFuture;
use serde_json::json;
use wasmtime::component::{ComponentType, Lift, Linker, Lower, Resource, ResourceTable};
use wasmtime::{Engine, Store, StoreContextMut, UpdateDeadline};

use super::time::{CodeTime, Timed};
use super::{ATTEMPT, CONTEXT, Module, PANICS, module_value, trapped};
use crate::code_time::recorded;
use crate::error::{Error, Failure, Result};
use crate::shared::cost::Budget;
use crate::workflow::schedule::Fires;
use crate::workflow::{Context, Handlers, Receipt, Retry, failure_of, message_decode};

/// A failure as the world gives it, its details JSON text.
#[derive(ComponentType, Lift, Lower, Clone, Debug, PartialEq)]
#[component(record)]
pub(super) struct WitFailure {
    kind: String,
    message: String,
    retryable: bool,
    details: Option<String>,
}

impl WitFailure {
    /// Whether `other` says the same: a module may write the keys of the details in another order.
    fn reads_as(&self, other: &Self) -> bool {
        let details = |f: &Self| {
            let text = f.details.as_deref()?;
            Some(serde_json::from_str::<serde_json::Value>(text).map_err(|_| text.to_owned()))
        };
        let said = |f: &Self| (f.kind.clone(), f.message.clone(), f.retryable);
        said(self) == said(other)
            && match (details(self), details(other)) {
                (Some(Ok(a)), Some(Ok(b))) => a == b,
                (None, None) => true,
                _ => false,
            }
    }
}

impl From<&Failure> for WitFailure {
    fn from(f: &Failure) -> Self {
        Self {
            kind: f.kind.clone(),
            message: f.message.clone(),
            retryable: f.retryable,
            details: f.details.as_ref().map(serde_json::Value::to_string),
        }
    }
}

#[derive(ComponentType, Lower)]
#[component(record)]
struct Raised {
    failure: WitFailure,
    cause: Option<WitFailure>,
}

#[derive(ComponentType, Lift)]
#[component(record)]
struct WitRetry {
    #[component(name = "max-attempts")]
    max_attempts: u32,
    #[component(name = "initial-ms")]
    initial_ms: u64,
    #[component(name = "max-ms")]
    max_ms: u64,
    multiplier: f64,
}

#[derive(ComponentType, Lift)]
#[component(record)]
struct StepOptions {
    retry: Option<WitRetry>,
    #[component(name = "timeout-ms")]
    timeout_ms: Option<u64>,
}

#[derive(ComponentType, Lift)]
#[component(record)]
struct Backoff {
    #[component(name = "max-attempts")]
    max_attempts: u32,
    #[component(name = "initial-ms")]
    initial_ms: u64,
    #[component(name = "max-ms")]
    max_ms: u64,
    multiplier: f64,
    #[component(name = "deadline-ms")]
    deadline_ms: Option<u64>,
}

#[derive(ComponentType, Lift)]
#[component(record)]
struct StepSettings {
    retry: Option<Backoff>,
    #[component(name = "timeout-ms")]
    timeout_ms: Option<u64>,
    #[component(name = "heartbeat-timeout-ms")]
    heartbeat_timeout_ms: Option<u64>,
    undo: Option<String>,
    saga: Option<u64>,
}

impl From<StepOptions> for StepSettings {
    fn from(o: StepOptions) -> Self {
        Self {
            retry: o.retry.map(|r| Backoff {
                max_attempts: r.max_attempts,
                initial_ms: r.initial_ms,
                max_ms: r.max_ms,
                multiplier: r.multiplier,
                deadline_ms: None,
            }),
            timeout_ms: o.timeout_ms,
            heartbeat_timeout_ms: None,
            undo: None,
            saga: None,
        }
    }
}

/// A message handed to the code, for its own handlers.
#[derive(ComponentType, Lower)]
#[component(record)]
struct WitMessage {
    handlers: u32,
    name: String,
    id: String,
    value: String,
}

#[derive(ComponentType, Lift)]
#[component(record)]
struct WitLimit {
    meter: String,
    most: u64,
}

#[derive(ComponentType, Lift)]
#[component(record)]
struct StartOptions {
    id: Option<String>,
    version: Option<u32>,
    budget: Option<Vec<WitLimit>>,
    abandon: bool,
}

#[derive(ComponentType, Lift)]
#[component(record)]
struct Target {
    workflow: String,
    version: Option<u32>,
}

// Built by wasmtime alone, as it lifts a module's level.
#[allow(dead_code)]
#[derive(ComponentType, Lift, Clone, Copy)]
#[component(enum)]
#[repr(u8)]
enum Level {
    #[component(name = "trace")]
    Trace,
    #[component(name = "debug")]
    Debug,
    #[component(name = "info")]
    Info,
    #[component(name = "warn")]
    Warn,
    #[component(name = "error")]
    Error,
}

#[derive(ComponentType, Lift)]
#[component(variant)]
pub(super) enum End {
    #[component(name = "failed")]
    Failed(WitFailure),
    #[component(name = "cancelled")]
    Cancelled(String),
}

/// A verb that may answer with nothing recorded.
enum Reads {
    /// Of a condition of the code.
    Condition,
    /// Of the chain of this name: only the first answer is recorded.
    Chain(String),
}

/// A call of the code: its future until it ends, then its outcome until the code takes it.
pub(super) struct ModuleCall {
    future: Option<BoxFuture<'static, Result<String>>>,
    ended: Option<Result<String>>,
    reads: Option<Reads>,
    /// Of a `wait-until`: whether the code said that its condition holds.
    holds: Option<Arc<AtomicBool>>,
    /// Of a `receive`: what gives its message back if the code drops the call before it took it.
    receipt: Option<Arc<Mutex<Option<Receipt>>>>,
}

/// The fires of a schedule, which one call at a time asks for the next.
pub(super) struct ModuleFires(Arc<futures::lock::Mutex<Fires>>);

/// What the instance of a replay holds.
pub(super) struct CodeState {
    ctx: Context,
    module: Module,
    table: ResourceTable,
    /// The errors given to the code, for its run to end with one it returns.
    raised: Vec<(WitFailure, Error)>,
    panic: Option<String>,
    memory: super::Held,
    time: Arc<CodeTime>,
    /// The messages handed to the code and not taken yet.
    delivered: Arc<Mutex<Vec<WitMessage>>>,
    /// How many times the code bound handlers.
    bound: u32,
    /// The chains that answered the code.
    answered: HashSet<String>,
    /// The patches it asked for that its run has.
    patches: HashSet<String>,
    /// What the run had consumed when a verb last answered.
    heard: u64,
    /// The sagas the code opened and did not end.
    sagas: HashMap<u64, Context>,
}

/// The failure the code sees of an error: a `Cancelled`'s reason as its message.
fn visible(e: &Error) -> Failure {
    match e {
        Error::Cancelled(reason) => Failure {
            kind: "Cancelled".into(),
            message: reason.clone(),
            retryable: false,
            details: None,
        },
        other => Failure {
            details: details_of(other).or_else(|| failure_of(other).details),
            ..failure_of(other)
        },
    }
}

fn as_json(f: &Failure) -> serde_json::Value {
    json!({
        "type": f.kind, "message": f.message, "retryable": f.retryable, "details": f.details,
    })
}

/// What the variant of an error holds beside its message, for the module's own.
fn details_of(e: &Error) -> Option<serde_json::Value> {
    Some(match e {
        Error::RunNotFound { chain } => json!({ "chain": chain }),
        Error::RunEnded { run, status } => json!({ "run": run, "status": status.to_string() }),
        Error::RunFailed {
            run, status, error, ..
        } => json!({
            "run": run, "status": status.to_string(),
            "error": as_json(error),
        }),
        Error::UndoFailed { step, error } => json!({ "step": step, "error": as_json(error) }),
        Error::BudgetExceeded { meter, limit, used } => {
            json!({ "meter": meter, "limit": limit.to_string(), "used": used.to_string() })
        }
        _ => return None,
    })
}

impl CodeState {
    // § bjjzh59f9.b@jta20
    /// Whether the run recorded something for a call that answered `answer`.
    fn records(&mut self, reads: Option<Reads>, answer: &Result<String>) -> bool {
        let heard = self.ctx.heard();
        let consumed = std::mem::replace(&mut self.heard, heard) != heard;
        let news = match reads {
            None => true,
            // A timeout is recorded by itself: the chain has not answered yet.
            Some(Reads::Chain(_)) if matches!(answer, Err(Error::WaitTimeout { .. })) => true,
            Some(Reads::Chain(chain)) => self.answered.insert(chain) || consumed,
            // One that did not hold saw its timeout pass.
            Some(Reads::Condition) => consumed || matches!(answer, Ok(held) if held == "false"),
        };
        recorded(answer, news)
    }
    // § end bjjzh59f9.b

    fn raise(&mut self, e: Error) -> Raised {
        let cause = match &e {
            Error::StepFailed { cause, .. }
            | Error::RunFailed {
                cause: Some(cause), ..
            } => Some(WitFailure::from(&**cause)),
            _ => None,
        };
        let mut failure = WitFailure::from(&visible(&e));
        // Two continuations read alike, and only one is the code's end.
        if matches!(e, Error::ContinuedAsNew(_)) {
            failure.details = Some(self.raised.len().to_string());
        }
        self.raised.push((failure.clone(), e));
        Raised { failure, cause }
    }

    /// The error a run ends with for a failure its code returned: the one given to the code
    /// with that failure, else the failure itself.
    fn ended_with(&mut self, f: WitFailure) -> Error {
        // § q2x1ma914@2pn1c
        let found = (self.raised.iter()).rposition(|(given, _)| given.reads_as(&f));
        if let Some(i) = found {
            return self.raised.remove(i).1;
        }
        let details = match f.details.as_deref().map(serde_json::from_str).transpose() {
            Ok(details) => details,
            Err(e) => return Error::Json(e),
        };
        let failure = Failure {
            kind: f.kind,
            message: f.message,
            retryable: f.retryable,
            details,
        };
        // § q2x1ma914.a@3nwwp
        if matches!(
            failure.kind.as_str(),
            "Json" | "InvalidArgument" | "NonDeterminism" | "NotCompressible"
        ) {
            return Error::Code(failure);
        }
        // § end q2x1ma914.a
        Error::Fail(failure)
        // § end q2x1ma914
    }
}

impl Module {
    // § c53nbqaa7@vwpgt
    /// One replay of the module's workflow code within the run of `ctx`, given `input`: what the
    /// workflow of [`Module::workflow`] runs. A workflow of the embedder's own calls it to serve
    /// a Wasm workflow loaded after its worker started, such as the one its input names by digest: every
    /// replay of the run must find the same module under that name.
    pub async fn run(&self, ctx: Context, input: serde_json::Value) -> Result<serde_json::Value> {
        let time = Arc::new(CodeTime::default());
        let code = Box::pin(self.replay(ctx, input, time.clone()));
        Timed { code, time }.await
    }

    async fn replay(
        &self,
        ctx: Context,
        input: serde_json::Value,
        time: Arc<CodeTime>,
    ) -> Result<serde_json::Value> {
        // § c53nbqaa7.a@350a1
        // The run's history names no module: the one given replays its code against it.
        let state = CodeState {
            ctx,
            module: self.clone(),
            table: ResourceTable::new(),
            raised: Vec::new(),
            panic: None,
            memory: self.0.memory.clone(),
            time: time.clone(),
            delivered: Arc::default(),
            bound: 0,
            answered: HashSet::new(),
            patches: HashSet::new(),
            heard: 0,
            sagas: HashMap::new(),
        };
        let mut store = Store::new(&self.0.engine, state);
        store.limiter(|s| &mut s.memory);
        let (code_time, every_tick) = (self.0.code_time, 1);
        // § bjjzh59f9.b@q2n4y
        store.set_epoch_deadline(every_tick);
        store.epoch_deadline_callback(move |_| {
            Ok(match time.spent() > code_time {
                true => UpdateDeadline::Interrupt,
                false => UpdateDeadline::Continue(every_tick),
            })
        });
        // § end bjjzh59f9.b
        // § s3vk5gvsj@5nypy
        let instance = self.0.code.instantiate_async(&mut store).await;
        // § end s3vk5gvsj
        let trap = |store: &mut Store<CodeState>, e: wasmtime::Error| {
            // § jy9pjegjy.a@1y60r
            Error::Code(trapped(store.data_mut().panic.take(), &e))
        };
        let instance = instance.map_err(|e| trap(&mut store, e))?;
        // § one jf9zy7nf7.a@k64qm
        let run = instance
            .get_typed_func::<(String,), (std::result::Result<String, End>,)>(
                &mut store,
                &self.0.run,
            )
            .map_err(|e| Error::ConfigError(format!("the module's run: {e:#}")))?;
        let input = serde_json::to_string(&input)?;
        // § one gmrzmgpca@6ngvv
        match run.call_async(&mut store, (input,)).await {
            Ok((Ok(output),)) => Ok(module_value(&output)?),
            Ok((Err(End::Failed(f)),)) => Err(store.data_mut().ended_with(f)),
            Ok((Err(End::Cancelled(reason)),)) => Err(Error::Cancelled(reason)),
            Err(e) => Err(trap(&mut store, e)),
        }
    }
}

/// Waits until one of `calls` at least ended, or with `heard`, until the run consumed something.
async fn wait(
    store: &mut StoreContextMut<'_, CodeState>,
    calls: &[Resource<ModuleCall>],
    heard: bool,
) -> wasmtime::Result<(Vec<u32>,)> {
    let before = store.data().ctx.heard();
    let mut news = false;
    // § gtezqzzdn.c@t4rxq
    if calls.is_empty() {
        wasmtime::bail!("a wait on no call, which nothing would end");
    }
    // § end gtezqzzdn.c
    // § gtezqzzdn@ve8kj
    let ended = std::future::poll_fn(|cx| {
        let mut ended = Vec::new();
        for (i, call) in calls.iter().enumerate() {
            let state = store.data_mut();
            let pending = match state.table.get_mut(call) {
                Ok(pending) => pending,
                Err(e) => return Poll::Ready(Err(wasmtime::Error::from(e))),
            };
            // § gtezqzzdn.c@a7mn0
            if pending.future.is_none() && pending.ended.is_none() {
                return Poll::Ready(Err(wasmtime::format_err!(
                    "a wait on a call already taken, which nothing would end"
                )));
            }
            // § end gtezqzzdn.c
            if let Some(future) = pending.future.as_mut()
                && let Poll::Ready(outcome) = future.as_mut().poll(cx)
            {
                let reads = pending.reads.take();
                pending.future = None;
                news |= state.records(reads, &outcome);
                let pending = state.table.get_mut(call).expect("found above");
                pending.ended = Some(outcome);
            }
            let pending = store.data().table.get(call).expect("found above");
            // § one gtezqzzdn.b@tgk56
            if pending.ended.is_some() {
                ended.push(u32::try_from(i).expect("a wait names fewer than 2^32 calls"));
            }
        }
        // § one mnzvwcyf2@s765r
        match ended.is_empty() && !(heard && store.data().ctx.heard() != before) {
            true => Poll::Pending,
            false => Poll::Ready(Ok(ended)),
        }
    })
    .await?;
    // § end gtezqzzdn
    // § one bjjzh59f9.b@s4ypx
    // A wait that ended tells nothing by itself: one on a condition that holds ends at once.
    let now = store.data().ctx.heard();
    if news || now != before {
        store.data_mut().heard = now;
        store.data().time.recorded();
    }
    Ok((ended,))
}

/// Makes a call of the code, polled once so that the core takes it now, in the code's order.
async fn start(
    store: &mut StoreContextMut<'_, CodeState>,
    future: impl Future<Output = Result<String>> + Send + 'static,
) -> wasmtime::Result<(Resource<ModuleCall>,)> {
    made(store, None, future).await
}

/// As `start`, a verb that reads the chain `chain`.
async fn read(
    store: &mut StoreContextMut<'_, CodeState>,
    chain: String,
    future: impl Future<Output = Result<String>> + Send + 'static,
) -> wasmtime::Result<(Resource<ModuleCall>,)> {
    made(store, Some(Reads::Chain(chain)), future).await
}

async fn made(
    store: &mut StoreContextMut<'_, CodeState>,
    reads: Option<Reads>,
    future: impl Future<Output = Result<String>> + Send + 'static,
) -> wasmtime::Result<(Resource<ModuleCall>,)> {
    let mut future: BoxFuture<'static, Result<String>> = Box::pin(future);
    // § gtezqzzdn.a@y6a9s
    let first = std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await;
    // § end gtezqzzdn.a
    // § bjjzh59f9.b@10cwz
    // From the return to the code: the runner's own time in the call is not the code's. What a verb
    // refuses, or answers with nothing recorded, is, or a loop of it would never end.
    let (recorded, reads) = match &first {
        Poll::Ready(answer) => (store.data_mut().records(reads, answer), None),
        Poll::Pending => (reads.is_none(), reads),
    };
    if recorded {
        store.data().time.recorded();
    }
    // § end bjjzh59f9.b
    let (future, ended) = match first {
        Poll::Ready(ended) => (None, Some(ended)),
        Poll::Pending => (Some(future), None),
    };
    let pending = ModuleCall {
        future,
        ended,
        reads,
        holds: None,
        receipt: None,
    };
    Ok((store.data_mut().table.push(pending)?,))
}

/// The context of the saga `saga`, the run's own without one.
fn context_of(state: &CodeState, saga: Option<u64>) -> wasmtime::Result<Context> {
    match saga {
        None => Ok(state.ctx.clone()),
        Some(id) => (state.sagas.get(&id).cloned())
            .ok_or_else(|| wasmtime::format_err!("no open saga {id}")),
    }
}

/// Calls the step `name`, each attempt, and its undo, in an instance of its own.
async fn step(
    store: &mut StoreContextMut<'_, CodeState>,
    name: String,
    args: String,
    o: StepSettings,
) -> wasmtime::Result<(Resource<ModuleCall>,)> {
    let (ctx, module) = (
        context_of(store.data(), o.saga)?,
        store.data().module.clone(),
    );
    // The arguments cross to the step's instance: checked here, as every value is.
    // § ea0fw6qrw@n9p0q
    let given = match module_value(&args) {
        Ok(given) => given,
        Err(e) => {
            // § one ea0fw6qrw.b@fzc5d
            let refused = Error::InvalidArgument(format!("the step's arguments are not JSON: {e}"));
            return start(store, async move { Err(refused) }).await;
        }
    };
    // § end ea0fw6qrw
    let recorded = args.clone().into_bytes();
    let body = module.attempts(name.clone(), args);
    let mut step = ctx.step_of::<serde_json::Value>(&name, recorded, body);
    if let Some(undo) = o.undo {
        step = step.undo_of(move |value| {
            // § one a5c1mfs8d@max4j, ztt9a58wy.e@8yxr8
            let mut args = vec![value];
            args.extend(given.as_array().into_iter().flatten().cloned());
            module.attempts(undo.clone(), serde_json::Value::from(args).to_string())
        });
    }
    if let Some(r) = o.retry {
        step = step.retry(Retry {
            max_attempts: r.max_attempts,
            initial: Duration::from_millis(r.initial_ms),
            max: Duration::from_millis(r.max_ms),
            multiplier: r.multiplier,
            deadline: r.deadline_ms.map(Duration::from_millis),
        });
    }
    if let Some(ms) = o.timeout_ms {
        step = step.timeout(Duration::from_millis(ms));
    }
    if let Some(ms) = o.heartbeat_timeout_ms {
        step = step.heartbeat_timeout(Duration::from_millis(ms));
    }
    start(store, async move { as_text(&step.await?) }).await
}

fn input_value(json: &str) -> Result<serde_json::Value> {
    // § one ea0fw6qrw.b@rpspc
    module_value(json).map_err(|e| Error::InvalidArgument(format!("the input is not JSON: {e}")))
}

fn state_value(json: &str) -> Result<serde_json::Value> {
    // § one ea0fw6qrw.b@qxfa1
    module_value(json)
        .map_err(|e| Error::InvalidArgument(format!("the state of iterate is not JSON: {e}")))
}

fn as_text(value: &impl serde::Serialize) -> Result<String> {
    Ok(serde_json::to_string(value)?)
}

/// The linker of the replays: Substantial's verbs, and the attempt's interface trapping, each
/// interface under the name `named` gives.
pub(super) fn linker(
    engine: &Engine,
    named: impl Fn(&'static str) -> String,
) -> wasmtime::Result<Linker<CodeState>> {
    let mut linker = Linker::<CodeState>::new(engine);
    let mut i = linker.instance(&named(CONTEXT))?;
    i.resource(
        "call",
        wasmtime::component::ResourceType::host::<ModuleCall>(),
        |mut store, rep| {
            store
                .data_mut()
                .table
                .delete(Resource::<ModuleCall>::new_own(rep))?;
            Ok(())
        },
    )?;
    i.func_wrap(
        "[method]call.take",
        |mut store, (call,): (Resource<ModuleCall>,)| {
            let state = store.data_mut();
            let call = state.table.get_mut(&call)?;
            if call.ended.is_some()
                && let Some(receipt) = call.receipt.take()
                && let Some(receipt) = receipt.lock().expect("never poisoned").take()
            {
                receipt.keep();
            }
            let taken = match call.ended.take() {
                None => None,
                Some(Ok(value)) => Some(Ok(value)),
                Some(Err(e)) => Some(Err(state.raise(e))),
            };
            Ok((taken,))
        },
    )?;
    i.func_wrap_async(
        "wait",
        |mut store, (calls,): (Vec<Resource<ModuleCall>>,)| {
            Box::new(async move { wait(&mut store, &calls, false).await })
        },
    )?;
    i.func_wrap_async(
        "wait-or-heard",
        |mut store, (calls,): (Vec<Resource<ModuleCall>>,)| {
            Box::new(async move { wait(&mut store, &calls, true).await })
        },
    )?;
    i.func_wrap_async("wait-until", |mut store, (timeout,): (Option<u64>,)| {
        let ctx = store.data().ctx.clone();
        Box::new(async move {
            let holds = Arc::new(AtomicBool::new(false));
            let told = holds.clone();
            let (call,) = made(&mut store, Some(Reads::Condition), async move {
                let wait = ctx.wait_until(move || told.load(Ordering::SeqCst));
                let held = match timeout {
                    Some(ms) => wait.timeout(Duration::from_millis(ms)).await?,
                    None => wait.await?,
                };
                as_text(&held)
            })
            .await?;
            store.data_mut().table.get_mut(&call)?.holds = Some(holds);
            Ok((call,))
        })
    })?;
    i.func_wrap("hold", |mut store, (call,): (Resource<ModuleCall>,)| {
        match &store.data_mut().table.get_mut(&call)?.holds {
            Some(holds) => holds.store(true, Ordering::SeqCst),
            None => wasmtime::bail!("hold of a call that waits for no condition"),
        }
        Ok(())
    })?;
    i.func_wrap_async(
        "step",
        |mut store, (name, args, options): (String, String, StepOptions)| {
            Box::new(async move { step(&mut store, name, args, options.into()).await })
        },
    )?;
    i.func_wrap_async(
        "step-with",
        |mut store, (name, args, settings): (String, String, StepSettings)| {
            Box::new(async move { step(&mut store, name, args, settings).await })
        },
    )?;
    i.func_wrap("saga", |mut store, (parent,): (Option<u64>,)| {
        let state = store.data_mut();
        let saga = context_of(state, parent)?.begin_saga().map(|scoped| {
            let id = scoped.saga_id().expect("a saga just opened");
            state.sagas.insert(id, scoped);
            id
        });
        Ok((saga.map_err(|e| state.raise(e)),))
    })?;
    i.func_wrap_async(
        "saga-end",
        |mut store, (saga, failed, parent): (u64, bool, Option<u64>)| {
            let state = store.data_mut();
            let scoped = state.sagas.remove(&saga);
            let outer = context_of(state, parent);
            Box::new(async move {
                let scoped = scoped.ok_or_else(|| wasmtime::format_err!("no open saga {saga}"))?;
                let outer = outer?;
                start(&mut store, async move {
                    outer.end_saga(&scoped, failed).await?;
                    as_text(&())
                })
                .await
            })
        },
    )?;
    i.func_wrap_async("rollback", |mut store, (reason,): (String,)| {
        let ctx = store.data().ctx.clone();
        Box::new(
            async move { start(&mut store, async move { Err(ctx.rollback(&reason).await) }).await },
        )
    })?;
    i.func_wrap("handle", |mut store, (names,): (Vec<String>,)| {
        let state = store.data_mut();
        let handlers = state.bound;
        state.bound += 1;
        let mut bound = Handlers::new();
        for name in names {
            let (delivered, named) = (state.delivered.clone(), name.clone());
            bound = bound.of_code(&name, move |id, value| {
                let message = WitMessage {
                    handlers,
                    name: named.clone(),
                    id: id.to_owned(),
                    value: value.to_string(),
                };
                delivered.lock().expect("never poisoned").push(message);
                Ok(())
            });
        }
        let bound = state.ctx.handle_all(bound).map(|()| handlers);
        Ok((bound.map_err(|e| state.raise(e)),))
    })?;
    i.func_wrap("delivered", |store, (): ()| {
        let mut delivered = store.data().delivered.lock().expect("never poisoned");
        Ok((std::mem::take(&mut *delivered),))
    })?;
    i.func_wrap(
        "refuse",
        |store, (name, id, why): (String, String, String)| {
            store.data().ctx.fail_code(message_decode(&name, &id, &why));
            Ok(())
        },
    )?;
    i.resource(
        "fires",
        wasmtime::component::ResourceType::host::<ModuleFires>(),
        |mut store, rep| {
            let fires = Resource::<ModuleFires>::new_own(rep);
            store.data_mut().table.delete(fires)?;
            Ok(())
        },
    )?;
    i.func_wrap("schedule", |mut store, (upgrade,): (bool,)| {
        let state = store.data_mut();
        Ok((match state.ctx.fires(upgrade) {
            Ok(fires) => {
                let fires = ModuleFires(Arc::new(futures::lock::Mutex::new(fires)));
                Ok(state.table.push(fires)?)
            }
            Err(e) => Err(state.raise(e)),
        },))
    })?;
    i.func_wrap_async(
        "[method]fires.next",
        |mut store, (fires,): (Resource<ModuleFires>,)| {
            let fires = store.data().table.get(&fires).map(|f| f.0.clone());
            Box::new(async move {
                let fires = fires?;
                start(&mut store, async move {
                    let at = fires.lock().await.next().await?;
                    as_text(&at.to_rfc3339_opts(SecondsFormat::Millis, true))
                })
                .await
            })
        },
    )?;
    i.func_wrap_async("sleep", |mut store, (ms,): (u64,)| {
        let ctx = store.data().ctx.clone();
        Box::new(async move {
            start(&mut store, async move {
                ctx.sleep(Duration::from_millis(ms)).await?;
                as_text(&())
            })
            .await
        })
    })?;
    i.func_wrap_async("sleep-until", |mut store, (ms,): (i64,)| {
        let ctx = store.data().ctx.clone();
        Box::new(async move {
            start(&mut store, async move {
                let until = chrono::DateTime::from_timestamp_millis(ms).ok_or_else(|| {
                    Error::InvalidArgument(format!("{ms} ms since the epoch is not a time"))
                })?;
                ctx.sleep_until(until).await?;
                as_text(&())
            })
            .await
        })
    })?;
    i.func_wrap_async(
        "receive",
        |mut store, (name, timeout): (String, Option<u64>)| {
            let ctx = store.data().ctx.clone();
            Box::new(async move {
                let held = Arc::<Mutex<Option<Receipt>>>::default();
                let holds = held.clone();
                let (call,) = start(&mut store, async move {
                    let receive = ctx.receive::<serde_json::Value>(&name);
                    let receive = match timeout {
                        Some(ms) => receive.timeout(Duration::from_millis(ms)),
                        None => receive,
                    };
                    let (received, receipt) = receive.held().await?;
                    *holds.lock().expect("never poisoned") = Some(receipt);
                    as_text(&received)
                })
                .await?;
                store.data_mut().table.get_mut(&call)?.receipt = Some(held);
                Ok((call,))
            })
        },
    )?;
    i.func_wrap_async(
        "send",
        |mut store, (chain, name, value, id): (String, String, String, Option<String>)| {
            let ctx = store.data().ctx.clone();
            Box::new(async move {
                start(&mut store, async move {
                    // § one ea0fw6qrw.b@prnnr
                    let value = module_value(&value).map_err(|e| {
                        Error::InvalidArgument(format!("the message is not JSON: {e}"))
                    })?;
                    let mut send = ctx.send(&chain, &name, value);
                    if let Some(id) = &id {
                        send = send.id(id);
                    }
                    send.await?;
                    as_text(&())
                })
                .await
            })
        },
    )?;
    i.func_wrap_async("now", |mut store, (): ()| {
        let ctx = store.data().ctx.clone();
        Box::new(async move {
            start(&mut store, async move {
                let now = ctx.now().await?;
                as_text(&now.to_rfc3339_opts(SecondsFormat::Millis, true))
            })
            .await
        })
    })?;
    i.func_wrap_async("random", |mut store, (): ()| {
        let ctx = store.data().ctx.clone();
        Box::new(
            async move { start(&mut store, async move { as_text(&ctx.random().await?) }).await },
        )
    })?;
    i.func_wrap_async("uuid", |mut store, (): ()| {
        let ctx = store.data().ctx.clone();
        Box::new(async move { start(&mut store, async move { as_text(&ctx.uuid().await?) }).await })
    })?;
    i.func_wrap("publish", |mut store, (key, value): (String, String)| {
        let state = store.data_mut();
        // § one ea0fw6qrw.b@8rzsv
        let published = module_value(&value)
            .map_err(|e| Error::InvalidArgument(format!("the published value is not JSON: {e}")))
            .and_then(|value| state.ctx.publish(&key, value));
        if published.is_ok() {
            state.time.recorded();
        }
        Ok((published.map_err(|e| state.raise(e)),))
    })?;
    i.func_wrap("patched", |mut store, (id,): (String,)| {
        let state = store.data_mut();
        let patched = state.ctx.patched(&id);
        if matches!(patched, Ok(true)) && state.patches.insert(id) {
            state.time.recorded();
        }
        Ok((patched.map_err(|e| state.raise(e)),))
    })?;
    i.func_wrap_async(
        "start",
        |mut store, (workflow, input, o): (String, String, StartOptions)| {
            let ctx = store.data().ctx.clone();
            Box::new(async move {
                start(&mut store, async move {
                    let mut child = ctx.start_named(workflow, o.version, input_value(&input)?);
                    if let Some(id) = &o.id {
                        child = child.id(id);
                    }
                    if let Some(limits) = o.budget {
                        let limits = limits.into_iter().map(|l| (l.meter, l.most));
                        child = child.budget(limits.collect::<Budget>());
                    }
                    if o.abandon {
                        child = child.abandon();
                    }
                    as_text(&child.await?.chain())
                })
                .await
            })
        },
    )?;
    i.func_wrap_async("child", |mut store, (chain,): (String,)| {
        let ctx = store.data().ctx.clone();
        Box::new(async move {
            read(&mut store, chain.clone(), async move {
                as_text(&ctx.child::<serde_json::Value>(&chain).await?.chain())
            })
            .await
        })
    })?;
    i.func_wrap_async("child-result", |mut store, (chain,): (String,)| {
        let child = store.data().ctx.held::<serde_json::Value>(chain.clone());
        Box::new(async move {
            read(
                &mut store,
                chain,
                async move { as_text(&child.result().await?) },
            )
            .await
        })
    })?;
    i.func_wrap_async(
        "child-cancel",
        |mut store, (chain, reason): (String, String)| {
            let child = store.data().ctx.held::<serde_json::Value>(chain);
            Box::new(async move {
                start(&mut store, async move {
                    child.cancel(&reason).await?;
                    as_text(&())
                })
                .await
            })
        },
    )?;
    i.func_wrap("child-done", |store, (chain,): (String,)| {
        let child = store.data().ctx.held::<serde_json::Value>(chain);
        Ok((child.done(),))
    })?;
    i.func_wrap_async(
        "result",
        |mut store, (chain, timeout): (String, Option<u64>)| {
            let ctx = store.data().ctx.clone();
            Box::new(async move {
                read(&mut store, chain.clone(), async move {
                    let result = ctx.result::<serde_json::Value>(&chain);
                    let ended = match timeout {
                        Some(ms) => result.timeout(Duration::from_millis(ms)).await?,
                        None => result.await?,
                    };
                    as_text(&ended)
                })
                .await
            })
        },
    )?;
    i.func_wrap_async("cost", |mut store, (): ()| {
        let ctx = store.data().ctx.clone();
        Box::new(async move { start(&mut store, async move { as_text(&ctx.cost().await?) }).await })
    })?;
    i.func_wrap("iteration", |mut store, (first,): (String,)| {
        let state = store.data_mut();
        let first = state_value(&first).and_then(|first| state.ctx.iteration(first));
        let text = first.and_then(|first| as_text(&first));
        Ok((text.map_err(|e| state.raise(e)),))
    })?;
    i.func_wrap("compresses", |mut store, (upgrade,): (bool,)| {
        let state = store.data_mut();
        let compresses = state.ctx.compresses(upgrade);
        Ok((compresses.map_err(|e| state.raise(e)),))
    })?;
    i.func_wrap("compress", |mut store, (given, upgrade): (String, bool)| {
        let state = store.data_mut();
        let end = state_value(&given).and_then(|s| state.ctx.compressed(&s, upgrade));
        let end = end.unwrap_or_else(|refused| refused);
        Ok((state.raise(end),))
    })?;
    i.func_wrap(
        "continue-as-new",
        |mut store, (input, to): (String, Option<Target>)| {
            let state = store.data_mut();
            let end = match (input_value(&input), to) {
                (Err(e), _) => e,
                (Ok(input), Some(to)) => {
                    (state.ctx).continue_as_new_named(to.workflow, to.version, input)
                }
                (Ok(input), None) => state.ctx.continue_as_new_with(input),
            };
            Ok((state.raise(end),))
        },
    )?;
    i.func_wrap("chain", |store, (): ()| {
        Ok((store.data().ctx.chain().to_owned(),))
    })?;
    i.func_wrap("log", |store, (level, message): (Level, String)| {
        let log = &store.data().ctx.log;
        match level {
            Level::Trace => log.trace(message),
            Level::Debug => log.debug(message),
            Level::Info => log.info(message),
            Level::Warn => log.warn(message),
            Level::Error => log.error(message),
        }
        Ok(())
    })?;
    linker.instance(&named(PANICS))?.func_wrap(
        "panicked",
        |mut store, (message,): (String,)| {
            store.data_mut().panic = Some(message);
            Ok(())
        },
    )?;
    // § mry4d64zv.a@43fdp
    let mut attempt = linker.instance(&named(ATTEMPT))?;
    for name in ["step-key", "charge", "heartbeat"] {
        attempt.func_new(name, move |_, _, _, _| {
            wasmtime::bail!("the workflow code called {name}, which a step calls")
        })?;
    }
    // § end mry4d64zv.a
    Ok(linker)
}
