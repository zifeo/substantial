//! The instance of a replay, which runs a Wasm workflow's code with Substantial's verbs.

use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use chrono::SecondsFormat;
use futures::future::BoxFuture;
use wasmtime::component::{ComponentType, Lift, Linker, Lower, Resource, ResourceTable};
use wasmtime::{AsContextMut, Engine, Store, StoreContextMut};

use super::{ATTEMPT, CONTEXT, Module, PANICS, module_value, trapped};
use crate::error::{Error, Failure, Result};
use crate::workflow::{Context, Retry, failure_of};

/// A failure as the world gives it, its details JSON text.
#[derive(ComponentType, Lift, Lower, Clone, Debug, PartialEq)]
#[component(record)]
pub(super) struct WitFailure {
    kind: String,
    message: String,
    retryable: bool,
    details: Option<String>,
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

/// A call of the code: its future until it ends, then its outcome until the code takes it.
pub(super) struct ModuleCall {
    future: Option<BoxFuture<'static, Result<String>>>,
    ended: Option<Result<String>>,
}

/// What the instance of a replay holds.
pub(super) struct CodeState {
    ctx: Context,
    module: Module,
    table: ResourceTable,
    /// The errors given to the code, for its run to end with one it returns.
    raised: Vec<Error>,
    panic: Option<String>,
    memory: super::Held,
    /// The code's time, in ticks.
    code_ticks: u64,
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
        other => failure_of(other),
    }
}

impl CodeState {
    fn raise(&mut self, e: Error) -> Raised {
        let cause = match &e {
            Error::StepFailed { cause, .. } => Some(WitFailure::from(&**cause)),
            _ => None,
        };
        let raised = Raised {
            failure: WitFailure::from(&visible(&e)),
            cause,
        };
        self.raised.push(e);
        raised
    }

    /// The error a run ends with for a failure its code returned: the one given to the code
    /// with that failure, else the failure itself.
    fn ended_with(&mut self, f: WitFailure) -> Error {
        // § q2x1ma914@822vg
        let found = (self.raised.iter()).rposition(|e| WitFailure::from(&visible(e)) == f);
        if let Some(i) = found {
            return self.raised.remove(i);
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
        // § q2x1ma914.a@14azt
        if matches!(
            failure.kind.as_str(),
            "Json" | "InvalidArgument" | "NonDeterminism"
        ) {
            return Error::Code(failure);
        }
        // § end q2x1ma914.a
        Error::Fail(failure)
        // § end q2x1ma914
    }
}

impl Module {
    // § c53nbqaa7@j7mhz
    /// One replay of the module's workflow code within the run of `ctx`, given `input`: what the
    /// workflow of [`Module::workflow`] runs. A workflow of the embedder's own calls it to serve
    /// a Wasm workflow loaded after its worker started, such as the one its input names by digest: every
    /// replay of the run must find the same module under that name.
    pub async fn run(&self, ctx: Context, input: serde_json::Value) -> Result<serde_json::Value> {
        // § c53nbqaa7.a@q020w
        // The run's history names no module: the one given replays its code against it.
        let state = CodeState {
            ctx,
            module: self.clone(),
            table: ResourceTable::new(),
            raised: Vec::new(),
            panic: None,
            memory: self.0.memory.clone(),
            code_ticks: self.0.code_ticks,
        };
        let mut store = Store::new(&self.0.engine, state);
        store.limiter(|s| &mut s.memory);
        store.epoch_deadline_trap();
        new_time(&mut store.as_context_mut());
        // § s3vk5gvsj@frhr4
        let instance = self.0.code.instantiate_async(&mut store).await;
        // § end s3vk5gvsj
        let trap = |store: &mut Store<CodeState>, e: wasmtime::Error| {
            // § jy9pjegjy.a@ggd0q
            Error::Code(trapped(store.data_mut().panic.take(), &e))
        };
        let instance = instance.map_err(|e| trap(&mut store, e))?;
        // § one jf9zy7nf7.a@md4jy
        let run = instance
            .get_typed_func::<(String,), (std::result::Result<String, End>,)>(
                &mut store,
                &self.0.run,
            )
            .map_err(|e| Error::ConfigError(format!("the module's run: {e:#}")))?;
        let input = serde_json::to_string(&input)?;
        // § one gmrzmgpca@djfmm
        match run.call_async(&mut store, (input,)).await {
            Ok((Ok(output),)) => Ok(module_value(&output)?),
            Ok((Err(End::Failed(f)),)) => Err(store.data_mut().ended_with(f)),
            Ok((Err(End::Cancelled(reason)),)) => Err(Error::Cancelled(reason)),
            Err(e) => Err(trap(&mut store, e)),
        }
    }
}

/// Makes a call of the code, polled once so that the core takes it now, in the code's order.
async fn start(
    store: &mut StoreContextMut<'_, CodeState>,
    future: impl Future<Output = Result<String>> + Send + 'static,
) -> wasmtime::Result<(Resource<ModuleCall>,)> {
    let mut future: BoxFuture<'static, Result<String>> = Box::pin(future);
    // § gtezqzzdn.a@2jnks
    let first = std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await;
    // § end gtezqzzdn.a
    let pending = match first {
        Poll::Ready(ended) => ModuleCall {
            future: None,
            ended: Some(ended),
        },
        Poll::Pending => ModuleCall {
            future: Some(future),
            ended: None,
        },
    };
    // § byxbyrk1c.b@rdbj2
    // From the return to the code: the runner's own time in the call is not the code's.
    // silcrow:follow
    new_time(store);
    // § end byxbyrk1c.b
    Ok((store.data_mut().table.push(pending)?,))
}

/// Gives the code its time anew, from now.
fn new_time(store: &mut StoreContextMut<'_, CodeState>) {
    // § byxbyrk1c.b@pxyn2
    let ticks = store.data().code_ticks;
    store.set_epoch_deadline(ticks);
}

fn as_text(value: &impl serde::Serialize) -> Result<String> {
    Ok(serde_json::to_string(value)?)
}

/// The linker of the replays: Substantial's verbs, and the attempt's interface trapping.
pub(super) fn linker(engine: &Engine) -> wasmtime::Result<Linker<CodeState>> {
    let mut linker = Linker::<CodeState>::new(engine);
    let mut i = linker.instance(CONTEXT)?;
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
            let taken = match state.table.get_mut(&call)?.ended.take() {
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
            Box::new(async move {
                // § gtezqzzdn.c@jc09y
                if calls.is_empty() {
                    wasmtime::bail!("a wait on no call, which nothing would end");
                }
                // § end gtezqzzdn.c
                // § gtezqzzdn@qshyp
                let ended = std::future::poll_fn(|cx| {
                    let table = &mut store.data_mut().table;
                    let mut ended = Vec::new();
                    for (i, call) in calls.iter().enumerate() {
                        let pending = match table.get_mut(call) {
                            Ok(pending) => pending,
                            Err(e) => return Poll::Ready(Err(wasmtime::Error::from(e))),
                        };
                        // § gtezqzzdn.c@cr37s
                        if pending.future.is_none() && pending.ended.is_none() {
                            return Poll::Ready(Err(wasmtime::format_err!(
                                "a wait on a call already taken, which nothing would end"
                            )));
                        }
                        // § end gtezqzzdn.c
                        if let Some(future) = pending.future.as_mut()
                            && let Poll::Ready(outcome) = future.as_mut().poll(cx)
                        {
                            pending.future = None;
                            pending.ended = Some(outcome);
                        }
                        // § one gtezqzzdn.b@ywx08
                        if pending.ended.is_some() {
                            ended.push(
                                u32::try_from(i).expect("a wait names fewer than 2^32 calls"),
                            );
                        }
                    }
                    match ended.is_empty() {
                        true => Poll::Pending,
                        false => Poll::Ready(Ok(ended)),
                    }
                })
                .await?;
                // § end gtezqzzdn
                new_time(&mut store);
                Ok((ended,))
            })
        },
    )?;
    i.func_wrap_async(
        "step",
        |mut store, (name, args, options): (String, String, StepOptions)| {
            let (ctx, module) = (store.data().ctx.clone(), store.data().module.clone());
            Box::new(async move {
                // The arguments cross to the step's instance: checked here, as every value is.
                // § ea0fw6qrw@24x9w
                if let Err(e) = module_value(&args) {
                    // § one ea0fw6qrw.b@44gaj
                    let refused =
                        Error::InvalidArgument(format!("the step's arguments are not JSON: {e}"));
                    return start(&mut store, async move { Err(refused) }).await;
                }
                // § end ea0fw6qrw
                let given = args.clone().into_bytes();
                let body = module.attempts(name.clone(), args);
                let mut step = ctx.step_of::<serde_json::Value>(&name, given, body);
                if let Some(r) = options.retry {
                    step = step.retry(Retry {
                        max_attempts: r.max_attempts,
                        initial: Duration::from_millis(r.initial_ms),
                        max: Duration::from_millis(r.max_ms),
                        multiplier: r.multiplier,
                        deadline: None,
                    });
                }
                if let Some(ms) = options.timeout_ms {
                    step = step.timeout(Duration::from_millis(ms));
                }
                start(&mut store, async move { as_text(&step.await?) }).await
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
                start(&mut store, async move {
                    let receive = ctx.receive::<serde_json::Value>(&name);
                    let received = match timeout {
                        Some(ms) => receive.timeout(Duration::from_millis(ms)).await?,
                        None => receive.await?,
                    };
                    as_text(&received)
                })
                .await
            })
        },
    )?;
    i.func_wrap_async(
        "send",
        |mut store, (chain, name, value, id): (String, String, String, Option<String>)| {
            let ctx = store.data().ctx.clone();
            Box::new(async move {
                start(&mut store, async move {
                    // § one ea0fw6qrw.b@g2qed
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
        new_time(&mut store);
        let state = store.data_mut();
        // § one ea0fw6qrw.b@yx3yd
        let published = module_value(&value)
            .map_err(|e| Error::InvalidArgument(format!("the published value is not JSON: {e}")))
            .and_then(|value| state.ctx.publish(&key, value));
        Ok((published.map_err(|e| state.raise(e)),))
    })?;
    i.func_wrap("patched", |mut store, (id,): (String,)| {
        new_time(&mut store);
        let state = store.data_mut();
        let patched = state.ctx.patched(&id);
        Ok((patched.map_err(|e| state.raise(e)),))
    })?;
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
    linker
        .instance(PANICS)?
        .func_wrap("panicked", |mut store, (message,): (String,)| {
            store.data_mut().panic = Some(message);
            Ok(())
        })?;
    // § mry4d64zv.a@r2zdg
    linker.instance(ATTEMPT)?.func_wrap(
        "step-key",
        |_, (): ()| -> wasmtime::Result<(String,)> {
            wasmtime::bail!("the workflow code called step-key, which a step calls")
        },
    )?;
    // § end mry4d64zv.a
    Ok(linker)
}
