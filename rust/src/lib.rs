//! Embeddable durable orchestration for Rust.
//!
//! Native applications run workers and clients against a store. On wasm32, this crate
//! exposes the workflow API for components loaded by a worker with the `wasm-runner` feature.
//!
//! Natively, threading: the core module is compiled once per process; each [`Worker`] instantiates it once,
//! and its agent machine and the run machines of all its replays share that instance behind a
//! mutex, held only for the length of one synchronous boundary call. The agent loop is one tokio
//! task; each replay is another, which polls the workflow future itself (I-24) and spawns step
//! attempts as tasks of their own on the runtime.

#[cfg(not(target_family = "wasm"))]
mod client;
#[cfg(not(target_family = "wasm"))]
mod clock;
#[cfg(all(
    not(target_family = "wasm"),
    any(feature = "script-runner", feature = "wasm-runner")
))]
mod code_time;
#[cfg(not(target_family = "wasm"))]
mod core;
#[cfg(not(target_family = "wasm"))]
mod cost;
#[cfg(not(target_family = "wasm"))]
mod error;
#[cfg(not(target_family = "wasm"))]
mod names;
#[cfg(not(target_family = "wasm"))]
pub mod observe;
#[cfg(not(target_family = "wasm"))]
mod plan;
#[cfg(not(target_family = "wasm"))]
mod proto;
#[cfg(all(
    not(target_family = "wasm"),
    any(
        feature = "javascript-runner",
        feature = "luau-runner",
        feature = "python-runner"
    )
))]
pub mod script;
#[cfg(not(target_family = "wasm"))]
mod settings;
#[cfg(not(target_family = "wasm"))]
mod shared;
#[cfg(not(target_family = "wasm"))]
mod store;
#[cfg(all(not(target_family = "wasm"), feature = "testing"))]
pub mod testing;
#[cfg(not(target_family = "wasm"))]
mod time;
#[cfg(all(not(target_family = "wasm"), feature = "wasm-runner"))]
// § one c7aw13gws.c@btk5n
pub mod wasm;
#[cfg(not(target_family = "wasm"))]
mod worker;
#[cfg(not(target_family = "wasm"))]
mod workflow;

/// The scripts of one language: the kit of `script`, made for it.
macro_rules! runner {
    ($(#[$doc:meta])* $module:ident $feature:literal $language:ident) => {
        $(#[$doc])*
        #[cfg(all(not(target_family = "wasm"), feature = $feature))]
        pub mod $module {
            pub use crate::script::{Function, Limits, StepFunction, StepOptions, $language};
            #[cfg(feature = "luau-types")]
            pub use crate::script::Mistake;

            /// What the scripts of an embedder find beside Substantial's verbs.
            pub type Kit = crate::script::Kit<$language>;
            /// A script checked, with the kit it was made from.
            pub type Script = crate::script::Script<$language>;
        }
    };
}

runner! {
    /// The Luau runner. A script returns its workflow, a function of the context and the input:
    ///
    /// ```luau
    /// return function(c, input)
    ///   local scout = c:start("order", { task = "scout" })
    ///   c:wait_until(function() return scout:done() end, { timeout = minutes(5) })
    ///   return c:sh("git rev-parse HEAD")
    /// end
    /// ```
    luau "luau-runner" Luau
}

runner! {
    /// The JavaScript runner. A script exports its workflow, a function of the context and the input:
    ///
    /// ```js
    /// export default async (c, input) => {
    ///   const scout = await c.start("order", { task: "scout" });
    ///   await c.waitUntil(() => scout.done(), { timeout: minutes(5) });
    ///   return c.sh("git rev-parse HEAD");
    /// };
    /// ```
    ///
    /// One of TypeScript is compiled to JavaScript before.
    javascript "javascript-runner" JavaScript
}

runner! {
    /// The Python runner. A script defines its workflow, `main`, a function of the context and the
    /// input:
    ///
    /// ```python
    /// async def main(c, input):
    ///     scout = await c.start("order", {"task": "scout"})
    ///     await c.wait_until(scout.done, timeout=minutes(5))
    ///     return await c.sh("git rev-parse HEAD")
    /// ```
    python "python-runner" Python
}

#[cfg(not(target_family = "wasm"))]
pub use client::{
    Apart, ApartEvent, Change, Changes, Create, Entity, EntityRef, EntitySnapshot, Gap, Held,
    HistoryEvent, Imported, Lifetime, Message, Open, Projection, ResultWait, RetryRun, Run,
    RunInfo, RunStatus, ScheduleRun, SendMessage, Settled, StartRun, Substantial, Trial, WaitingOn,
    WorkerBuilder, entity, entity_request_id,
};
#[cfg(not(target_family = "wasm"))]
pub use cost::{Amount, Prices};
#[cfg(not(target_family = "wasm"))]
pub use error::{Continuation, Error, Failure, Result};
#[cfg(not(target_family = "wasm"))]
pub use observe::Observed;
#[cfg(not(target_family = "wasm"))]
pub use settings::Preset;
#[cfg(not(target_family = "wasm"))]
pub use shared::cost::{Budget, Cost, Meters};
#[cfg(not(target_family = "wasm"))]
pub use shared::{Permanent, days, hours, minutes, seconds};
#[cfg(not(target_family = "wasm"))]
pub use store::{Credentials, Keys, Password};
#[cfg(not(target_family = "wasm"))]
// § one c7aw13gws@8vama
pub use substantial_macros::{export, step, workflow};
#[cfg(not(target_family = "wasm"))]
pub use worker::Worker;
#[cfg(not(target_family = "wasm"))]
pub use workflow::{
    AsWorkflow, ChainResult, Child, Context, Cron, Handlers, IntoWorkflows, Iterate, Log, Poll,
    Receive, Retry, Schedule, SendFromWorkflow, StartChild, Step, Var, WaitUntil, Workflow, charge,
    heartbeat, step_key,
};

/// What the code `#[workflow]` and `#[step]` generate refers to; not an API.
#[doc(hidden)]
#[cfg(not(target_family = "wasm"))]
pub mod __macro;

/// What the tests reach beyond the API: store objects, every setting, waking a worker. Not an API.
#[doc(hidden)]
#[cfg(not(target_family = "wasm"))]
pub mod __internal {
    use std::sync::Arc;

    pub use crate::settings::{STORE_RETRY, StoreRetry};
    #[cfg(feature = "postgres")]
    pub use crate::store::PostgresStore;
    #[cfg(feature = "redis")]
    pub use crate::store::RedisStore;
    #[cfg(feature = "sqlite")]
    pub use crate::store::SqliteStore;
    pub use crate::store::{
        Capabilities, Cas, Clock, Create, DAY_MS, FsStore, ListWait, Listing, MemoryStore, Object,
        PostgresLocation, RedisLocation, Store, StoreFailure, StoreFuture, Topology, open,
    };
    #[cfg(feature = "s3")]
    pub use crate::store::{S3Location, S3Store};

    pub use crate::proto::layout::v1 as layout;
    pub use crate::workflow::schedule::{Plan, Skipped, iso, next_fire, parse, plan};

    use crate::client::{self, Source};
    use crate::{Worker, WorkerBuilder};

    /// `Substantial::create` on a store object.
    pub fn create(store: Arc<dyn Store>) -> client::Create {
        client::Create::new(Source::Store(store))
    }

    /// `Substantial::open` on a store object.
    pub fn open_store(store: Arc<dyn Store>) -> client::Open {
        client::Open::new(Source::Store(store))
    }

    /// `WorkerBuilder::set`, for any setting.
    pub fn set(builder: WorkerBuilder, name: &str, value: impl ToString) -> WorkerBuilder {
        builder.with(name, value, true)
    }

    /// Wakes the worker at once for a full scan of every workflow it serves.
    pub fn wake(worker: &Worker) {
        worker.wake();
    }

    /// A worker whose clock is the real one ahead by the milliseconds `ms` holds, which the test
    /// may change while it runs.
    pub fn shifted(
        mut builder: WorkerBuilder,
        ms: Arc<std::sync::atomic::AtomicI64>,
    ) -> WorkerBuilder {
        builder.shift = Some(ms);
        builder
    }
}

#[cfg(target_family = "wasm")]
// § one c7aw13gws.a@573zq
pub use substantial_wasm_sdk::*;
