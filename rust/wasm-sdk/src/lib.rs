//! The Wasm workflow side of Substantial, which the crate `substantial` re-exports for wasm32: a
//! workflow and its steps, written as for the Rust host, compiled to a WebAssembly component that
//! a worker of the Rust host loads at run time.
//!
//! ```
//! # extern crate substantial_wasm_sdk as substantial;
//! use substantial as s;
//!
//! #[derive(serde::Deserialize)]
//! struct Input {
//!     name: String,
//! }
//!
//! #[s::step]
//! async fn greet(name: &str) -> Result<String, std::io::Error> {
//!     Ok(format!("hello {name}"))
//! }
//!
//! #[s::workflow]
//! async fn hello(c: s::Context, input: Input) -> s::Result<String> {
//!     c.sleep(s::seconds(1)).await?;
//!     greet(&input.name).await
//! }
//!
//! s::export!(hello, steps = [greet]);
//! # fn main() {}
//! ```
//!
//! Built with `cargo build --target wasm32-unknown-unknown`, then made a component with
//! `wasm-tools component new`.

extern crate self as substantial;

mod child;
mod context;
mod cost;
mod durations;
mod error;
mod executor;
mod iterate;
mod json;
mod messages;
mod poll;
mod saga;
mod schedule;
mod var;
mod workflow;

#[doc(hidden)]
pub mod __macro;

#[doc(hidden)]
pub mod __bindings {
    wit_bindgen::generate!({
        world: "module",
        path: "wit",
        pub_export_macro: true,
        export_macro_name: "__export_module",
        default_bindings_module: "::substantial::__bindings",
        runtime_path: "::substantial::__wit_bindgen::rt",
    });
}

#[doc(hidden)]
pub use wit_bindgen as __wit_bindgen;

// § one .:c7aw13gws@gdfcp
pub use child::{ChainResult, Child, StartChild};
pub use context::{
    Context, Log, Receive, SendFromWorkflow, Step, WaitUntil, charge, heartbeat, step_key,
};
pub use cost::{Budget, Cost, Meters};
pub use error::{Error, Failure, Permanent, Raised, Result, RunStatus};
pub use iterate::Iterate;
pub use messages::Handlers;
pub use poll::Poll;
pub use schedule::Schedule;
pub use var::Var;
pub use workflow::{AsWorkflow, Workflow};
// § one .:c7aw13gws@1dadm
pub use durations::{days, hours, minutes, seconds};
pub use substantial_macros::{wasm_export as export, wasm_step as step, wasm_workflow as workflow};

/// Exponential backoff for a step: every field is required, as in the Rust host.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Retry {
    pub max_attempts: u32,
    pub initial: std::time::Duration,
    pub max: std::time::Duration,
    pub multiplier: f64,
    /// How long the attempts last as a whole: none starts once it passed since the first did.
    pub deadline: Option<std::time::Duration>,
}
