//! Runs a script of an unknown author, in JavaScript, Python, Luau or a shell, inside WebAssembly, within
//! a memory and a processor time.
//!
//! A script is a machine of turns. [`Guest::start`] gives the first one: the calls the script
//! makes, or its end. [`Running::answer`] answers one call and gives the next turn. Between two
//! turns nothing of the script runs, so an embedder may drop it, and replay it later with the
//! same answers.
//!
//! ```no_run
//! # use guestbox::{End, Guest, Limits, Script, World};
//! # fn fetch(_: &[serde_json::Value]) -> serde_json::Value { serde_json::Value::Null }
//! # #[cfg(all(feature = "compile", feature = "javascript"))]
//! # fn main() -> Result<(), guestbox::Error> {
//! let guest = Guest::compile(guestbox::engines::JAVASCRIPT)?;
//! let script = Script {
//!     name: "flow.js",
//!     source: "export default async (host, input) => (await host.fetch(input)).length",
//!     input: &"https://example.com".into(),
//!     calls: &["fetch"],
//!     modules: Default::default(),
//! };
//! let limits = Limits { memory: 32 << 20, compute: std::time::Duration::from_millis(200), text: 1 << 20 };
//! let (mut running, mut turn) = guest.start(&script, limits, World::default())?;
//! while turn.end.is_none() {
//!     let call = &turn.calls[0];
//!     turn = running.answer(call.id, Ok(fetch(&call.args)));
//! }
//! assert!(matches!(turn.end, Some(End::Done(_))));
//! # Ok(())
//! # }
//! # #[cfg(not(all(feature = "compile", feature = "javascript")))]
//! # fn main() {}
//! ```

mod cell;
mod engine;
mod guest;
mod held;
mod image;
mod running;
mod runtime;
mod turn;
mod types;
mod wasi;
mod world;

/// The engines, one per feature, for [`Guest::compile`] or [`Guest::precompile_for`]. Each is a crate of
/// its own, so that a program downloads those it names.
pub mod engines {
    #[cfg(feature = "javascript")]
    pub use guestbox_javascript::WASM as JAVASCRIPT;
    /// The type checker of Luau, for [`Checker::compile`](crate::Checker::compile).
    #[cfg(feature = "luau-types")]
    pub use guestbox_luau::TYPES as LUAU_TYPES;
    #[cfg(feature = "luau")]
    pub use guestbox_luau::WASM as LUAU;
    #[cfg(feature = "python")]
    pub use guestbox_python::WASM as PYTHON;
    #[cfg(feature = "shell")]
    pub use guestbox_shell::WASM as SHELL;
}

pub use guest::Guest;
pub use running::Running;
pub use runtime::{Runtime, Session};
pub use turn::{Bound, Call, End, Failure, Raised, Script, Turn};
pub use types::{Checker, Mistake, Typed};
pub use world::{Limits, World};

/// Why a guest does not load or a script does not start. A script's own errors are its [`End`].
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the guest does not load: {0}")]
    Guest(String),
    #[error("the embedder's prelude does not load: {0}")]
    Prelude(String),
    #[error("the definitions do not load: {0}")]
    Definitions(String),
    #[error("the check of the types passed a bound: {0:?}")]
    Stopped(Bound),
    #[error("the limits do not hold: {0}")]
    Limits(String),
}
