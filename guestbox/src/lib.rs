//! Runs a script of an unknown author, in JavaScript, Python or Luau, inside WebAssembly, within
//! a memory and a processor time.
//!
//! A script is a machine of turns. [`Guest::start`] gives the first one: the calls the script
//! makes, or its end. [`Running::answer`] answers one call and gives the next turn. Between two
//! turns nothing of the script runs, so an embedder may drop it, and replay it later with the
//! same answers.
//!
//! ```no_run
//! # use guestbox::{End, Guest, Limits, Script, World};
//! # fn load() -> Vec<u8> { vec![] }
//! # fn fetch(_: &[serde_json::Value]) -> serde_json::Value { serde_json::Value::Null }
//! # #[cfg(feature = "compile")]
//! # fn main() -> Result<(), guestbox::Error> {
//! let guest = Guest::compile(&load())?;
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
//! # #[cfg(not(feature = "compile"))]
//! # fn main() {}
//! ```

mod engine;
mod guest;
mod held;
mod running;
mod turn;
mod wasi;
mod world;

pub use guest::Guest;
pub use running::Running;
pub use turn::{Bound, Call, End, Failure, Raised, Script, Turn};
pub use world::{Limits, World};

/// Why a guest does not load or a script does not start. A script's own errors are its [`End`].
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("the guest does not load: {0}")]
    Guest(String),
    #[error("the limits do not hold: {0}")]
    Limits(String),
}
