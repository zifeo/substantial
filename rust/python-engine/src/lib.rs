//! The engine of Substantial's Python runner: CPython as a guest of Guestbox, prepared with the verbs
//! of a workflow. `rust/guests/prepare.sh` builds `python.wasm`, which git does not hold.

/// The module, as `substantial`'s build script compiles it for the target.
pub static WASM: &[u8] = include_bytes!("../python.wasm");
