//! bashkit in WebAssembly, the engine that `guestbox` runs a shell with, behind its feature `shell`.

/// The module, for `Guest::compile` or `Guest::precompile_for` of `guestbox`.
pub static WASM: &[u8] = include_bytes!("../engine.wasm");
