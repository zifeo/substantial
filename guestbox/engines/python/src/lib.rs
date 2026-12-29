//! CPython in WebAssembly, the engine that `guestbox` runs Python with, behind its feature `python`.

/// The module, for `Guest::compile` or `Guest::precompile_for` of `guestbox`.
pub static WASM: &[u8] = include_bytes!("../engine.wasm");
