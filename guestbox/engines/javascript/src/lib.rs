//! QuickJS-NG in WebAssembly, the engine that `guestbox` runs JavaScript with, behind its feature `javascript`.

/// The module, for `Guest::compile` or `Guest::precompile_for` of `guestbox`.
pub static WASM: &[u8] = include_bytes!("../engine.wasm");
