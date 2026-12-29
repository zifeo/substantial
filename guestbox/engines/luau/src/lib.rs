//! Luau in WebAssembly, the engine that `guestbox` runs Luau with, behind its feature `luau`.

/// The module, for `Guest::compile` or `Guest::precompile_for` of `guestbox`.
pub static WASM: &[u8] = include_bytes!("../engine.wasm");

/// The type checker, for `Checker::compile` or `Guest::precompile_for` of `guestbox`.
#[cfg(feature = "types")]
pub static TYPES: &[u8] = include_bytes!("../types.wasm");
