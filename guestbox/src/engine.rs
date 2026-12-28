//! The one engine of every guest in the process.

use std::sync::OnceLock;
use std::time::Duration;

use wasmtime::{Config, Engine};

use crate::Error;

/// How often a running script is asked what it spent: the grain of the bound on its time.
pub(crate) const TICK: Duration = Duration::from_millis(5);

/// The native stack of a turn, and what the guest may take of it. The rest is for the functions of
/// the embedder and of WASI, which run on the same stack.
const STACK: usize = 4 << 20;
const GUEST_STACK: usize = 3 << 20;

/// The settings that change the compiled code: a guest is compiled and loaded under the same.
fn code(config: &mut Config) {
    // § one qxt22jdjp.b@hxgr0
    #[cfg(feature = "compile")]
    config.cranelift_nan_canonicalization(true);
    config
        .relaxed_simd_deterministic(true)
        .epoch_interruption(true)
        .concurrency_support(false)
        // An image larger than this is copied at each start instead of mapped, CPython's among them.
        .memory_guaranteed_dense_image_size(256 << 20);
}

/// An engine that compiles for another machine, and runs nothing.
#[cfg(feature = "compile")]
pub(crate) fn other(target: &str, processor: Option<&str>) -> Result<Engine, Error> {
    const PROCESSORS: [&str; 3] = ["x86-64-v2", "x86-64-v3", "x86-64-v4"];
    let refused = |e: wasmtime::Error| Error::Guest(format!("{target}: {e:#}"));
    let mut config = Config::new();
    code(&mut config);
    config.target(target).map_err(refused)?;
    if let Some(processor) = processor {
        if !PROCESSORS.contains(&processor) || !target.starts_with("x86_64") {
            return Err(Error::Guest(format!(
                "{processor:?} is no processor of {target}, only {PROCESSORS:?} of x86_64"
            )));
        }
        // SAFETY: each only says which instructions there are, and a machine without them refuses the code.
        unsafe { config.cranelift_flag_enable(processor) };
    }
    Engine::new(&config).map_err(refused)
}

pub(crate) fn engine() -> Result<&'static Engine, Error> {
    static ENGINE: OnceLock<Result<Engine, String>> = OnceLock::new();
    let made = ENGINE.get_or_init(|| {
        let mut config = Config::new();
        code(&mut config);
        // § one r5tpbm4r8.a@kc8x4
        config.async_stack_size(STACK).max_wasm_stack(GUEST_STACK);
        let engine = Engine::new(&config).map_err(|e| format!("{e:#}"))?;
        let ticking = engine.clone();
        std::thread::Builder::new()
            .name("guestbox-clock".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(TICK);
                    ticking.increment_epoch();
                }
            })
            .map_err(|e| format!("its clock does not start: {e}"))?;
        Ok(engine)
    });
    made.as_ref().map_err(|e| Error::Guest(e.clone()))
}
