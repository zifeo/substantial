use std::path::PathBuf;

fn main() {
    // Built for wasm32, the crate is the API of a Wasm workflow, which holds neither the core nor
    // the protocol.
    let family = std::env::var("CARGO_CFG_TARGET_FAMILY").expect("CARGO_CFG_TARGET_FAMILY");
    if family.split(',').any(|f| f == "wasm") {
        return;
    }
    // Read when the script runs, not when it is compiled: a shared target dir reuses one script
    // binary across checkouts. `proto` and `wasm` are symlinks to the repository's single
    // copies: cargo package follows them, so the published crate carries the files themselves.
    let root = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let proto = root.join("proto");
    let files = [
        "substantial/layout/v1/layout.proto",
        "substantial/boundary/v1/boundary.proto",
        "substantial/boundary/v1/run.proto",
        "substantial/boundary/v1/agent.proto",
        "substantial/boundary/v1/plan.proto",
    ];
    let fds = protox::compile(files, [&proto]).expect("compile protos");
    prost_build::Config::new()
        .compile_fds(fds)
        .expect("generate prost code");
    println!("cargo:rerun-if-changed={}", proto.display());
    for file in ["wasm/substantial.wasm", "wasm/SHA256SUMS"] {
        println!("cargo:rerun-if-changed={}", root.join(file).display());
    }
    precompile(&root);
    #[cfg(feature = "script-runner")]
    engines(&root);
}

/// Compiles the engines of the scripts' languages for the target, as the core: each is a guest of
/// Guestbox with Substantial's verbs, which `guests/prepare.sh` makes.
#[cfg(feature = "script-runner")]
fn engines(root: &std::path::Path) {
    let out = PathBuf::from(std::env::var("OUT_DIR").expect("OUT_DIR"));
    let target = std::env::var("TARGET").expect("TARGET");
    let shipped = |language: &str| {
        let path = root.join(format!("guests/{language}.wasm"));
        println!("cargo:rerun-if-changed={}", path.display());
        std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()))
    };
    let mut wasm: Vec<(&str, Vec<u8>)> = Vec::new();
    if cfg!(feature = "luau-runner") {
        wasm.push(("luau", shipped("luau")));
    }
    if cfg!(feature = "javascript-runner") {
        wasm.push(("javascript", shipped("javascript")));
    }
    #[cfg(feature = "python-runner")]
    wasm.push(("python", substantial_python_engine::WASM.to_vec()));
    for (language, wasm) in wasm {
        let compiled = guestbox::Guest::precompile_for(&wasm, &target, None);
        let compiled = compiled.unwrap_or_else(|e| panic!("compile {language}: {e}"));
        std::fs::write(out.join(format!("{language}.cwasm")), compiled).expect("write an engine");
    }
}

/// Compiles the core for the target once, here, so that a process loads it without a compiler of
/// its own: Cranelift takes more room in a program than all the rest of the host. The wasm is
/// copied next to it, so that the bytes the host verifies are the ones compiled.
fn precompile(root: &std::path::Path) {
    let out = PathBuf::from(std::env::var("OUT_DIR").expect("OUT_DIR"));
    let wasm = std::fs::read(root.join("wasm/substantial.wasm")).expect("read the core");
    let target = std::env::var("TARGET").expect("TARGET");
    // Named by the error of a core that does not load.
    println!("cargo:rustc-env=SUBSTANTIAL_TARGET={target}");
    let mut config = wasmtime::Config::new();
    config
        .target(&target)
        .expect("a target wasmtime compiles for");
    // As the engine that loads it (`src/core/module.rs`).
    config.concurrency_support(false);
    let engine = wasmtime::Engine::new(&config).expect("a wasmtime engine");
    let compiled = engine
        .precompile_module(&wasm)
        .expect("precompile the core");
    std::fs::write(out.join("substantial.wasm"), &wasm).expect("copy the core");
    std::fs::write(out.join("substantial.cwasm"), compiled).expect("write the compiled core");
}
