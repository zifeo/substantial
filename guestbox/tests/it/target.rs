//! A guest compiled on this machine for another.

use guestbox::Guest;

/// The smallest guest: the contract alone.
fn wasm() -> Vec<u8> {
    let path = format!("{}/engines/luau/engine.wasm", env!("CARGO_MANIFEST_DIR"));
    std::fs::read(path).unwrap()
}

fn open(name: &str, code: &[u8]) -> Result<Guest, guestbox::Error> {
    let path = std::env::temp_dir().join(format!("guestbox-{name}-{}", std::process::id()));
    std::fs::write(&path, code).unwrap();
    // SAFETY: the file is the one written above.
    let guest = unsafe { Guest::open(&path) };
    std::fs::remove_file(&path).unwrap();
    guest
}

fn here() -> String {
    let system = match std::env::consts::OS {
        "macos" => "apple-darwin",
        "windows" => "pc-windows-msvc",
        _ => "unknown-linux-gnu",
    };
    format!("{}-{system}", std::env::consts::ARCH)
}

#[test]
fn a_guest_for_the_least_processor_of_this_architecture_runs_here() {
    let least = (std::env::consts::ARCH == "x86_64").then_some("x86-64-v2");
    let code = Guest::precompile_for(&wasm(), &here(), least).unwrap();
    open("least", &code).unwrap();
}

#[test]
fn a_processor_is_one_of_its_architecture() {
    for (target, processor) in [
        ("aarch64-unknown-linux-gnu", Some("x86-64-v2")),
        ("x86_64-unknown-linux-gnu", Some("enable_pinned_reg")),
        ("nothing", None),
    ] {
        let refused = Guest::precompile_for(b"\0asm\x01\0\0\0", target, processor);
        assert!(refused.unwrap_err().to_string().contains(target));
    }
}

#[cfg(feature = "cross")]
#[test]
fn a_guest_for_another_architecture_is_refused_here() {
    let other = match std::env::consts::ARCH {
        "x86_64" => ("aarch64-unknown-linux-gnu", None),
        _ => ("x86_64-unknown-linux-gnu", Some("x86-64-v2")),
    };
    let code = Guest::precompile_for(&wasm(), other.0, other.1).unwrap();
    let refused = open("other", &code).unwrap_err().to_string();
    assert!(refused.contains("compiled for"), "{refused}");
}
