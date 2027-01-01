#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
target=${CARGO_TARGET_DIR:-"$PWD/target"}
CARGO_PROFILE_RELEASE_OPT_LEVEL=s CARGO_PROFILE_RELEASE_STRIP=debuginfo \
  RUSTFLAGS='--cfg getrandom_backend="unsupported"' cargo build --locked --release \
  --target wasm32-unknown-unknown --manifest-path ../fs/Cargo.toml --target-dir "$target"
wasm-bindgen --target web --out-dir dist/fs "$target/wasm32-unknown-unknown/release/guestbox_fs.wasm"
cp src/runtime.mjs dist/
tsc -p tsconfig.json
