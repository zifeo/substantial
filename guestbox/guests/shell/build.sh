#!/usr/bin/env bash
# build.sh <folder of the sources> <out.wasm>: bashkit and our entry, not yet prepared. Cargo.lock names
# its sources by their digests.
set -euo pipefail
cd "$(dirname "$0")"
work=$1/shell
# No path of this machine enters the module.
export RUSTFLAGS="--cfg getrandom_backend=\"custom\" --remap-path-prefix=$PWD=. --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=cargo"
export CARGO_TARGET_DIR=$work CARGO_BUILD_BUILD_DIR=$work
cargo build --quiet --locked --release --target wasm32-unknown-unknown
cp "$work/wasm32-unknown-unknown/release/guestbox_shell.wasm" "$2"
