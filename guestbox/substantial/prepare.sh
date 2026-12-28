#!/usr/bin/env bash
# prepare.sh: prepares each guest of ../guests/dist with Substantial's prelude for its language, into dist/.
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p dist
for prelude in preludes/*; do
  language=$(basename "${prelude%.*}")
  raw=../guests/dist/$language.raw.wasm
  options=(--prelude "$prelude")
  [ ! -d "../guests/dist/$language.library" ] || options+=(--library "../guests/dist/$language.library")
  cargo run --quiet --release -p guestbox --features prepare --bin guestbox-prepare -- "$raw" "dist/$language.wasm" "${options[@]}"
done
