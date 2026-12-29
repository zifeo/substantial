#!/usr/bin/env bash
# prepare.sh [language]...: gives each engine that ../../guestbox/guests/build.sh built Substantial's verbs,
# the prelude of its language in ../src/script/preludes. The one of Python goes to ../python-engine, out of
# git, and SHA256SUMS records all: a change of one is a change someone reviewed. With RECORD=1 it writes
# the digests there instead of comparing them.
set -euo pipefail
cd "$(dirname "$0")"
built=../../guestbox/guests/dist

digest() {
  if command -v sha256sum > /dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1
}

languages=("$@")
[ $# -gt 0 ] || languages=(luau javascript python)
touch SHA256SUMS
for language in "${languages[@]}"; do
  out=$language.wasm
  [ "$language" != python ] || out=../python-engine/python.wasm
  # Without the marks of their laws, whose pins would change the engine.
  sed -E 's@^ *(--|//|#) §.*@@' ../src/script/preludes/"$language".* > "$built/$language.prelude"
  options=(--prelude "$built/$language.prelude")
  [ ! -d "$built/$language.library" ] || options+=(--library "$built/$language.library")
  cargo run --quiet --release --manifest-path ../../guestbox/prepare/Cargo.toml -- \
    "$built/$language.raw.wasm" "$out" "${options[@]}"
  sum=$(digest "$out")
  if [ -n "${RECORD:-}" ]; then
    { grep -v " $language.wasm$" SHA256SUMS || true; echo "$sum  $language.wasm"; } | sort -k2 > sums
    mv sums SHA256SUMS
  elif ! grep -qx "$sum  $language.wasm" SHA256SUMS; then
    echo "the engine of $language has the digest $sum, not the recorded one" >&2
    exit 1
  fi
done
