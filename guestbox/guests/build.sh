#!/usr/bin/env bash
# build.sh [language]...: builds and prepares the guests, all of them without an argument, each into its
# crate of ../engines, and refuses one whose bytes are not those of SHA256SUMS. With RECORD=1 it writes them there instead.
set -euo pipefail
cd "$(dirname "$0")"

digest() {
  if command -v sha256sum > /dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | cut -d' ' -f1
}

machine=$(uname -s)
mkdir -p dist
sources=${GUESTBOX_SOURCES:-$PWD/dist/sources}
mkdir -p "$sources"
touch SHA256SUMS
languages=("$@")
if [ $# -eq 0 ]; then
  for build in */build.sh; do languages+=("$(dirname "$build")"); done
fi

# § one ar0x136wt.a@6fefc
fetch() {
  local sum name url
  while read -r sum name url; do
    case "$machine-$name" in Darwin-*-linux.tar.gz | Linux-*-macos.tar.gz) continue ;; esac
    [ -e "$sources/$name" ] || curl -sfL --retry 3 -o "$sources/$name" "$url"
    if [ "$(digest "$sources/$name")" != "$sum" ]; then
      echo "$name is not the source that $1 names: remove it from $sources" >&2
      exit 1
    fi
  done < "$1"
}

# The type checker of Luau is in the crate of its engine.
built() {
  case "$1" in luau-types) echo ../engines/luau/types.wasm ;; *) echo "../engines/$1/engine.wasm" ;; esac
}

# § ar0x136wt.b@4a1qm
compare() {
  local sum
  # rustc gives other bytes on each system: a lockfile names the sources of a guest in Rust.
  [ ! -e "$1/Cargo.lock" ] || return 0
  sum=$(digest "$(built "$1")")
  if [ -n "${RECORD:-}" ]; then
    { grep -v " $1.wasm$" SHA256SUMS || true; echo "$sum  $1.wasm"; } | sort -k2 > dist/sums
    mv dist/sums SHA256SUMS
  elif ! grep -qx "$sum  $1.wasm" SHA256SUMS; then
    echo "the guest $1 has the digest $sum, not the recorded one" >&2
    exit 1
  fi
}

# A guest is its language's own engine, from the release that `sources` or a lockfile names.
# § gng59xsjz@a03zb
engine() {
  [ ! -e "$1/sources" ] || fetch "$1/sources"
  "$1/build.sh" "$sources" "$PWD/dist/$1.raw.wasm"
}

fetch sources
./sdk.sh "$sources"
for language in "${languages[@]}"; do
  engine "$language"
  cargo run --quiet --release --manifest-path ../prepare/Cargo.toml -- \
    "dist/$language.raw.wasm" "$(built "$language")"
  compare "$language"
  echo "$language: $(wc -c < "$(built "$language")") bytes"
done
