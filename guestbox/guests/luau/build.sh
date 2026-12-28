#!/usr/bin/env bash
# build.sh <folder of the sources> <out.wasm>: Luau and our entry, not yet prepared.
set -euo pipefail
export LC_ALL=C
out=$2
here=$(cd "$(dirname "$0")" && pwd)
# From there by relative paths alone, so that no name of this machine enters the module.
mkdir -p "$1/luau/guest" "$1/luau/objects"
cd "$1/luau"
tar -xzf ../luau-0.748.tar.gz
cp "$here"/*.cpp "$here"/*.h "$here"/*.luau guest
luau="luau-0.748"

flags=(--sysroot=../sysroot --target=wasm32-wasip1 -std=c++20 -O2 -DNDEBUG -fno-math-errno
  -ffunction-sections -fdata-sections -Wno-c23-extensions -DLUAI_MAXCSTACK=1000000 -D_WASI_EMULATED_PROCESS_CLOCKS)
# Exceptions of the standard form, which clang makes only when asked.
flags+=(-fwasm-exceptions -mllvm -wasm-use-legacy-eh=false)
for part in Common Ast Bytecode Compiler VM; do flags+=("-I$luau/$part/include"); done
flags+=("-I$luau/VM/src")
objects=()
running=0
for source in "$luau"/{Common,Ast,Bytecode,Compiler,VM}/src/*.cpp guest/*.cpp; do
  object=objects/${source//\//_}.o
  objects+=("$object")
  ../sdk/bin/clang++ "${flags[@]}" -c "$source" -o "$object" &
  running=$((running + 1))
  if [ "$running" -ge "${JOBS:-4}" ]; then
    wait
    running=0
  fi
done
wait
# The stack lies below the data: one that runs out leaves the memory, and traps, before it writes over
# the heap. clang would run the wasm-opt it finds on the PATH, another on each machine.
../sdk/bin/clang++ --sysroot=../sysroot --target=wasm32-wasip1 -O2 -fwasm-exceptions --no-wasm-opt -nostartfiles \
  -Wl,--no-entry -Wl,--gc-sections -Wl,--strip-all -Wl,--stack-first -Wl,-z,stack-size=786432 \
  -o "$out" "${objects[@]}" -lunwind -lwasi-emulated-process-clocks
