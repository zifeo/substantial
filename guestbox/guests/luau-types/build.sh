#!/usr/bin/env bash
# build.sh <folder of the sources> <out.wasm>: Luau's type checker and our entry, not yet prepared, from the
# release that the engine of Luau is built from.
set -euo pipefail
export LC_ALL=C
out=$2
here=$(cd "$(dirname "$0")" && pwd)
# From there by relative paths alone, so that no name of this machine enters the module.
# `wait` does not say that a compiler failed: no object of before may stand for one that is missing.
rm -rf "$1/luau-types/objects"
mkdir -p "$1/luau-types/guest" "$1/luau-types/objects"
cd "$1/luau-types"
tar -xzf ../luau-0.748.tar.gz
# A text crosses as it does to the engine: `read.cpp` and `write.cpp` are its own.
cp "$here"/*.cpp "$here"/../luau/{read.cpp,write.cpp,guest.h} guest
luau="luau-0.748"
rm "$luau/Analysis/src/TypedAllocator.cpp"

flags=(--sysroot=../sysroot --target=wasm32-wasip1 -std=c++20 -Os -DNDEBUG -fno-math-errno
  -ffunction-sections -fdata-sections -w -DLUAI_MAXCSTACK=1000000 -D_WASI_EMULATED_PROCESS_CLOCKS)
# Exceptions of the standard form, which clang makes only when asked.
flags+=(-fwasm-exceptions -mllvm -wasm-use-legacy-eh=false)
for part in Common Ast Bytecode Compiler VM Config Analysis; do flags+=("-I$luau/$part/include"); done
flags+=("-I$luau/VM/src")
objects=()
running=0
for source in "$luau"/{Common,Ast,Bytecode,Compiler,VM,Config,Analysis}/src/*.cpp guest/*.cpp; do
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
../sdk/bin/clang++ --sysroot=../sysroot --target=wasm32-wasip1 -Os -fwasm-exceptions --no-wasm-opt -nostartfiles \
  -Wl,--no-entry -Wl,--gc-sections -Wl,--strip-all -Wl,--stack-first -Wl,-z,stack-size=1048576 \
  -o "$out" "${objects[@]}" -lunwind
