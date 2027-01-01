#!/usr/bin/env bash
# build.sh <folder of the sources> <out.wasm>: QuickJS-NG, ada for its URLs, and our entry, not
# yet prepared.
set -euo pipefail
export LC_ALL=C
out=$2
here=$(cd "$(dirname "$0")" && pwd)
# From there by relative paths alone, so that no name of this machine enters the module.
mkdir -p "$1/javascript/shim"
cd "$1/javascript"
unzip -qo ../quickjs-amalgam.zip
# QuickJS knows which export is the default, including an alias or a re-export.
# § one cyfygr4fc@ypa3t
patch -s -p0 < "$here/quickjs-entry.patch"
unzip -qo ../ada-singleheader.zip
cp "$here"/*.c "$here"/*.h .
# Without the marks of their laws, whose pins would change the module.
for text in prelude.js web.js; do sed 's|^ *// §.*||' "$here/$text" > "$text"; done

# QuickJS includes setjmp.h for a part that no guest builds, and wasi-libc has none without exceptions.
: > shim/setjmp.h
# clang would run the wasm-opt it finds on the PATH, another on each machine.
flags=(--sysroot=../sysroot --target=wasm32-wasip1 --no-wasm-opt -O3 -flto -DNDEBUG -w)
../sdk/bin/clang++ "${flags[@]}" -std=c++20 -fno-exceptions -DADA_INCLUDE_URL_PATTERN=0 -c ada.cpp -o ada.o
../sdk/bin/clang "${flags[@]}" -mexec-model=reactor -D_GNU_SOURCE -D_WASI_EMULATED_SIGNAL \
  -D_WASI_EMULATED_PROCESS_CLOCKS -include malloc.h -Ishim -I. \
  -Wl,-z,stack-size=1048576 -Wl,--stack-first -Wl,--strip-all \
  -o "$out" guest.c web.c digest.c quickjs-amalgam.c ada.o -lc++ -lc++abi -lwasi-emulated-signal \
  -lwasi-emulated-process-clocks -lm
