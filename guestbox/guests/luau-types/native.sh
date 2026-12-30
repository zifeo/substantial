#!/usr/bin/env bash
# native.sh <folder of the sources>: builds the same checker for this machine and refuses a case of which it says
# anything else than its `expected`. With RECORD=1 it writes it there instead. Runs after build.sh, which unpacks Luau.
set -euo pipefail
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
cd "$1/luau-types"
# `wait` does not say that a compiler failed: no object of before may stand for one that is missing.
rm -rf native
mkdir native
luau="luau-0.748"

flags=(-std=c++20 -O1 -DNDEBUG -w)
for part in Common Ast Bytecode Compiler VM Config Analysis; do flags+=("-I$luau/$part/include"); done
flags+=("-I$luau/VM/src")
objects=()
running=0
for source in "$luau"/{Common,Ast,Bytecode,Compiler,VM,Config,Analysis}/src/*.cpp "$here"/{native,system}.cpp; do
  object=native/${source//\//_}.o
  objects+=("$object")
  c++ "${flags[@]}" -c "$source" -o "$object" &
  running=$((running + 1))
  if [ "$running" -ge "${JOBS:-4}" ]; then
    wait
    running=0
  fi
done
wait
c++ -o native/check "${objects[@]}" -lpthread

wrong=0
for case in "$here"/cases/*/; do
  native/check "$case" "$here/cases/host.d.luau" > native/said
  if [ -n "${RECORD:-}" ]; then
    cp native/said "$case/expected"
  elif ! diff -u "$case/expected" native/said; then
    wrong=1
  fi
done
exit "$wrong"
