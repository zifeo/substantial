#!/usr/bin/env bash
# sdk.sh <folder of the sources>: unpacks this machine's wasi-sdk and the sysroot beside their archives,
# once, as `sdk` and `sysroot`.
set -euo pipefail
cd "$1"
case "$(uname -s)-$(uname -m)" in
  Darwin-arm64) name=wasi-sdk-35.0-arm64-macos ;;
  Linux-x86_64) name=wasi-sdk-35.0-x86_64-linux ;;
  *)
    echo "no wasi-sdk is pinned for $(uname -sm)" >&2
    exit 1
    ;;
esac
[ ! -e sdk.done ] || exit 0
mkdir -p sdk sysroot
tar -xzf "$name.tar.gz" -C sdk --strip-components 1
# The libraries inside each wasi-sdk hold the paths of the machine that built it, another on each system.
# The sysroot released alone is one for all, and so are the guests.
tar -xzf wasi-sysroot-35.0.tar.gz -C sysroot --strip-components 1
touch sdk.done
