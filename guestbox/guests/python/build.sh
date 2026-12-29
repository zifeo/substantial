#!/usr/bin/env bash
# build.sh <folder of the sources> <out.wasm>: CPython with zlib, SQLite, libmpdec and our entry, not yet
# prepared. It needs make, patch and a C compiler of this machine, for the Python that builds the other.
# Each build of Python has its own settings, in a subshell of its own.
# shellcheck disable=SC2030,SC2031
set -euo pipefail
export LC_ALL=C TZ=UTC SOURCE_DATE_EPOCH=0 PYTHONHASHSEED=0
out=$2
here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$1/python"
cd "$1/python"
jobs=${JOBS:-4}
# clang would run the wasm-opt it finds on the PATH, another on each machine.
target=(--sysroot="$PWD/../sysroot" --target=wasm32-wasip1 --no-wasm-opt "-ffile-prefix-map=$PWD=.")
clang() { ../sdk/bin/clang "${target[@]}" -DNDEBUG -w "$@"; }

quiet() {
  "$@" > log 2>&1 || {
    tail -40 log >&2
    exit 1
  }
}

unpack() {
  mkdir -p "$1"
  tar -xzf "../$2" -C "$1" --strip-components 1
}

# Modules that need a library of the machine, or that no script can use.
without() {
  for module in "$@"; do export "py_cv_module_$module=n/a"; done
}

libraries() {
  unpack zlib zlib-1.4.tar.gz
  unpack sqlite sqlite-autoconf-3550000.tar.gz
  unpack mpdecimal mpdecimal-4.0.1.tar.gz
  patch -s -p1 -d sqlite < "$here/sqlite.patch"
  mkdir -p include lib objects
  cp zlib/zlib.h zlib/zconf.h sqlite/sqlite3.h include
  sed 's/@MPD_HEADER_CONFIG@/#define MPD_CONFIG_32 1/' mpdecimal/libmpdec/mpdecimal.h.in > include/mpdecimal.h
  # zlib's gz*.c read and write files. The rest must know unistd.h, for the size of an offset that Python takes.
  for part in adler32 compress crc32 deflate infback inffast inflate inftrees trees uncompr zutil; do
    clang -O2 -DHAVE_UNISTD_H -c "zlib/$part.c" -o "objects/z_$part.o"
  done
  for part in basearith constants context convolute crt difradix2 fnt fourstep io mpalloc mpdecimal mpsignal \
    numbertheory sixstep transpose; do
    clang -O2 -DCONFIG_32 -DANSI -D_WASI_EMULATED_SIGNAL -Iinclude -c "mpdecimal/libmpdec/$part.c" -o "objects/mpd_$part.o"
  done
  # A database lives in memory: `vfs.c` is the whole system it runs on.
  clang -O2 -DSQLITE_OS_OTHER=1 -DSQLITE_THREADSAFE=0 -DSQLITE_TEMP_STORE=3 -DSQLITE_OMIT_LOAD_EXTENSION -DSQLITE_OMIT_WAL \
    -DSQLITE_OMIT_SHARED_CACHE -DSQLITE_DEFAULT_MEMSTATUS=0 -DSQLITE_ENABLE_MATH_FUNCTIONS -c sqlite/sqlite3.c -o objects/sqlite3.o
  clang -O2 -Iinclude -c "$here/vfs.c" -o objects/sqlite_vfs.o
  ../sdk/bin/llvm-ar rcsD lib/libz.a objects/z_*.o
  ../sdk/bin/llvm-ar rcsD lib/libmpdec.a objects/mpd_*.o
  ../sdk/bin/llvm-ar rcsD lib/libsqlite3.a objects/sqlite*.o
}

native() (
  mkdir -p native
  cd native
  export MODULE_BUILDTYPE=static
  without _bz2 _ctypes _curses _curses_panel _dbm _decimal _gdbm _hashlib _lzma _scproxy _sqlite3 _ssl _tkinter _uuid \
    _zstd readline zlib
  quiet ../cpython/configure --disable-test-modules --without-ensurepip
  # Its name ends in .exe where files ignore the case, beside the folder Python.
  exe=$(sed -n 's/^BUILDEXE=[[:space:]]*//p' Makefile)
  quiet make -j"$jobs" "python$exe"
  ln -sf "python$exe" run
)

wasi() (
  work=$PWD
  mkdir -p wasi
  cd wasi
  export MODULE_BUILDTYPE=static PKG_CONFIG=false HOSTRUNNER=false CONFIG_SITE=../cpython/Platforms/WASI/config.site-wasm32-wasi
  export CC="$work/../sdk/bin/clang ${target[*]}" CXX="$work/../sdk/bin/clang++ ${target[*]}"
  export CPP="$work/../sdk/bin/clang-cpp --sysroot=$work/../sysroot --target=wasm32-wasip1"
  export AR=$work/../sdk/bin/llvm-ar RANLIB=$work/../sdk/bin/llvm-ranlib
  export ZLIB_CFLAGS="-I$work/include" LIBSQLITE3_CFLAGS="-I$work/include" LIBMPDEC_CFLAGS="-I$work/include"
  export ZLIB_LIBS="-L$work/lib -lz" LIBSQLITE3_LIBS="-L$work/lib -lsqlite3" LIBMPDEC_LIBS="-L$work/lib -lmpdec"
  without _bz2 _codecs_cn _codecs_hk _codecs_iso2022 _codecs_jp _codecs_kr _codecs_tw _ctypes _dbm _gdbm _hashlib _lsprof \
    _lzma _multibytecodec _ssl _uuid _zstd readline
  quiet ../cpython/configure --prefix=/ --host=wasm32-wasip1 --build="$(sh ../cpython/config.guess)" \
    --with-build-python="$work/native/run" --disable-test-modules --without-ensurepip OPT="-DNDEBUG -O2"
  quiet make -j"$jobs" libpython3.15.a
)

# The first patch has a set walked in the order it was filled, where CPython follows the addresses.
# § encdn95s8@zpvhn
patched() {
  for change in "$here"/cpython-*.patch; do patch -s -p1 -d cpython < "$change"; done
}

# What takes minutes is made again only when something of it changed. The entry and the prelude change more.
made=$(cat "$here"/{build.sh,sources,*.patch,vfs.c} | cksum)
if [ "$(cat made 2> /dev/null)" != "$made" ]; then
  rm -rf made cpython include lib mpdecimal native objects sqlite tzdata wasi zlib
  libraries
  unpack cpython Python-3.15.3.tgz
  unpack tzdata tzdata-2026.6.tar.gz
  patched
  native
  wasi
  echo "$made" > made
fi

mkdir -p guest
cp "$here/guest.c" guest
# Without the marks of their laws, whose pins would change the module.
for text in world prelude fetch; do sed 's|^ *# §.*||' "$here/$text.py" > "guest/$text.py"; done
# Without the columns of its code, which only a traceback into the library would show.
PYTHONPATH=cpython/Lib native/run -X no_debug_ranges -S "$here/library.py" cpython/Lib tzdata/src/tzdata guest 2> log ||
  { cat log >&2; exit 1; }
# The stack lies below the data: one that runs out leaves the memory, and traps, before it writes over the
# heap. Python stops a recursion before that, and before the 3 MB of native stack that the host gives.
stack=786432
clang -O2 -mexec-model=reactor -DPy_BUILD_CORE_BUILTIN -DSHADOW_STACK=$stack --embed-dir=guest -Iguest -Iwasi \
  -Icpython/Include -Icpython/Include/internal -Wl,-z,stack-size=$stack -Wl,--stack-first -Wl,--strip-all -Wl,--gc-sections \
  -Wl,--fatal-warnings -o "$out" guest/guest.c wasi/Modules/config.o wasi/libpython3.15.a wasi/Modules/_hacl/*.a wasi/Modules/expat/*.a \
  -Llib -lz -lsqlite3 -lmpdec -ldl -lwasi-emulated-signal -lwasi-emulated-getpid -lwasi-emulated-process-clocks -lpthread -lm
