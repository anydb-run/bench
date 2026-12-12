#!/usr/bin/env bash
# Build ../ref/bench/memtier_benchmark (2.6.2) into bench/bin/memtier_benchmark.
#
# The reference tree stays untouched: the sources are copied into a private
# build directory first, then bootstrapped and compiled there.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
BENCH_DIR=$(cd "$DIR/.." && pwd)
SRC_DIR=${MEMTIER_SRC:-$(cd "$BENCH_DIR/../ref/bench/memtier_benchmark" && pwd)}
OUT_BIN=${MEMTIER_BIN:-$BENCH_DIR/bin/memtier_benchmark}
BUILD_DIR=${MEMTIER_BUILD_DIR:-$BENCH_DIR/target/memtier-build}

for tool in autoconf automake libtoolize pkg-config make tar; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "build_memtier: $tool is required" >&2
    exit 1
  fi
done

mkdir -p "$(dirname "$OUT_BIN")"
rm -rf "$BUILD_DIR"
mkdir -p "$BUILD_DIR"
tar -C "$SRC_DIR" --exclude=.git -cf - . | tar -C "$BUILD_DIR" -xf -

cd "$BUILD_DIR"
if [ ! -x ./configure ]; then
  autoreconf -ivf
fi
./configure
make -j"$(nproc)"
install -m 0755 memtier_benchmark "$OUT_BIN"
echo "built $OUT_BIN ($(./memtier_benchmark --version 2>&1 | head -n 1))"
