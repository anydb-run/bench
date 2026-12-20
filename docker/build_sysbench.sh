#!/usr/bin/env bash
# Build ../ref/bench/sysbench with both the PostgreSQL and MySQL drivers.
#
# sysbench generates Lua bytecode headers whose C identifiers embed the source
# path, so an out-of-tree build breaks on absolute paths. The script copies the
# read-only upstream checkout into bench/target/sysbench-src and builds in
# place there. The binary resolves the bundled oltp_*.lua workloads through
# LUA_PATH; the runner points it at ../ref/bench/sysbench/src/lua.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$DIR/lib.sh"

BENCH_DIR=$(cd "$DIR/.." && pwd)
SRC_DIR=${SYSBENCH_SRC:-$(cd "$BENCH_DIR/../ref/bench/sysbench" && pwd)}
OUT_BIN=${SYSBENCH_BIN:-$BENCH_DIR/bin/sysbench}
BUILD_SRC=${SYSBENCH_BUILD_SRC:-$BENCH_DIR/target/sysbench-src}
JOBS=${SYSBENCH_JOBS:-$ANYDB_CPU_CORES}
CONFIGURE_ARGS=${SYSBENCH_CONFIGURE_ARGS:---with-pgsql --with-mysql}

rm -rf "$BUILD_SRC"
mkdir -p "$BUILD_SRC"
cp -a "$SRC_DIR/." "$BUILD_SRC/"

cd "$BUILD_SRC"
if [ ! -x ./configure ]; then
  ./autogen.sh
fi
# shellcheck disable=SC2086
./configure $CONFIGURE_ARGS
make -j "$JOBS"

mkdir -p "$(dirname "$OUT_BIN")"
cp src/sysbench "$OUT_BIN"
echo "built $OUT_BIN"
