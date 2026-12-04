#!/usr/bin/env bash
# Build ../ref/bench/go_ycsb into bench/bin/go-ycsb.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
BENCH_DIR=$(cd "$DIR/.." && pwd)
SRC_DIR=${GO_YCSB_SRC:-$(cd "$BENCH_DIR/../ref/bench/go_ycsb" && pwd)}
OUT_BIN=${GO_YCSB_BIN:-$BENCH_DIR/bin/go-ycsb}

mkdir -p "$(dirname "$OUT_BIN")"
GO111MODULE=on go build -C "$SRC_DIR" -o "$OUT_BIN" ./cmd/go-ycsb
echo "built $OUT_BIN"
