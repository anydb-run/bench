#!/usr/bin/env bash
# Build ../ref/bench/go_tpc into bench/bin/go-tpc with the PostgreSQL
# compatibility patch (date column text and Q18 substitution parameter).
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
BENCH_DIR=$(cd "$DIR/.." && pwd)
SRC_DIR=${GO_TPC_SRC:-$(cd "$BENCH_DIR/../ref/bench/go_tpc" && pwd)}
OUT_BIN=${GO_TPC_BIN:-$BENCH_DIR/bin/go-tpc}

mkdir -p "$(dirname "$OUT_BIN")"
TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT
cp -a "$SRC_DIR/." "$TMP_DIR/"
patch -d "$TMP_DIR" -p0 < "$DIR/go_tpc.patch"
GO111MODULE=on go build -C "$TMP_DIR" -o "$OUT_BIN" ./cmd/go-tpc
echo "built $OUT_BIN"
