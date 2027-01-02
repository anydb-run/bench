#!/usr/bin/env bash
# Safe one-click benchmark entrypoint with OS-aware compose selection,
# preflight interference checks, and data-preservation defaults.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
BENCH_DIR=$(cd "$DIR/.." && pwd)
# shellcheck source=lib.sh
. "$DIR/lib.sh"

ENV_FILE=${ENV_FILE:-$DIR/.env}
load_env "$ENV_FILE"

usage() {
  cat <<'EOF'
Usage: bench.sh <command> [args...]

Commands:
  env-check              Detect host OS/arch/CPU, check host interference, verify running containers
  up [pg|valkey]         Pull missing images, start compose stack for this OS, and wait for readiness
  bench-oltp [args...]   Run env-check, then invoke ycsb with safe defaults
  bench-olap [args...]   Run env-check, then invoke analytic with --*-reuse-data --*-keep-data defaults
  score [--baseline f1,f2,...] <r1.json> [r2.json ...]
                         Compute per-suite, suite-balanced, and all-item geometric mean scores vs TiDB
  gate --baseline f1,f2,... --current c1,c2,... [args...]
                         Validate current reports against baseline regression thresholds
  help                   Show this help message
EOF
}

cmd_env_check() {
  check_host_interference
}

cmd_up() {
  local stack=${1:-pg}
  local compose_args=()
  local conf_dir=''
  local net_mode=''
  require_tools docker
  while IFS= read -r line; do
    compose_args+=("$line")
  done < <(compose_file_args "$stack")

  if [ "$stack" = pg ]; then
    conf_dir=$(resolve_pg_conf_dir)
    validate_pg_conf_dir "$conf_dir"
    export ANYDB_CONF_DIR="$conf_dir"
    net_mode=$(pg_network_mode)
    echo "bench.sh: starting stack=$stack os=$ANYDB_HOST_OS arch=$ANYDB_NATIVE_ARCH network_mode=$net_mode bench_cpus=$BENCH_CPUS conf_dir=$conf_dir"
  else
    echo "bench.sh: starting stack=$stack os=$ANYDB_HOST_OS arch=$ANYDB_NATIVE_ARCH bench_cpus=$BENCH_CPUS"
  fi
  docker compose --env-file "$ENV_FILE" "${compose_args[@]}" pull --policy missing
  docker compose --env-file "$ENV_FILE" "${compose_args[@]}" up -d

  case "$stack" in
    pg) "$DIR/wait_ready.sh" ;;
    valkey) "$DIR/wait_valkey_ready.sh" ;;
  esac
}

local_host_name() {
  local raw=''
  if [ -n "${ANYDB_LOCAL_HOST:-}" ]; then
    raw=$ANYDB_LOCAL_HOST
  else
    raw=$(hostname -s 2>/dev/null || uname -n 2>/dev/null || printf 'unknown')
  fi
  raw=$(printf '%s' "$raw" | tr '[:upper:]' '[:lower:]')
  case "$raw" in
    c-us-01|c1) printf 'c1\n' ;;
    *) printf '%s\n' "$raw" ;;
  esac
}

run_bench_bin() {
  local bin_name=$1
  local profile=$2
  shift 2

  local override_var=''
  case "$bin_name" in
    ycsb) override_var=${BENCH_YCSB_BIN:-} ;;
    analytic) override_var=${BENCH_ANALYTIC_BIN:-} ;;
  esac
  if [ -z "$override_var" ] && [ -n "${BENCH_BIN_DIR:-}" ]; then
    override_var="${BENCH_BIN_DIR%/}/${bin_name}"
  fi

  if [ -n "$override_var" ]; then
    if [ ! -x "$override_var" ]; then
      echo "bench.sh: prebuilt binary not executable: $override_var" >&2
      return 1
    fi
    exec "$override_var" "$@"
  fi

  if [ "$(local_host_name)" = c1 ]; then
    echo "bench.sh: refusing to invoke cargo build/run locally on c1; build on pj and set BENCH_BIN_DIR or BENCH_YCSB_BIN/BENCH_ANALYTIC_BIN" >&2
    return 1
  fi

  exec cargo run --profile "$profile" -p anydb_bench --bin "$bin_name" -- "$@"
}

cmd_bench_oltp() {
  local profile=${BENCH_CARGO_PROFILE:-bench}
  check_host_interference
  cd "$BENCH_DIR"
  echo "bench.sh: running ycsb (cargo profile=$profile, host=$ANYDB_HOST_OS/$ANYDB_NATIVE_ARCH, target=$ANYDB_RUST_TARGET)"
  run_bench_bin ycsb "$profile" "$@"
}

cmd_bench_olap() {
  local profile=${BENCH_CARGO_PROFILE:-bench}
  local allow_fresh=0
  local forward_args=()
  local arg
  for arg in "$@"; do
    if [ "$arg" = "--allow-fresh" ]; then
      allow_fresh=1
    else
      forward_args+=("$arg")
    fi
  done

  check_host_interference
  cd "$BENCH_DIR"

  local safe_defaults=()
  if [ "$allow_fresh" -eq 0 ]; then
    safe_defaults=(
      --tpch-reuse-data
      --tpch-keep-data
      --clickbench-reuse-data
      --clickbench-keep-data
    )
  fi

  echo "bench.sh: running analytic (cargo profile=$profile, reuse_keep_defaults=$((1 - allow_fresh)), host=$ANYDB_HOST_OS/$ANYDB_NATIVE_ARCH)"
  run_bench_bin analytic "$profile" "${safe_defaults[@]}" "${forward_args[@]}"
}

cmd_score() {
  require_tools python3
  python3 - "$@" <<'PY'
import json
import math
import os
import sys


def geomean(values):
  vals = [float(v) for v in values if v is not None and math.isfinite(float(v)) and float(v) > 0.0]
  if not vals:
    return None
  return math.exp(sum(math.log(v) for v in vals) / len(vals))


def inv(value):
  if value is None:
    return None
  v = float(value)
  return (1.0 / v) if math.isfinite(v) and v > 0.0 else None


def fmt_x(value):
  return "n/a" if value is None else f"{value:.3f}x"


def fmt_delta(cur, base):
  if cur is None or base is None or base <= 0.0:
    return "n/a"
  pct = (cur / base - 1.0) * 100.0
  return f"{pct:+.1f}%"


def parse_report(path):
  with open(path, "r", encoding="utf-8") as fh:
    data = json.load(fh)
  title = str(data.get("title", "")).lower()
  rows = data.get("row_li") or []
  summary = data.get("summary") or {}

  if "ycsb" in title or (rows and "ops_ratio" in rows[0]):
    suite = "ycsb"
    items = {}
    speedups = []
    for row in rows:
      key = f"{row['workload']}-{row['thread_cnt']}T"
      sp = row.get("ops_ratio")
      if sp is not None and float(sp) > 0.0:
        sp = float(sp)
        items[key] = sp
        speedups.append(sp)
    score = summary.get("score_vs_tidb")
    if score is None:
      score = geomean(speedups)
    extra = {
      "p50_ratio": summary.get("p50_ratio_geomean") if "p50_ratio_geomean" in summary else geomean(r.get("p50_ratio") for r in rows),
      "p99_ratio": summary.get("p99_ratio_geomean") if "p99_ratio_geomean" in summary else geomean(r.get("p99_ratio") for r in rows),
      "wins": sum(1 for r in rows if float(r.get("ops_ratio", 0.0)) > 1.0),
      "total": len(rows),
    }
    return suite, path, score, items, extra

  if "clickbench" in title or (rows and "warm_p50_ratio" in rows[0]):
    suite = "clickbench"
    items = {}
    speedups = []
    for row in rows:
      key = f"Q{row['query_index']}"
      sp = inv(row.get("warm_p50_ratio"))
      if sp is not None:
        items[key] = sp
        speedups.append(sp)
    score = summary.get("score_vs_tidb")
    if score is None:
      score = geomean(speedups)
    extra = {
      "cold_speedup": summary.get("cold_speedup_geomean") if "cold_speedup_geomean" in summary else geomean(inv(r.get("cold_ratio")) for r in rows),
      "p50_ratio": summary.get("warm_p50_ratio_geomean") if "warm_p50_ratio_geomean" in summary else geomean(r.get("warm_p50_ratio") for r in rows),
      "p99_ratio": summary.get("warm_p99_ratio_geomean") if "warm_p99_ratio_geomean" in summary else geomean(r.get("warm_p99_ratio") for r in rows),
      "wins": sum(1 for r in rows if 0.0 < float(r.get("warm_p50_ratio", 0.0)) < 1.0),
      "total": len(rows),
    }
    return suite, path, score, items, extra

  if "tpc-h" in title or "tpch" in title or (rows and "warm_ratio" in rows[0]):
    suite = "tpch"
    items = {}
    speedups = []
    for row in rows:
      name = row.get("name") or f"q{row['query_index']}"
      sp = inv(row.get("warm_ratio"))
      if sp is not None:
        items[name] = sp
        speedups.append(sp)
    score = summary.get("score_vs_tidb")
    if score is None:
      score = geomean(speedups)
    extra = {
      "cold_ratio": summary.get("cold_ratio_geomean") if "cold_ratio_geomean" in summary else geomean(r.get("cold_ratio") for r in rows),
      "warm_ratio": summary.get("warm_ratio_geomean") if "warm_ratio_geomean" in summary else geomean(r.get("warm_ratio") for r in rows),
      "multi_way_warm_ratio": summary.get("multi_way_warm_ratio_geomean") if "multi_way_warm_ratio_geomean" in summary else geomean(r.get("warm_ratio") for r in rows if r.get("multi_way_join")),
      "wins": sum(1 for r in rows if 0.0 < float(r.get("warm_ratio", 0.0)) < 1.0),
      "total": len(rows),
    }
    return suite, path, score, items, extra

  raise SystemExit(f"score: unrecognized report schema: {path}")


def load_set(paths):
  by_suite = {}
  all_items = {}
  for path in paths:
    suite, src, score, items, extra = parse_report(path)
    by_suite[suite] = {
      "path": src,
      "score": score,
      "items": items,
      "extra": extra,
    }
    for key, val in items.items():
      all_items[f"{suite}:{key}"] = val
  return by_suite, all_items


args = sys.argv[1:]
baseline_paths = []
run_paths = []
i = 0
while i < len(args):
  if args[i] == "--baseline":
    if i + 1 >= len(args):
      raise SystemExit("score: --baseline requires comma-separated file paths")
    baseline_paths.extend(p for p in args[i + 1].split(",") if p)
    i += 2
  elif args[i].startswith("--baseline="):
    baseline_paths.extend(p for p in args[i].split("=", 1)[1].split(",") if p)
    i += 1
  else:
    run_paths.append(args[i])
    i += 1

if not run_paths:
  raise SystemExit("Usage: bench.sh score [--baseline f1.json,f2.json,...] <r1.json> [r2.json ...]")

cur_suites, cur_items = load_set(run_paths)
base_suites, base_items = load_set(baseline_paths) if baseline_paths else ({}, {})

print("Suite scores (speedup vs TiDB, higher is better, > 1.000x beats TiDB):")
for suite in sorted(cur_suites):
  entry = cur_suites[suite]
  extra = entry["extra"]
  base_score = base_suites[suite]["score"] if suite in base_suites else None
  delta = f" (delta {fmt_delta(entry['score'], base_score)} vs {fmt_x(base_score)})" if base_score is not None else ""
  if suite == "ycsb":
    detail = f"p50_ratio={fmt_x(extra['p50_ratio'])} p99_ratio={fmt_x(extra['p99_ratio'])} wins={extra['wins']}/{extra['total']}"
  elif suite == "clickbench":
    detail = f"cold_speedup={fmt_x(extra['cold_speedup'])} p50_ratio={fmt_x(extra['p50_ratio'])} p99_ratio={fmt_x(extra['p99_ratio'])} wins={extra['wins']}/{extra['total']}"
  else:
    detail = f"cold_ratio={fmt_x(extra['cold_ratio'])} warm_ratio={fmt_x(extra['warm_ratio'])} multi_way_warm_ratio={fmt_x(extra['multi_way_warm_ratio'])} wins={extra['wins']}/{extra['total']}"
  print(f"  {suite:<12} {fmt_x(entry['score'])}{delta}  [{detail}]  ({os.path.basename(entry['path'])})")

common_suites = [s for s in sorted(cur_suites) if s in base_suites] if base_suites else sorted(cur_suites)
suite_balanced = geomean(cur_suites[s]["score"] for s in common_suites)
base_suite_balanced = geomean(base_suites[s]["score"] for s in common_suites) if base_suites else None

common_items = [k for k in sorted(cur_items) if k in base_items] if base_items else sorted(cur_items)
all_item_score = geomean(cur_items[k] for k in common_items)
base_all_item_score = geomean(base_items[k] for k in common_items) if base_items else None

print()
if base_suites:
  print(f"Suite-Balanced Geomean ({len(common_suites)} suites): {fmt_x(suite_balanced)} (delta {fmt_delta(suite_balanced, base_suite_balanced)} vs {fmt_x(base_suite_balanced)})")
  print(f"All-Item Geomean       ({len(common_items)} items):  {fmt_x(all_item_score)} (delta {fmt_delta(all_item_score, base_all_item_score)} vs {fmt_x(base_all_item_score)})")
  regressions = []
  for key in common_items:
    cur_v = cur_items[key]
    base_v = base_items[key]
    if base_v > 0.0:
      pct = (cur_v / base_v - 1.0) * 100.0
      if pct < 0.0:
        regressions.append((pct, key, base_v, cur_v))
  regressions.sort()
  if regressions:
    print()
    print("Top regressions (speedup vs TiDB):")
    for pct, key, base_v, cur_v in regressions[:10]:
      print(f"  {key:<18} {fmt_x(base_v)} -> {fmt_x(cur_v)} ({pct:+.1f}%)")
  else:
    print()
    print("Top regressions: none")
else:
  print(f"Suite-Balanced Geomean ({len(common_suites)} suites): {fmt_x(suite_balanced)}")
  print(f"All-Item Geomean       ({len(common_items)} items):  {fmt_x(all_item_score)}")
PY
}

cmd_gate() {
  require_tools python3
  exec python3 "$DIR/gate.py" "$@"
}

action=${1:-help}
if [ "$#" -gt 0 ]; then
  shift
fi

case "$action" in
  env-check) cmd_env_check "$@" ;;
  up) cmd_up "$@" ;;
  bench-oltp) cmd_bench_oltp "$@" ;;
  bench-olap) cmd_bench_olap "$@" ;;
  score) cmd_score "$@" ;;
  gate) cmd_gate "$@" ;;
  help|-h|--help) usage ;;
  *)
    echo "bench.sh: unknown command '$action'" >&2
    usage >&2
    exit 2
    ;;
esac
