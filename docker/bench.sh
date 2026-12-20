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
  help                   Show this help message
EOF
}

cmd_env_check() {
  check_host_interference
}

cmd_up() {
  local stack=${1:-pg}
  local compose_args=()
  require_tools docker
  while IFS= read -r line; do
    compose_args+=("$line")
  done < <(compose_file_args "$stack")

  echo "bench.sh: starting stack=$stack os=$ANYDB_HOST_OS arch=$ANYDB_NATIVE_ARCH bench_cpus=$BENCH_CPUS"
  docker compose --env-file "$ENV_FILE" "${compose_args[@]}" pull --policy missing
  docker compose --env-file "$ENV_FILE" "${compose_args[@]}" up -d

  case "$stack" in
    pg) "$DIR/wait_ready.sh" ;;
    valkey) "$DIR/wait_valkey_ready.sh" ;;
  esac
}

cmd_bench_oltp() {
  local profile=${BENCH_CARGO_PROFILE:-release}
  check_host_interference
  cd "$BENCH_DIR"
  echo "bench.sh: running ycsb (cargo profile=$profile, host=$ANYDB_HOST_OS/$ANYDB_NATIVE_ARCH, target=$ANYDB_RUST_TARGET)"
  exec cargo run --profile "$profile" -p anydb_bench --bin ycsb -- "$@"
}

cmd_bench_olap() {
  local profile=${BENCH_CARGO_PROFILE:-release}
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
  exec cargo run --profile "$profile" -p anydb_bench --bin analytic -- "${safe_defaults[@]}" "${forward_args[@]}"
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
  help|-h|--help) usage ;;
  *)
    echo "bench.sh: unknown command '$action'" >&2
    usage >&2
    exit 2
    ;;
esac
