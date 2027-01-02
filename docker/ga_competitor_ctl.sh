#!/usr/bin/env bash
# Lifecycle control script for latest GA competitor profiles (Step 5):
#   pg19, tidb85, redis88, valkey92, rustfs11, or all.
# Supports --dry-run for command verification in environments without Docker.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$DIR/lib.sh"

ENV_FILE=${ENV_FILE:-$DIR/.env}
COMPOSE_GA_FILE=${COMPOSE_GA_FILE:-$DIR/docker-compose.ga.yml}
load_env "$ENV_FILE"

ALL_PROFILES=(pg19 tidb85 redis88 valkey92 rustfs11)

usage() {
  cat <<'EOF'
Usage: ga_competitor_ctl.sh <command> [options] [target]

Commands:
  up <target>           Pull images, start strong-durability profile(s), wait healthy, and record version
  down <target>         Stop profile(s) with `down -v --remove-orphans`, clean temp data dir, and check `df -h`
  verify-clean          Verify no residual `ev1-*` / `anydb-bench-*` containers or anonymous/named volumes remain
  version <target>      Print/record actual service binary version (e.g. `rustfs --version`)
  help                  Show this help message

Targets:
  pg19 | tidb85 | redis88 | valkey92 | rustfs11 | all

Options:
  --dry-run             Print planned commands without invoking Docker or deleting files
  --data-dir <path>     Temporary host data directory to clean on `down`
  --version-out <path>  Optional file path to append recorded version output
EOF
}

DRY_RUN=0
DATA_DIR_ARG=${GA_TEMP_DATA_DIR:-}
VERSION_OUT=
POSITIONAL=()

while [ "$#" -gt 0 ]; do
  case "$1" in
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --data-dir)
      if [ "$#" -lt 2 ]; then
        echo "ga_competitor_ctl.sh: --data-dir requires a path" >&2
        exit 2
      fi
      DATA_DIR_ARG=$2
      shift 2
      ;;
    --data-dir=*)
      DATA_DIR_ARG=${1#*=}
      shift
      ;;
    --version-out)
      if [ "$#" -lt 2 ]; then
        echo "ga_competitor_ctl.sh: --version-out requires a path" >&2
        exit 2
      fi
      VERSION_OUT=$2
      shift 2
      ;;
    --version-out=*)
      VERSION_OUT=${1#*=}
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    --)
      shift
      while [ "$#" -gt 0 ]; do
        POSITIONAL+=("$1")
        shift
      done
      ;;
    -*)
      echo "ga_competitor_ctl.sh: unknown option '$1'" >&2
      usage >&2
      exit 2
      ;;
    *)
      POSITIONAL+=("$1")
      shift
      ;;
  esac
done

ACTION=${POSITIONAL[0]:-help}
TARGET=${POSITIONAL[1]:-}

if [ "$ACTION" = help ]; then
  usage
  exit 0
fi

# Format shell command safely for dry-run logging and execution.
run_or_print() {
  if [ "$DRY_RUN" -eq 1 ]; then
    printf '[dry-run]'
    printf ' %q' "$@"
    printf '\n'
    return 0
  fi
  "$@"
}

validate_target() {
  local target=$1
  case "$target" in
    pg19|tidb85|redis88|valkey92|rustfs11|all) return 0 ;;
    *)
      echo "ga_competitor_ctl.sh: invalid target '$target' (expected pg19|tidb85|redis88|valkey92|rustfs11|all)" >&2
      return 2
      ;;
  esac
}

resolve_profiles() {
  local target=$1
  if [ "$target" = all ]; then
    printf '%s\n' "${ALL_PROFILES[@]}"
  else
    printf '%s\n' "$target"
  fi
}

compose_base_cmd() {
  local target=$1
  local args=(docker compose --env-file "$ENV_FILE" -f "$COMPOSE_GA_FILE")
  local p
  while IFS= read -r p; do
    args+=(--profile "$p")
  done < <(resolve_profiles "$target")
  printf '%s\n' "${args[@]}"
}

record_profile_version() {
  local profile=$1
  local base_cmd=()
  local line
  while IFS= read -r line; do
    base_cmd+=("$line")
  done < <(compose_base_cmd "$profile")

  local svc=''
  local ver_cmd=()
  case "$profile" in
    pg19)
      svc=pg19
      ver_cmd=(postgres --version)
      ;;
    tidb85)
      svc=tidb
      ver_cmd=(/tidb-server -V)
      ;;
    redis88)
      svc=redis88
      ver_cmd=(redis-server --version)
      ;;
    valkey92)
      svc=valkey92
      ver_cmd=(valkey-server --version)
      ;;
    rustfs11)
      svc=rustfs11
      ver_cmd=(rustfs --version)
      ;;
  esac

  if [ "$DRY_RUN" -eq 1 ]; then
    run_or_print "${base_cmd[@]}" exec -T "$svc" "${ver_cmd[@]}"
    return 0
  fi

  local out='' err_file='' rc=0
  err_file=$(mktemp)
  if out=$("${base_cmd[@]}" exec -T "$svc" "${ver_cmd[@]}" 2>"$err_file"); then
    rm -f "$err_file"
    if [ -z "$out" ]; then
      echo "ga_competitor_ctl.sh: empty version output for profile '$profile'" >&2
      return 1
    fi
    printf '[version:%s] %s\n' "$profile" "$out"
    if [ -n "$VERSION_OUT" ]; then
      mkdir -p "$(dirname "$VERSION_OUT")"
      printf '[version:%s] %s\n' "$profile" "$out" >> "$VERSION_OUT"
    fi
  else
    rc=$?
    local err_msg=''
    err_msg=$(cat "$err_file" 2>/dev/null || true)
    rm -f "$err_file"
    echo "ga_competitor_ctl.sh: failed to query version for '$profile' (rc=$rc): ${err_msg:-no stderr}" >&2
    return "$rc"
  fi
}

normalize_cleanup_dir() {
  local dir=$1
  while [ "$dir" != "/" ] && [ "${dir%/}" != "$dir" ]; do
    dir=${dir%/}
  done
  printf '%s\n' "$dir"
}

is_safe_cleanup_dir() {
  local raw=$1
  [ -n "$raw" ] || return 1
  local dir
  dir=$(normalize_cleanup_dir "$raw")
  # Reject relative paths, duplicate slashes, dot/dot-dot traversal segments, and symlinks.
  case "$dir" in
    /*) ;;
    *) return 1 ;;
  esac
  case "$dir" in
    *//*|*/../*|*/..|*/./*|*/.)
      return 1
      ;;
  esac
  [ ! -L "$dir" ] || return 1
  case "$dir" in
    /tmp/anydb-bench-ga-?*|\
    /var/tmp/anydb-bench-ga-?*|\
    /tmp/ev1-results/pj_competitors/?*)
      return 0
      ;;
    *)
      return 1
      ;;
  esac
}

cleanup_temp_data_dirs() {
  local target=$1
  local dirs=()
  if [ -n "$DATA_DIR_ARG" ]; then
    dirs+=("$DATA_DIR_ARG")
  else
    local p
    while IFS= read -r p; do
      dirs+=("/tmp/anydb-bench-ga-${p}")
    done < <(resolve_profiles "$target")
  fi

  local raw_d d
  for raw_d in "${dirs[@]}"; do
    d=$(normalize_cleanup_dir "$raw_d")
    if ! is_safe_cleanup_dir "$d"; then
      echo "ga_competitor_ctl.sh: refusing unsafe cleanup path '$raw_d'" >&2
      return 2
    fi
    if [ -L "$d" ]; then
      echo "ga_competitor_ctl.sh: refusing symlink cleanup path '$d'" >&2
      return 2
    fi
    if [ "$DRY_RUN" -eq 1 ]; then
      run_or_print rm -rf "$d"
    elif [ -d "$d" ] && [ ! -L "$d" ]; then
      rm -rf "$d"
      echo "ga_competitor_ctl.sh: removed temp data dir '$d'"
    elif [ -e "$d" ]; then
      echo "ga_competitor_ctl.sh: refusing non-directory cleanup path '$d'" >&2
      return 2
    fi
  done
}

cmd_up() {
  local target=$1
  validate_target "$target" || exit $?
  if [ "$DRY_RUN" -eq 0 ]; then
    require_tools docker
  fi
  if [ ! -f "$COMPOSE_GA_FILE" ]; then
    echo "ga_competitor_ctl.sh: compose file not found: $COMPOSE_GA_FILE" >&2
    exit 1
  fi

  local base_cmd=()
  local line
  while IFS= read -r line; do
    base_cmd+=("$line")
  done < <(compose_base_cmd "$target")

  echo "ga_competitor_ctl.sh: starting target=$target os=$ANYDB_HOST_OS arch=$ANYDB_NATIVE_ARCH bench_cpus=$BENCH_CPUS"
  run_or_print "${base_cmd[@]}" pull --policy missing
  run_or_print "${base_cmd[@]}" up -d --wait

  local p
  while IFS= read -r p; do
    record_profile_version "$p"
  done < <(resolve_profiles "$target")
}

cmd_down() {
  local target=$1
  validate_target "$target" || exit $?
  if [ "$DRY_RUN" -eq 0 ]; then
    require_tools docker
  fi

  local base_cmd=()
  local line
  while IFS= read -r line; do
    base_cmd+=("$line")
  done < <(compose_base_cmd "$target")

  echo "ga_competitor_ctl.sh: tearing down target=$target"
  run_or_print "${base_cmd[@]}" down -v --remove-orphans
  cleanup_temp_data_dirs "$target"
  run_or_print df -h
}

cmd_version() {
  local target=$1
  validate_target "$target" || exit $?
  if [ "$DRY_RUN" -eq 0 ]; then
    require_tools docker
  fi
  local p
  while IFS= read -r p; do
    record_profile_version "$p"
  done < <(resolve_profiles "$target")
}

cmd_verify_clean() {
  if [ "$DRY_RUN" -eq 1 ]; then
    run_or_print docker ps -a --format '{{.Names}}'
    run_or_print docker volume ls --format '{{.Name}}'
    run_or_print docker volume ls -qf dangling=true
    echo "verify-clean: dry-run checked residual ev1-* / anydb-bench-* containers and anonymous/named volumes"
    return 0
  fi

  require_tools docker
  local dirty=0
  local leftover_containers leftover_named_vols leftover_dangling_vols

  leftover_containers=$(docker ps -a --format '{{.Names}}' 2>/dev/null | grep -E '^(ev1-|anydb-bench-)' || true)
  if [ -n "$leftover_containers" ]; then
    echo "verify-clean: FAIL residual containers detected:" >&2
    printf '%s\n' "$leftover_containers" | sed 's/^/  /' >&2
    dirty=1
  fi

  leftover_named_vols=$(docker volume ls --format '{{.Name}}' 2>/dev/null | grep -E '^(ev1-|anydb-bench-)' || true)
  if [ -n "$leftover_named_vols" ]; then
    echo "verify-clean: FAIL residual named volumes detected:" >&2
    printf '%s\n' "$leftover_named_vols" | sed 's/^/  /' >&2
    dirty=1
  fi

  # Anonymous Docker volumes use 64-hex-character names and remain dangling after incomplete teardown.
  leftover_dangling_vols=$(docker volume ls -qf dangling=true 2>/dev/null | grep -E '^[0-9a-f]{64}$' || true)
  if [ -n "$leftover_dangling_vols" ]; then
    echo "verify-clean: FAIL residual anonymous dangling volumes detected:" >&2
    printf '%s\n' "$leftover_dangling_vols" | sed 's/^/  /' >&2
    dirty=1
  fi

  if [ "$dirty" -ne 0 ]; then
    return 1
  fi
  echo "verify-clean: OK (no residual ev1-* / anydb-bench-* containers or anonymous volumes)"
}

case "$ACTION" in
  up)
    [ -n "$TARGET" ] || { echo "ga_competitor_ctl.sh: 'up' requires <target>" >&2; exit 2; }
    cmd_up "$TARGET"
    ;;
  down)
    [ -n "$TARGET" ] || { echo "ga_competitor_ctl.sh: 'down' requires <target>" >&2; exit 2; }
    cmd_down "$TARGET"
    ;;
  version)
    [ -n "$TARGET" ] || { echo "ga_competitor_ctl.sh: 'version' requires <target>" >&2; exit 2; }
    cmd_version "$TARGET"
    ;;
  verify-clean)
    cmd_verify_clean
    ;;
  *)
    echo "ga_competitor_ctl.sh: unknown command '$ACTION'" >&2
    usage >&2
    exit 2
    ;;
esac
