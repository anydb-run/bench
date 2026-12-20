#!/usr/bin/env bash
# Shared helper library for bench/docker scripts.
# Source this file; do not execute it directly.

BENCH_DOCKER_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=env_detect.sh
. "$BENCH_DOCKER_DIR/env_detect.sh"

# Load key=value settings from an env file when present.
load_env() {
  local env_file=${1:-$BENCH_DOCKER_DIR/.env}
  if [ -f "$env_file" ]; then
    set -a
    # shellcheck disable=SC1090
    . "$env_file"
    set +a
  fi
}

# Ensure every named command is available on PATH.
require_tools() {
  local tool
  for tool in "$@"; do
    if ! command -v "$tool" >/dev/null 2>&1; then
      echo "${0##*/}: $tool is required" >&2
      return 1
    fi
  done
}

# Probe an HTTP health endpoint on loopback.
http_probe() {
  local port=$1
  local path=$2
  curl -fsS --max-time 2 "http://127.0.0.1:$port$path" >/dev/null 2>&1
}

# Emit docker compose -f flags for stack ("pg" or "valkey") on the current OS.
compose_file_args() {
  local stack=${1:-pg}
  case "$stack" in
    pg)
      printf '%s\n' -f "$BENCH_DOCKER_DIR/docker-compose.yml"
      if [ "$ANYDB_HOST_OS" = linux ]; then
        printf '%s\n' -f "$BENCH_DOCKER_DIR/docker-compose.linux.yml"
      fi
      ;;
    valkey)
      printf '%s\n' -f "$BENCH_DOCKER_DIR/docker-compose.valkey.yml"
      if [ "$ANYDB_HOST_OS" = linux ]; then
        printf '%s\n' -f "$BENCH_DOCKER_DIR/docker-compose.valkey.linux.yml"
      fi
      ;;
    *)
      echo "lib.sh: unknown stack '$stack' (expected pg or valkey)" >&2
      return 2
      ;;
  esac
}

# Inspect the ELF e_machine field of a container entrypoint binary without
# needing a shell inside distroless images. Prints amd64/arm64, or empty if
# the entrypoint is not an ELF binary or cannot be inspected.
container_elf_arch() {
  local cid=$1
  local ep
  ep=$(docker inspect -f '{{if .Config.Entrypoint}}{{index .Config.Entrypoint 0}}{{end}}' "$cid" 2>/dev/null || true)
  case "$ep" in
    /*) ;;
    *) return 0 ;;
  esac
  local hdr
  hdr=$( { docker cp "$cid:$ep" - 2>/dev/null || true; } \
    | { tar -xO 2>/dev/null || true; } \
    | head -c 20 \
    | od -An -tx1 2>/dev/null \
    | tr -d ' \n' || true )
  case "$hdr" in
    7f454c46*3e00) printf 'amd64\n' ;;
    7f454c46*b700) printf 'arm64\n' ;;
    *) ;;
  esac
}

# Verify a container image architecture, runtime cmdline, and entrypoint ELF
# match the host native architecture without QEMU user-mode emulation.
check_container_native_no_qemu() {
  local cid=$1
  local label=${2:-$1}
  local img img_arch pid cmdline elf_arch

  img=$(docker inspect -f '{{.Config.Image}}' "$cid" 2>/dev/null) || {
    echo "${0##*/}: container $label not found" >&2
    return 1
  }
  img_arch=$(docker image inspect -f '{{.Architecture}}' "$img" 2>/dev/null || true)
  if [ "$img_arch" != "$ANYDB_NATIVE_ARCH" ]; then
    echo "${0##*/}: $label ($img) arch=$img_arch does not match host arch=$ANYDB_NATIVE_ARCH" >&2
    return 1
  fi

  cmdline=''
  pid=$(docker inspect -f '{{.State.Pid}}' "$cid" 2>/dev/null || echo 0)
  if [ "$pid" -gt 0 ] 2>/dev/null && [ -r "/proc/$pid/cmdline" ]; then
    cmdline=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
  else
    # Fallback for macOS hosts or restricted host /proc; distroless images
    # without sh silently fall through to the ELF header check below.
    cmdline=$(docker exec "$cid" sh -c 'tr "\0" " " < /proc/1/cmdline' 2>/dev/null || true)
  fi
  if [ -n "$cmdline" ] && printf '%s\n' "$cmdline" | grep -q 'qemu-'; then
    echo "${0##*/}: $label (pid=$pid) is running under QEMU emulation" >&2
    return 1
  fi

  elf_arch=$(container_elf_arch "$cid")
  if [ -n "$elf_arch" ] && [ "$elf_arch" != "$ANYDB_NATIVE_ARCH" ]; then
    echo "${0##*/}: $label entrypoint ELF arch=$elf_arch does not match host arch=$ANYDB_NATIVE_ARCH" >&2
    return 1
  fi
  return 0
}

# Run host-side interference checks (warn only for external processes; never kill).
# Returns non-zero only if a running anydb-bench container fails native/no-QEMU checks.
check_host_interference() {
  local rc=0
  local governor disk_free nofile_limit
  local ps_out high_cpu stale_anydbd running_li cid name

  echo "env-check: os=$ANYDB_HOST_OS arch=$ANYDB_NATIVE_ARCH platform=$ANYDB_NATIVE_PLATFORM"
  echo "env-check: cpu_cores=$ANYDB_CPU_CORES bench_cores=$ANYDB_BENCH_CORES bench_cpus=$BENCH_CPUS rust_target=$ANYDB_RUST_TARGET"

  # Check symmetric core count hint against static templates.
  local tidb_procs
  tidb_procs=$(awk -F= '/^[[:space:]]*max-procs[[:space:]]*=/ { gsub(/[[:space:]]/, "", $2); print $2; exit }' "$BENCH_DOCKER_DIR/tidb.toml" 2>/dev/null || true)
  if [ -n "$tidb_procs" ] && [ "$tidb_procs" != "$ANYDB_BENCH_CORES" ]; then
    echo "env-check: WARN tidb.toml max-procs=$tidb_procs differs from ANYDB_BENCH_CORES=$ANYDB_BENCH_CORES"
  fi

  nofile_limit=$(ulimit -n 2>/dev/null || echo unknown)
  echo "env-check: ulimit_nofile=$nofile_limit"
  case "$nofile_limit" in
    ''|*[!0-9]*|unlimited) ;;
    *)
      if [ "$nofile_limit" -lt 16384 ]; then
        echo "env-check: WARN ulimit -n ($nofile_limit) < 16384"
      fi
      ;;
  esac

  disk_free=$(df -Pk "$BENCH_DOCKER_DIR" 2>/dev/null | awk 'NR==2 { printf "%d", $4 / 1048576 }' || echo unknown)
  echo "env-check: disk_free_gib=$disk_free"
  case "$disk_free" in
    ''|*[!0-9]*) ;;
    *)
      if [ "$disk_free" -lt 10 ]; then
        echo "env-check: WARN free disk space (${disk_free} GiB) < 10 GiB"
      fi
      ;;
  esac

  if [ "$ANYDB_HOST_OS" = linux ] && [ -r /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor ]; then
    governor=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo unknown)
    echo "env-check: cpu_governor=$governor"
    if [ "$governor" != performance ]; then
      echo "env-check: WARN CPU governor is '$governor' (consider 'performance' for stable timings)"
    fi
  fi

  if [ "$ANYDB_HOST_OS" = linux ]; then
    ps_out=$(ps -eo pid,pcpu,comm,args --no-headers 2>/dev/null || true)
  else
    ps_out=$(ps -eo pid,pcpu,comm,args 2>/dev/null | sed '1d' || true)
  fi

  stale_anydbd=$(printf '%s\n' "$ps_out" | awk '$3 == "anydbd" || $4 ~ /(^|\/)anydbd$/ { print $1 ":" $2 "%:" $4 }')
  if [ -n "$stale_anydbd" ]; then
    echo "env-check: WARN running anydbd process(es):"
    printf '%s\n' "$stale_anydbd" | sed 's/^/  /'
  fi

  high_cpu=$(printf '%s\n' "$ps_out" | awk '
    $1 != "'"$$"'" && ($2 + 0 >= 25.0 || $0 ~ /qemu-system-/) {
      printf "%s:%s%%:%s\n", $1, $2, $3
    }
  ')
  if [ -n "$high_cpu" ]; then
    echo "env-check: WARN external high-CPU or emulator process(es) (not killed):"
    printf '%s\n' "$high_cpu" | sed 's/^/  /'
  fi

  if command -v docker >/dev/null 2>&1; then
    running_li=$(docker ps --filter 'name=^anydb-bench' --format '{{.ID}} {{.Names}}' 2>/dev/null || true)
    if [ -n "$running_li" ]; then
      while read -r cid name; do
        [ -n "$cid" ] || continue
        if check_container_native_no_qemu "$cid" "$name"; then
          echo "env-check: container $name native=$ANYDB_NATIVE_ARCH qemu=none"
        else
          echo "env-check: FAIL container $name failed native/no-QEMU check" >&2
          rc=1
        fi
      done <<< "$running_li"
    else
      echo "env-check: no running anydb-bench containers found"
    fi
  else
    echo "env-check: WARN docker command not available; skipped container checks"
  fi

  return "$rc"
}
