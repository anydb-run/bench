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

# Report effective Docker networking mode for the pg stack.
pg_network_mode() {
  if [ "$ANYDB_HOST_OS" = linux ]; then
    printf 'host\n'
  else
    printf 'bridge\n'
  fi
}

# Canonicalize a path when it refers to an existing directory.
canonical_dir() {
  local dir=$1
  if [ -d "$dir" ]; then
    (cd "$dir" && pwd -P)
  else
    printf '%s\n' "$dir"
  fi
}

# Resolve the active PG node configuration directory (`ANYDB_CONF_DIR` or `./conf/pg`).
resolve_pg_conf_dir() {
  local raw=${ANYDB_CONF_DIR:-$BENCH_DOCKER_DIR/conf/pg}
  if [ -d "$raw" ]; then
    canonical_dir "$raw"
  elif [[ "$raw" != /* ]] && [ -d "$BENCH_DOCKER_DIR/$raw" ]; then
    canonical_dir "$BENCH_DOCKER_DIR/$raw"
  else
    printf '%s\n' "$raw"
  fi
}

# Read a top-level `key: value` scalar from a NestedText `.nt` file.
nt_field_value() {
  local file=$1
  local key=$2
  [ -f "$file" ] || return 0
  awk -v k="$key" '
    /^[[:space:]]*#/ || /^[[:space:]]*$/ { next }
    $0 ~ "^" k ":[[:space:]]*" {
      sub("^" k ":[[:space:]]*", "", $0)
      sub(/[[:space:]]*#.*$/, "", $0)
      gsub(/^[[:space:]]+|[[:space:]]+$/, "", $0)
      if ((substr($0, 1, 1) == "\"" && substr($0, length($0), 1) == "\"") ||
          (substr($0, 1, 1) == "'"'"'" && substr($0, length($0), 1) == "'"'"'")) {
        $0 = substr($0, 2, length($0) - 2)
      }
      print $0
      exit
    }
  ' "$file"
}

# Extract trailing `:port` from an `ip:port` listener address.
listen_port() {
  local addr=$1
  case "$addr" in
    *:*) printf '%s\n' "${addr##*:}" ;;
    *) ;;
  esac
}

# Validate multi-file `--conf-dir` directory before starting or sampling the pg stack.
validate_pg_conf_dir() {
  local conf_dir=$1
  local node_nt="$conf_dir/node.nt"
  local pg_nt="$conf_dir/pg.nt"
  local net_mode worker_cnt pg_enabled admin_listen pg_listen data_dir
  local admin_lport pg_lport expected_admin expected_pg f nt_files

  if [ ! -d "$conf_dir" ]; then
    echo "conf_check: FAIL configuration directory '$conf_dir' does not exist" >&2
    return 1
  fi
  if [ ! -f "$node_nt" ] || [ ! -s "$node_nt" ]; then
    echo "conf_check: FAIL missing required non-empty node.nt in '$conf_dir'" >&2
    return 1
  fi

  worker_cnt=$(nt_field_value "$node_nt" worker_core_cnt)
  case "$worker_cnt" in
    ''|*[!0-9]*|0*)
      echo "conf_check: FAIL invalid or missing worker_core_cnt='$worker_cnt' in '$node_nt' (expected integer >= 1)" >&2
      return 1
      ;;
  esac

  admin_listen=$(nt_field_value "$node_nt" admin_listen)
  if [ -z "$admin_listen" ]; then
    echo "conf_check: FAIL node.nt must declare admin_listen explicitly (anydbd defaults DEFAULT_ADMIN_LISTEN to 127.0.0.1:9100, not 9187)" >&2
    return 1
  fi

  if [ ! -f "$pg_nt" ]; then
    echo "conf_check: FAIL missing required pg.nt in '$conf_dir' for pg stack" >&2
    return 1
  fi
  pg_enabled=$(nt_field_value "$pg_nt" enabled)
  case "$pg_enabled" in
    ''|true|True|TRUE|yes|on|1) ;;
    false|False|FALSE|no|off|0)
      echo "conf_check: FAIL pg.nt has enabled=$pg_enabled in '$conf_dir'" >&2
      return 1
      ;;
    *)
      echo "conf_check: FAIL pg.nt has unrecognized enabled='$pg_enabled' in '$conf_dir' (expected empty or true)" >&2
      return 1
      ;;
  esac

  net_mode=$(pg_network_mode)
  pg_listen=$(nt_field_value "$pg_nt" plain_listen)
  data_dir=$(nt_field_value "$node_nt" data_dir)
  expected_admin=${ADMIN_PORT:-9187}
  expected_pg=${PG_PORT:-5432}
  admin_lport=$(listen_port "$admin_listen")

  if [ "$net_mode" = bridge ]; then
    case "$admin_listen" in
      127.*:*|localhost:*|\[::1\]:*)
        echo "conf_check: FAIL node.nt admin_listen='$admin_listen' is unreachable in bridge mode (use 0.0.0.0:9187)" >&2
        return 1
        ;;
    esac
    if [ "$admin_lport" != 9187 ]; then
      echo "conf_check: FAIL node.nt admin_listen='$admin_listen' must target container port 9187 for docker-compose port mapping" >&2
      return 1
    fi
    if [ -z "$pg_listen" ]; then
      echo "conf_check: FAIL pg.nt must declare plain_listen explicitly in bridge mode (use 0.0.0.0:5432)" >&2
      return 1
    fi
    case "$pg_listen" in
      127.*:*|localhost:*|\[::1\]:*)
        echo "conf_check: FAIL pg.nt plain_listen='$pg_listen' is unreachable in bridge mode (use 0.0.0.0:5432)" >&2
        return 1
        ;;
    esac
    pg_lport=$(listen_port "$pg_listen")
    if [ "$pg_lport" != 5432 ]; then
      echo "conf_check: FAIL pg.nt plain_listen='$pg_listen' must target container port 5432 for docker-compose port mapping" >&2
      return 1
    fi
  else
    if [ "$admin_lport" != "$expected_admin" ]; then
      echo "conf_check: FAIL node.nt admin_listen='$admin_listen' port differs from ADMIN_PORT=$expected_admin in Linux host network mode" >&2
      return 1
    fi
    if [ -n "$pg_listen" ]; then
      pg_lport=$(listen_port "$pg_listen")
      if [ "$pg_lport" != "$expected_pg" ]; then
        echo "conf_check: FAIL pg.nt plain_listen='$pg_listen' port differs from PG_PORT=$expected_pg in Linux host network mode" >&2
        return 1
      fi
    fi
  fi

  if [ -e "$conf_dir/anydb.nt" ]; then
    echo "conf_check: WARN '$conf_dir/anydb.nt' is ignored by anydbd --conf-dir; node.nt and role .nt files take effect" >&2
  fi

  nt_files=''
  for f in "$conf_dir"/*.nt; do
    [ -e "$f" ] || continue
    nt_files="${nt_files:+${nt_files},}${f##*/}"
  done

  echo "conf_check: conf_dir=$conf_dir files=${nt_files:-none}"
  echo "conf_check: worker_core_cnt=$worker_cnt admin_listen=$admin_listen pg_listen=${pg_listen:-unset} data_dir=${data_dir:-default} network_mode=$net_mode bench_cpus=$BENCH_CPUS image=${ANYDB_IMAGE:-anydb/anydb:latest}"
}

# Verify running container mount, command arguments, and live /metrics worker_core_cnt.
verify_anydb_container_runtime() {
  local cid=$1
  local expected_dir=$2
  local expected_canon mount_info mount_type mount_src mount_canon
  local cmd_args cmd_line img img_id configured_workers metrics observed_workers
  local admin_port=${ADMIN_PORT:-9187}
  local mapped_admin eff_admin_port

  expected_canon=$(canonical_dir "$expected_dir")
  mount_info=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/etc/anydb"}}{{.Type}}|{{.Source}}{{end}}{{end}}' "$cid" 2>/dev/null || true)
  mount_type=${mount_info%%|*}
  mount_src=${mount_info#*|}

  if [ -z "$mount_info" ] || [ "$mount_type" != bind ] || [ ! -d "$mount_src" ]; then
    echo "${0##*/}: FAIL container $cid /etc/anydb mount is '$mount_info' instead of bind directory '$expected_canon' (stale container or single-file mount)" >&2
    return 1
  fi
  mount_canon=$(canonical_dir "$mount_src")
  if [ "$mount_canon" != "$expected_canon" ]; then
    echo "${0##*/}: FAIL container $cid mounts '$mount_canon' instead of expected '$expected_canon'" >&2
    return 1
  fi

  cmd_args=$(docker inspect -f '{{join .Args " "}}' "$cid" 2>/dev/null || true)
  cmd_line=$(docker inspect -f '{{.Path}} {{join .Args " "}}' "$cid" 2>/dev/null || true)
  case " $cmd_line " in
    *" --conf-dir /etc/anydb "*|*" --conf-dir=/etc/anydb "*) ;;
    *)
      echo "${0##*/}: FAIL container $cid command '$cmd_line' does not pass '--conf-dir /etc/anydb'" >&2
      return 1
      ;;
  esac

  img=$(docker inspect -f '{{.Config.Image}}' "$cid" 2>/dev/null || echo unknown)
  img_id=$(docker inspect -f '{{.Image}}' "$cid" 2>/dev/null || echo unknown)
  configured_workers=$(nt_field_value "$expected_canon/node.nt" worker_core_cnt)
  case "$configured_workers" in
    ''|*[!0-9]*|0*)
      echo "${0##*/}: FAIL node.nt '$expected_canon/node.nt' has invalid or missing worker_core_cnt='$configured_workers' (expected integer >= 1)" >&2
      return 1
      ;;
  esac

  mapped_admin=$(docker port "$cid" 9187/tcp 2>/dev/null | awk -F: 'NR==1 { print $NF }' || true)
  eff_admin_port=${mapped_admin:-$admin_port}
  metrics=$(curl -fsS --max-time 2 "http://127.0.0.1:$eff_admin_port/metrics" 2>/dev/null || true)
  observed_workers=$(printf '%s\n' "$metrics" | awk '/^anydb_core_cnt\{role="worker"\}[[:space:]]+/ { print $2; exit }')
  if [ -z "$observed_workers" ]; then
    echo "${0##*/}: FAIL /metrics on 127.0.0.1:$eff_admin_port did not report anydb_core_cnt{role=\"worker\"}" >&2
    return 1
  fi
  if [ "$observed_workers" != "$configured_workers" ]; then
    echo "${0##*/}: FAIL effective worker_core_cnt=$observed_workers differs from node.nt worker_core_cnt=$configured_workers (stale container, old image, or port conflict)" >&2
    return 1
  fi

  echo "${0##*/}: verified conf_dir=$mount_canon worker_core_cnt=$observed_workers image=$img ($img_id) args=\"$cmd_args\""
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
# Returns non-zero when a running service container fails native/no-QEMU or
# conf-dir runtime verification.
check_host_interference() {
  local rc=0
  local governor disk_free nofile_limit
  local ps_out high_cpu stale_anydbd running_li anydb_service_li project cid name svc
  local resolved_conf etc_mount etc_type etc_src

  echo "env-check: os=$ANYDB_HOST_OS arch=$ANYDB_NATIVE_ARCH platform=$ANYDB_NATIVE_PLATFORM"
  echo "env-check: cpu_cores=$ANYDB_CPU_CORES bench_cores=$ANYDB_BENCH_CORES bench_cpus=$BENCH_CPUS rust_target=$ANYDB_RUST_TARGET"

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

  running_li=''
  if command -v docker >/dev/null 2>&1; then
    project=${COMPOSE_PROJECT_NAME:-anydb-bench}
    running_li=$({
      docker ps --filter "label=com.docker.compose.project=${project}" --format '{{.ID}} {{.Names}}' 2>/dev/null || true
      docker ps --filter "name=^${project}" --format '{{.ID}} {{.Names}}' 2>/dev/null || true
    } | awk 'NF && !seen[$1]++' || true)
  fi

  anydb_service_li=''
  if [ -n "$running_li" ]; then
    while read -r cid name; do
      [ -n "$cid" ] || continue
      svc=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "$cid" 2>/dev/null || true)
      if [ "$svc" = anydb ]; then
        anydb_service_li="${anydb_service_li}${cid} ${name}"$'\n'
      fi
    done <<< "$running_li"
  fi

  resolved_conf=''
  if [ -n "${ANYDB_CONF_DIR:-}" ] || [ -n "$anydb_service_li" ]; then
    resolved_conf=$(resolve_pg_conf_dir)
    if ! validate_pg_conf_dir "$resolved_conf"; then
      rc=1
    fi
  fi

  if command -v docker >/dev/null 2>&1; then
    if [ -n "$running_li" ]; then
      while read -r cid name; do
        [ -n "$cid" ] || continue
        if check_container_native_no_qemu "$cid" "$name"; then
          echo "env-check: container $name native=$ANYDB_NATIVE_ARCH qemu=none"
        else
          echo "env-check: FAIL container $name failed native/no-QEMU check" >&2
          rc=1
        fi
        svc=$(docker inspect -f '{{index .Config.Labels "com.docker.compose.service"}}' "$cid" 2>/dev/null || true)
        if [ "$svc" = anydb ]; then
          if ! verify_anydb_container_runtime "$cid" "$resolved_conf"; then
            rc=1
          fi
        else
          etc_mount=$(docker inspect -f '{{range .Mounts}}{{if eq .Destination "/etc/anydb"}}{{.Type}}|{{.Source}}{{end}}{{end}}' "$cid" 2>/dev/null || true)
          if [ -n "$etc_mount" ]; then
            etc_type=${etc_mount%%|*}
            etc_src=${etc_mount#*|}
            if [ "$etc_type" != bind ] || [ ! -d "$etc_src" ] || [ ! -f "$etc_src/node.nt" ]; then
              echo "env-check: FAIL container $name /etc/anydb mount '$etc_mount' is not a valid --conf-dir with node.nt" >&2
              rc=1
            else
              echo "env-check: container $name conf_dir=$(canonical_dir "$etc_src")"
            fi
          fi
        fi
      done <<< "$running_li"
    else
      echo "env-check: no running ${COMPOSE_PROJECT_NAME:-anydb-bench} containers found"
    fi
  else
    echo "env-check: WARN docker command not available; skipped container checks"
  fi

  return "$rc"
}
