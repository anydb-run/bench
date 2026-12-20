#!/usr/bin/env bash
# Wait until PD, TiKV and TiDB report healthy on their loopback ports.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$DIR/lib.sh"

ENV_FILE=${ENV_FILE:-$DIR/.env}
WAIT_TIMEOUT=${WAIT_TIMEOUT:-180}

load_env "$ENV_FILE"

for var in PD_PORT TIKV_STATUS_PORT TIDB_STATUS_PORT; do
  if [ -z "${!var:-}" ]; then
    echo "wait_ready: $var is not set; define it in $ENV_FILE" >&2
    exit 1
  fi
done

require_tools curl docker

compose_args=()
if [ -n "${COMPOSE_FILE:-}" ]; then
  compose_args=(-f "$COMPOSE_FILE")
else
  while IFS= read -r line; do
    compose_args+=("$line")
  done < <(compose_file_args pg)
fi

ready() {
  http_probe "$PD_PORT" /health || return 1
  http_probe "$PD_PORT" /pd/api/v1/leader || return 1
  http_probe "$TIKV_STATUS_PORT" /status || return 1
  http_probe "$TIDB_STATUS_PORT" /status || return 1
  return 0
}

deadline=$((SECONDS + WAIT_TIMEOUT))
until ready; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "wait_ready: cluster not ready after ${WAIT_TIMEOUT}s" >&2
    docker compose --env-file "$ENV_FILE" "${compose_args[@]}" ps >&2 || true
    exit 1
  fi
  sleep 1
done

echo 'wait_ready: PD, TiKV and TiDB are ready'
for svc in anydb-bench-pd anydb-bench-tikv anydb-bench-tidb; do
  check_container_native_no_qemu "$svc" "$svc"
done
