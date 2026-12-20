#!/usr/bin/env bash
# Wait until PD, TiKV, valkey-server and kvrocks report healthy.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$DIR/lib.sh"

ENV_FILE=${ENV_FILE:-$DIR/.env}
WAIT_TIMEOUT=${WAIT_TIMEOUT:-180}
SKIP_KVROCKS=${SKIP_KVROCKS:-0}

load_env "$ENV_FILE"

PD_PORT=${VALKEY_PD_PORT:-22379}
TIKV_STATUS_PORT=${VALKEY_TIKV_STATUS_PORT:-22080}
VALKEY_PORT=${VALKEY_SERVER_PORT:-16379}
KVROCKS_PORT=${VALKEY_KVROCKS_PORT:-16666}

require_tools curl docker

compose_args=()
if [ -n "${COMPOSE_FILE:-}" ]; then
  compose_args=(-f "$COMPOSE_FILE")
else
  while IFS= read -r line; do
    compose_args+=("$line")
  done < <(compose_file_args valkey)
fi

resp_ping() {
  local port=$1
  timeout 3 bash -c '
    port=$1
    pass=$2
    exec 3<>/dev/tcp/127.0.0.1/$port || exit 1
    printf "*2\r\n\$4\r\nAUTH\r\n\$%d\r\n%s\r\n*1\r\n\$4\r\nPING\r\n" "${#pass}" "$pass" >&3
    IFS= read -r -t 2 auth_line <&3
    IFS= read -r -t 2 line <&3
    [[ $auth_line == +OK* && $line == +PONG* ]]
  ' _ "$port" "${VALKEY_PASSWORD:-anydb-bench}" >/dev/null 2>&1
}

ready() {
  http_probe "$PD_PORT" /health || return 1
  http_probe "$PD_PORT" /pd/api/v1/leader || return 1
  http_probe "$TIKV_STATUS_PORT" /status || return 1
  resp_ping "$VALKEY_PORT" || return 1
  if [ "$SKIP_KVROCKS" != 1 ]; then
    resp_ping "$KVROCKS_PORT" || return 1
  fi
  return 0
}

deadline=$((SECONDS + WAIT_TIMEOUT))
until ready; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "wait_valkey_ready: cluster not ready after ${WAIT_TIMEOUT}s" >&2
    docker compose --env-file "$ENV_FILE" "${compose_args[@]}" ps >&2 || true
    exit 1
  fi
  sleep 1
done

echo 'wait_valkey_ready: PD, TiKV, valkey-server and kvrocks are ready'
for svc in pd tikv; do
  cid=$(docker compose --env-file "$ENV_FILE" "${compose_args[@]}" ps -q "$svc" 2>/dev/null || true)
  [ -n "$cid" ] || { echo "wait_valkey_ready: service $svc container not found" >&2; exit 1; }
  check_container_native_no_qemu "$cid" "$svc"
done
