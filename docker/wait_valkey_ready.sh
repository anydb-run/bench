#!/usr/bin/env bash
# Wait until PD, TiKV, valkey-server and kvrocks report healthy.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
COMPOSE_FILE=${COMPOSE_FILE:-$DIR/docker-compose.valkey.yml}
ENV_FILE=${ENV_FILE:-$DIR/.env}
WAIT_TIMEOUT=${WAIT_TIMEOUT:-180}
SKIP_KVROCKS=${SKIP_KVROCKS:-0}

PD_PORT=${VALKEY_PD_PORT:-22379}
TIKV_STATUS_PORT=${VALKEY_TIKV_STATUS_PORT:-22080}
VALKEY_PORT=${VALKEY_SERVER_PORT:-16379}
KVROCKS_PORT=${VALKEY_KVROCKS_PORT:-16666}

if ! command -v curl >/dev/null 2>&1; then
  echo 'wait_valkey_ready: curl is required' >&2
  exit 1
fi

probe() {
  curl -fsS --max-time 2 "http://127.0.0.1:$1$2" >/dev/null 2>&1
}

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
  probe "$PD_PORT" /health || return 1
  probe "$PD_PORT" /pd/api/v1/leader || return 1
  probe "$TIKV_STATUS_PORT" /status || return 1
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
    docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" ps >&2 || true
    exit 1
  fi
  sleep 1
done

echo 'wait_valkey_ready: PD, TiKV, valkey-server and kvrocks are ready'
