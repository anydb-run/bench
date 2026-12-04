#!/usr/bin/env bash
# Wait until PD, TiKV and TiDB report healthy on their loopback ports.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
COMPOSE_FILE=${COMPOSE_FILE:-$DIR/docker-compose.yml}
ENV_FILE=${ENV_FILE:-$DIR/.env}
WAIT_TIMEOUT=${WAIT_TIMEOUT:-180}

if [ -f "$ENV_FILE" ]; then
  set -a
  . "$ENV_FILE"
  set +a
fi

for var in PD_PORT TIKV_STATUS_PORT TIDB_STATUS_PORT; do
  if [ -z "${!var:-}" ]; then
    echo "wait_ready: $var is not set; define it in $ENV_FILE" >&2
    exit 1
  fi
done

if ! command -v curl >/dev/null 2>&1; then
  echo 'wait_ready: curl is required' >&2
  exit 1
fi

probe() {
  curl -fsS --max-time 2 "http://127.0.0.1:$1$2" >/dev/null 2>&1
}

ready() {
  probe "$PD_PORT" /health || return 1
  probe "$PD_PORT" /pd/api/v1/leader || return 1
  probe "$TIKV_STATUS_PORT" /status || return 1
  probe "$TIDB_STATUS_PORT" /status || return 1
  return 0
}

deadline=$((SECONDS + WAIT_TIMEOUT))
until ready; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "wait_ready: cluster not ready after ${WAIT_TIMEOUT}s" >&2
    docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" ps >&2 || true
    exit 1
  fi
  sleep 1
done

echo 'wait_ready: PD, TiKV and TiDB are ready'
