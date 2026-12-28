#!/usr/bin/env bash
# Wait until the benchmark anydb container reports healthy on its loopback admin port.
set -euo pipefail

DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=lib.sh
. "$DIR/lib.sh"

ENV_FILE=${ENV_FILE:-$DIR/.env}
WAIT_TIMEOUT=${WAIT_TIMEOUT:-180}

load_env "$ENV_FILE"

ADMIN_PORT=${ADMIN_PORT:-9187}
CONTAINER_NAME=${ANYDB_CONTAINER_NAME:-${COMPOSE_PROJECT_NAME:-anydb-bench}-anydb}

require_tools curl docker

CONF_DIR=$(resolve_pg_conf_dir)
validate_pg_conf_dir "$CONF_DIR"

compose_args=()
if [ -n "${COMPOSE_FILE:-}" ]; then
  compose_args=(-f "$COMPOSE_FILE")
else
  while IFS= read -r line; do
    compose_args+=("$line")
  done < <(compose_file_args pg)
fi

ready() {
  http_probe "$ADMIN_PORT" /healthz || return 1
  return 0
}

deadline=$((SECONDS + WAIT_TIMEOUT))
until ready; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    echo "wait_ready: anydb node not ready after ${WAIT_TIMEOUT}s" >&2
    docker compose --env-file "$ENV_FILE" "${compose_args[@]}" ps >&2 || true
    exit 1
  fi
  sleep 1
done

echo 'wait_ready: anydb is ready'
cid=$(docker compose --env-file "$ENV_FILE" "${compose_args[@]}" ps -q anydb 2>/dev/null || true)
if [ -z "$cid" ]; then
  cid=$CONTAINER_NAME
fi
check_container_native_no_qemu "$cid" "$CONTAINER_NAME"
verify_anydb_container_runtime "$cid" "$CONF_DIR"
