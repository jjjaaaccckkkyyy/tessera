#!/usr/bin/env bash
set -euo pipefail

pick_free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()'
}

REDIS_PORT="$(pick_free_port)"
LOCALSTACK_PORT="$(pick_free_port)"
while [ "$LOCALSTACK_PORT" = "$REDIS_PORT" ]; do
  LOCALSTACK_PORT="$(pick_free_port)"
done

REDIS_CONTAINER="tessera-it-redis-$$"
LOCALSTACK_CONTAINER="tessera-it-localstack-$$"

cleanup() {
  docker rm -f "$REDIS_CONTAINER" "$LOCALSTACK_CONTAINER" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker run -d --name "$REDIS_CONTAINER" -p "127.0.0.1:${REDIS_PORT}:6379" redis:7-alpine redis-server --databases 32 >/dev/null
docker run -d --name "$LOCALSTACK_CONTAINER" -p "127.0.0.1:${LOCALSTACK_PORT}:4566" -e SERVICES=sqs,s3,dynamodb localstack/localstack:4.14.0 >/dev/null

deadline=$((SECONDS + 60))
redis_ready=false
localstack_ready=false

while [ "$SECONDS" -lt "$deadline" ]; do
  if [ "$redis_ready" != "true" ]; then
    if [ "$(docker exec "$REDIS_CONTAINER" redis-cli -n 25 PING 2>/dev/null || true)" = "PONG" ]; then
      redis_ready=true
    fi
  fi
  if [ "$localstack_ready" != "true" ]; then
    if health_json="$(curl -sf "http://127.0.0.1:${LOCALSTACK_PORT}/_localstack/health" 2>/dev/null)"; then
      if python3 -c 'import json,sys; s=json.loads(sys.argv[1]).get("services",{}); sys.exit(0 if all(s.get(k) in ("running","available") for k in ("sqs","s3","dynamodb")) else 1)' "$health_json"; then
        localstack_ready=true
      fi
    fi
  fi
  if [ "$redis_ready" = "true" ] && [ "$localstack_ready" = "true" ]; then
    break
  fi
  sleep 1
done

if [ "$redis_ready" != "true" ] || [ "$localstack_ready" != "true" ]; then
  echo "Timed out waiting for ephemeral services (redis=$redis_ready, localstack=$localstack_ready)." >&2
  docker logs "$REDIS_CONTAINER" >&2 || true
  docker logs "$LOCALSTACK_CONTAINER" >&2 || true
  exit 1
fi

export TEST_REDIS_URL="redis://127.0.0.1:${REDIS_PORT}/25"
export TEST_SQS_ENDPOINT_URL="http://127.0.0.1:${LOCALSTACK_PORT}"
export TEST_DYNAMODB_ENDPOINT_URL="http://127.0.0.1:${LOCALSTACK_PORT}"

if [ "$#" -eq 0 ]; then
  if command -v cargo-nextest >/dev/null 2>&1; then
    cargo nextest run --workspace --features tessera/it-sqs
  else
    cargo test --workspace --features tessera/it-sqs
  fi
else
  cargo test --features tessera/it-sqs "$@"
fi
