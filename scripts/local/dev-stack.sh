#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"

ENV_FILE="${TESSERA_ENV_FILE:-${ROOT_DIR}/.env}"
if [ "${TESSERA_NO_DOTENV:-0}" != "1" ] && [ -f "${ENV_FILE}" ]; then
  set -a
  # shellcheck disable=SC1090
  source "${ENV_FILE}"
  set +a
fi

SKIP_WEB="${DEV_SKIP_WEB:-0}"
for arg in "$@"; do
  case "${arg}" in
    --no-web)
      SKIP_WEB=1
      ;;
    -h|--help)
      cat <<'EOF'
Usage: scripts/local/dev-stack.sh [--no-web]

Starts tessera http (18090), tessera mcp (18091), tessera worker (18092),
and optionally web/ (`npm run dev`). Automatically selects Isoquant
(deepseek-v4.1-flash, effort=low) when ISOQUANT_API_KEY is non-empty,
falling back to OpenRouter when only OPENROUTER_API_KEY is set.
EOF
      exit 0
      ;;
    *)
      echo "[dev-stack] unknown argument: ${arg}" >&2
      exit 2
      ;;
  esac
done

HTTP_PORT="${DEV_HTTP_PORT:-${INTAKE_PORT:-18090}}"
MCP_PORT="${DEV_MCP_PORT:-${MCP_SERVER_PORT:-18091}}"
WORKER_HEALTH_PORT="${DEV_WORKER_HEALTH_PORT:-${WORKER_HEALTH_PORT:-18092}}"
WEB_ORIGIN="${DEV_WEB_ORIGIN:-http://localhost:5173}"
export TESSERA_HTTP_URL="${TESSERA_HTTP_URL:-http://localhost:${HTTP_PORT}}"
export TESSERA_MCP_URL="${TESSERA_MCP_URL:-http://localhost:${MCP_PORT}}"

AUTH_CONFIG_FILE="${AUTH_CONFIG_FILE:-${ROOT_DIR}/config/auth.json}"
if [[ "${AUTH_CONFIG_FILE}" != /* ]]; then
  AUTH_CONFIG_FILE="${ROOT_DIR}/${AUTH_CONFIG_FILE}"
fi

export AWS_REGION="${AWS_REGION:-us-east-1}"
export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export RUN_SQS_S3_ENDPOINT_URL="${RUN_SQS_S3_ENDPOINT_URL:-http://127.0.0.1:14566}"
export KMS_ENDPOINT_URL="${KMS_ENDPOINT_URL:-${RUN_SQS_S3_ENDPOINT_URL}}"
export ENVELOPE_QUEUE_URL="${ENVELOPE_QUEUE_URL:-http://127.0.0.1:14566/000000000000/tessera-envelopes}"
export S3_CLAIM_CHECK_BUCKET="${S3_CLAIM_CHECK_BUCKET:-tessera-claim-check}"
export REDIS_URI="${REDIS_URI:-redis://127.0.0.1:16382/24}"
export REDIS_KEY_PREFIX="${REDIS_KEY_PREFIX:-tessera:}"
export AUTH_TABLE_NAME="${AUTH_TABLE_NAME:-tessera-auth}"
export CONTEXT_TABLE="${CONTEXT_TABLE:-tessera-context}"
export AUTH_CONFIG_FILE

export PUBLIC_HTTP_ORIGIN="${PUBLIC_HTTP_ORIGIN:-${WEB_ORIGIN}}"
export PUBLIC_RP_ID="${PUBLIC_RP_ID:-localhost}"
export OAUTH_ISSUER_URL="${OAUTH_ISSUER_URL:-http://localhost:${HTTP_PORT}}"
export OAUTH_AUDIENCE="${OAUTH_AUDIENCE:-http://localhost:${HTTP_PORT}}"
export OAUTH_JWKS_URL="${OAUTH_JWKS_URL:-http://localhost:${HTTP_PORT}/.well-known/jwks.json}"
export MAIL_URL="${MAIL_URL:-http://127.0.0.1:${TESSERA_MAIL_BRIDGE_PORT:-8026}/send}"
export MAIL_TOKEN="${MAIL_TOKEN:-local-dev-mail-token-0123456789abcdef}"
export COOKIE_SECRET="${COOKIE_SECRET:-local-dev-cookie-secret-0123456789abcdef0123456789abcdef}"
export KMS_SIGNING_KEY_ID="${KMS_SIGNING_KEY_ID:-alias/tessera-auth-signing}"
export KMS_SIGNING_KID="${KMS_SIGNING_KID:-local-kms-1}"
export MCP_PUBLIC_URL="${MCP_PUBLIC_URL:-http://localhost:${MCP_PORT}}"
export MCP_ALLOWED_ORIGINS="${MCP_ALLOWED_ORIGINS:-http://localhost:${HTTP_PORT},http://localhost:${MCP_PORT},http://127.0.0.1:${HTTP_PORT},http://127.0.0.1:${MCP_PORT},${WEB_ORIGIN},http://127.0.0.1:5173,http://localhost:4173,http://127.0.0.1:4173}"

if [ -n "${INTAKE_ENABLED_PROVIDERS:-}" ] && [ -n "${GENERATION_INFERENCE_ROUTING:-}" ]; then
  echo "[dev-stack] provider: from env (INTAKE_ENABLED_PROVIDERS=${INTAKE_ENABLED_PROVIDERS})"
elif [ -n "${ISOQUANT_API_KEY:-}" ]; then
  export INTAKE_ENABLED_PROVIDERS="${INTAKE_ENABLED_PROVIDERS:-isoquant}"
  export GENERATION_INFERENCE_ROUTING="${GENERATION_INFERENCE_ROUTING:-[{\"service\":\"isoquant\",\"model\":\"deepseek-v4.1-flash\",\"effort\":\"low\"}]}"
  echo "[dev-stack] provider: isoquant (model=deepseek-v4.1-flash, effort=low)"
elif [ -n "${OPENROUTER_API_KEY:-}" ]; then
  export INTAKE_ENABLED_PROVIDERS="${INTAKE_ENABLED_PROVIDERS:-openrouter}"
  export OPENROUTER_MODEL="${OPENROUTER_MODEL:-deepseek/deepseek-v4.1-flash-1017}"
  echo "[dev-stack] provider: openrouter (model=${OPENROUTER_MODEL})"
else
  echo "[dev-stack] error: neither ISOQUANT_API_KEY nor OPENROUTER_API_KEY is set" >&2
  exit 1
fi

if ! curl -sf "${RUN_SQS_S3_ENDPOINT_URL}/_localstack/health" >/dev/null 2>&1; then
  echo "[dev-stack] error: LocalStack is not reachable at ${RUN_SQS_S3_ENDPOINT_URL}; run: docker compose up -d --wait && ./scripts/local/setup.sh" >&2
  exit 1
fi

if ! python3 - "${REDIS_URI}" <<'PY'
import socket, sys
from urllib.parse import urlparse
u = urlparse(sys.argv[1])
host = u.hostname or "127.0.0.1"
port = u.port or 6379
with socket.create_connection((host, port), timeout=2):
    pass
PY
then
  echo "[dev-stack] error: Redis is not reachable at ${REDIS_URI}; run: docker compose up -d --wait && ./scripts/local/setup.sh" >&2
  exit 1
fi

TESSERA_BIN="${TESSERA_BIN:-${ROOT_DIR}/target/debug/tessera}"
if [ ! -x "${TESSERA_BIN}" ]; then
  echo "[dev-stack] building tessera binary..."
  (cd "${ROOT_DIR}" && cargo build --bin tessera)
fi

pids=()
cleanup() {
  local exit_code=$?
  trap - EXIT INT TERM
  if [ "${#pids[@]}" -gt 0 ]; then
    echo "[dev-stack] stopping child processes..."
    for pid in "${pids[@]}"; do
      kill -TERM "${pid}" 2>/dev/null || true
    done
    wait "${pids[@]}" 2>/dev/null || true
  fi
  exit "${exit_code}"
}
trap cleanup EXIT INT TERM

echo "[dev-stack] starting tessera http on :${HTTP_PORT}"
INTAKE_PORT="${HTTP_PORT}" "${TESSERA_BIN}" http &
pids+=("$!")

echo "[dev-stack] starting tessera mcp on :${MCP_PORT}"
MCP_SERVER_PORT="${MCP_PORT}" "${TESSERA_BIN}" mcp &
pids+=("$!")

echo "[dev-stack] starting tessera worker (health :${WORKER_HEALTH_PORT})"
WORKER_HEALTH_PORT="${WORKER_HEALTH_PORT}" "${TESSERA_BIN}" worker &
pids+=("$!")

if [ "${SKIP_WEB}" != "1" ] && [ -f "${ROOT_DIR}/web/package.json" ]; then
  echo "[dev-stack] starting web/ dev server"
  (cd "${ROOT_DIR}/web" && npm run dev) &
  pids+=("$!")
elif [ "${SKIP_WEB}" != "1" ]; then
  echo "[dev-stack] web/package.json not found; skipping web dev server"
fi

echo "[dev-stack] stack running (http=:${HTTP_PORT}, mcp=:${MCP_PORT}, worker-health=:${WORKER_HEALTH_PORT}); press Ctrl-C to stop"
wait "${pids[@]}"
