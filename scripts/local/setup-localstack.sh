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

LOCALSTACK_PORT="${TESSERA_LOCALSTACK_PORT:-14566}"
AWS_REGION="${AWS_DEFAULT_REGION:-${AWS_REGION:-us-east-1}}"
QUEUE_NAME="${QUEUE_NAME:-tessera-envelopes}"
CLAIM_BUCKET_NAME="${CLAIM_BUCKET_NAME:-${S3_CLAIM_CHECK_BUCKET:-tessera-claim-check}}"
AUTH_TABLE_NAME="${AUTH_TABLE_NAME:-tessera-auth}"
CONTEXT_TABLE_NAME="${CONTEXT_TABLE_NAME:-${CONTEXT_TABLE:-tessera-context}}"

TOFU_DIR="${ROOT_DIR}/infra/opentofu"
STATE_DIR="${ROOT_DIR}/.local/opentofu"
DATA_DIR="${STATE_DIR}/data"
PLUGIN_CACHE_DIR="${STATE_DIR}/plugin-cache"
STATE_FILE="${STATE_DIR}/localstack.tfstate"
TOFU_IMAGE="${TESSERA_OPENTOFU_IMAGE:-ghcr.io/opentofu/opentofu:1.11}"

HEALTH_URL="http://127.0.0.1:${LOCALSTACK_PORT}/_localstack/health"
if ! curl -sf "${HEALTH_URL}" >/dev/null 2>&1; then
  echo "[setup-localstack] ERROR: LocalStack is not reachable at ${HEALTH_URL}." >&2
  echo "[setup-localstack] Start it first with: docker compose up -d --wait" >&2
  exit 1
fi

mkdir -p "${DATA_DIR}" "${PLUGIN_CACHE_DIR}"

INIT_ARGS=(-input=false -backend=false)
WORK_MOUNT="${TOFU_DIR}:/work"
if [ -f "${TOFU_DIR}/.terraform.lock.hcl" ]; then
  INIT_ARGS+=(-lockfile=readonly)
  WORK_MOUNT="${TOFU_DIR}:/work:ro"
fi

if command -v tofu >/dev/null 2>&1; then
  LOCALSTACK_ENDPOINT="${LOCALSTACK_ENDPOINT:-http://127.0.0.1:${LOCALSTACK_PORT}}"
  STATE_ARG="${STATE_FILE}"
  run_tofu() {
    TF_DATA_DIR="${DATA_DIR}" \
    TF_PLUGIN_CACHE_DIR="${PLUGIN_CACHE_DIR}" \
    tofu -chdir="${TOFU_DIR}" "$@"
  }
else
  LOCALSTACK_ENDPOINT="${LOCALSTACK_ENDPOINT:-http://host.docker.internal:${LOCALSTACK_PORT}}"
  STATE_ARG="${STATE_FILE}"
  run_tofu() {
    docker run --rm \
      --add-host=host.docker.internal:host-gateway \
      -u "$(id -u):$(id -g)" \
      -e HOME="${STATE_DIR}" \
      -e TF_DATA_DIR="${DATA_DIR}" \
      -e TF_PLUGIN_CACHE_DIR="${PLUGIN_CACHE_DIR}" \
      -v "${WORK_MOUNT}" \
      -v "${STATE_DIR}:${STATE_DIR}" \
      -w /work \
      "${TOFU_IMAGE}" "$@"
  }
fi

echo "[setup-localstack] initializing OpenTofu stack..."
run_tofu init "${INIT_ARGS[@]}"

echo "[setup-localstack] applying infra/opentofu to LocalStack (${LOCALSTACK_ENDPOINT})..."
run_tofu apply -input=false -auto-approve \
  -state="${STATE_ARG}" \
  -var-file="environments/localstack.tfvars" \
  -var="aws_region=${AWS_REGION}" \
  -var="queue_name=${QUEUE_NAME}" \
  -var="claim_bucket_name=${CLAIM_BUCKET_NAME}" \
  -var="auth_table_name=${AUTH_TABLE_NAME}" \
  -var="context_table_name=${CONTEXT_TABLE_NAME}" \
  -var="localstack_endpoint=${LOCALSTACK_ENDPOINT}"

echo "[setup-localstack] OpenTofu apply complete (state: ${STATE_FILE})."
