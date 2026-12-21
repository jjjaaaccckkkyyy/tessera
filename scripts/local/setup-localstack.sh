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
LOCALSTACK_ENDPOINT="${LOCALSTACK_ENDPOINT:-http://127.0.0.1:${LOCALSTACK_PORT}}"
AWS_REGION="${AWS_DEFAULT_REGION:-${AWS_REGION:-us-east-1}}"
QUEUE_NAME="${QUEUE_NAME:-tessera-envelopes}"
CLAIM_BUCKET_NAME="${CLAIM_BUCKET_NAME:-${S3_CLAIM_CHECK_BUCKET:-tessera-claim-check}}"
AUTH_TABLE_NAME="${AUTH_TABLE_NAME:-tessera-auth}"
CONTEXT_TABLE_NAME="${CONTEXT_TABLE_NAME:-${CONTEXT_TABLE:-tessera-context}}"

export AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}"
export AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}"
export AWS_DEFAULT_REGION="${AWS_REGION}"
export AWS_EC2_METADATA_DISABLED=true
export AWS_CONFIG_FILE=/dev/null
export AWS_SHARED_CREDENTIALS_FILE=/dev/null

aws_cmd() {
  if command -v aws >/dev/null 2>&1; then
    aws --no-cli-pager --region "${AWS_REGION}" --endpoint-url "${LOCALSTACK_ENDPOINT}" "$@"
  else
    docker compose exec -T localstack awslocal --region "${AWS_REGION}" "$@"
  fi
}

echo "[setup-localstack] ensuring SQS queue ${QUEUE_NAME}..."
queue_url="$(aws_cmd sqs create-queue \
  --queue-name "${QUEUE_NAME}" \
  --attributes VisibilityTimeout=60,ReceiveMessageWaitTimeSeconds=5 \
  --query QueueUrl --output text)"
echo "[setup-localstack] sqs ready: ${queue_url}"

echo "[setup-localstack] ensuring S3 bucket ${CLAIM_BUCKET_NAME}..."
if ! aws_cmd s3api head-bucket --bucket "${CLAIM_BUCKET_NAME}" >/dev/null 2>&1; then
  aws_cmd s3api create-bucket --bucket "${CLAIM_BUCKET_NAME}" >/dev/null
fi
echo "[setup-localstack] s3 ready: ${CLAIM_BUCKET_NAME}"

ensure_table() {
  local table_name="$1"
  local has_sk="$2"
  local ttl_attr="$3"
  local has_sub_gsi="${4:-false}"

  echo "[setup-localstack] ensuring DynamoDB table ${table_name}..."
  if ! aws_cmd dynamodb describe-table --table-name "${table_name}" >/dev/null 2>&1; then
    if [ "${has_sk}" = "true" ]; then
      aws_cmd dynamodb create-table \
        --table-name "${table_name}" \
        --billing-mode PAY_PER_REQUEST \
        --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
        --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE >/dev/null
    elif [ "${has_sub_gsi}" = "true" ]; then
      aws_cmd dynamodb create-table \
        --table-name "${table_name}" \
        --billing-mode PAY_PER_REQUEST \
        --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sub,AttributeType=S \
        --key-schema AttributeName=pk,KeyType=HASH \
        --global-secondary-indexes '[{"IndexName":"sub-pk-index","KeySchema":[{"AttributeName":"sub","KeyType":"HASH"},{"AttributeName":"pk","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]' >/dev/null
    else
      aws_cmd dynamodb create-table \
        --table-name "${table_name}" \
        --billing-mode PAY_PER_REQUEST \
        --attribute-definitions AttributeName=pk,AttributeType=S \
        --key-schema AttributeName=pk,KeyType=HASH >/dev/null
    fi
  elif [ "${has_sub_gsi}" = "true" ]; then
    local gsi_status
    gsi_status="$(aws_cmd dynamodb describe-table \
      --table-name "${table_name}" \
      --query "Table.GlobalSecondaryIndexes[?IndexName=='sub-pk-index'].IndexStatus | [0]" \
      --output text 2>/dev/null || true)"
    if [ -z "${gsi_status}" ] || [ "${gsi_status}" = "None" ]; then
      echo "[setup-localstack] adding GSI sub-pk-index to ${table_name}..."
      aws_cmd dynamodb update-table \
        --table-name "${table_name}" \
        --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sub,AttributeType=S \
        --global-secondary-index-updates '[{"Create":{"IndexName":"sub-pk-index","KeySchema":[{"AttributeName":"sub","KeyType":"HASH"},{"AttributeName":"pk","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}}]' >/dev/null
    fi
  fi

  aws_cmd dynamodb wait table-exists --table-name "${table_name}"

  if [ "${has_sub_gsi}" = "true" ]; then
    local i gsi_status
    for i in $(seq 1 120); do
      gsi_status="$(aws_cmd dynamodb describe-table \
        --table-name "${table_name}" \
        --query "Table.GlobalSecondaryIndexes[?IndexName=='sub-pk-index'].IndexStatus | [0]" \
        --output text 2>/dev/null || true)"
      if [ "${gsi_status}" = "ACTIVE" ]; then
        break
      fi
      sleep 0.25
    done
    if [ "${gsi_status:-}" != "ACTIVE" ]; then
      echo "[setup-localstack] ERROR: GSI sub-pk-index on ${table_name} did not become ACTIVE (status=${gsi_status:-unknown})" >&2
      exit 1
    fi
  fi

  local ttl_status
  ttl_status="$(aws_cmd dynamodb describe-time-to-live \
    --table-name "${table_name}" \
    --query TimeToLiveDescription.TimeToLiveStatus --output text 2>/dev/null || true)"
  if [ "${ttl_status}" != "ENABLED" ]; then
    aws_cmd dynamodb update-time-to-live \
      --table-name "${table_name}" \
      --time-to-live-specification "Enabled=true,AttributeName=${ttl_attr}" >/dev/null
  fi
  echo "[setup-localstack] dynamodb ready: ${table_name} (ttl=${ttl_attr})"
}

ensure_table "${AUTH_TABLE_NAME}" "false" "expires_at" "true"
ensure_table "${CONTEXT_TABLE_NAME}" "true" "expires_at" "false"
