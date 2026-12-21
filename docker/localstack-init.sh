#!/usr/bin/env bash
set -euo pipefail

AWS_REGION="${AWS_DEFAULT_REGION:-us-east-1}"
QUEUE_NAME="${QUEUE_NAME:-tessera-envelopes}"
CLAIM_BUCKET_NAME="${CLAIM_BUCKET_NAME:-tessera-claim-check}"
AUTH_TABLE_NAME="${AUTH_TABLE_NAME:-tessera-auth}"
CONTEXT_TABLE_NAME="${CONTEXT_TABLE:-${CONTEXT_TABLE_NAME:-tessera-context}}"

echo "[localstack-init] ensuring SQS queue ${QUEUE_NAME} (${AWS_REGION})..."
awslocal --region "${AWS_REGION}" sqs create-queue \
  --queue-name "${QUEUE_NAME}" \
  --attributes VisibilityTimeout=60,ReceiveMessageWaitTimeSeconds=5 >/dev/null

echo "[localstack-init] ensuring S3 bucket ${CLAIM_BUCKET_NAME}..."
if ! awslocal --region "${AWS_REGION}" s3api head-bucket --bucket "${CLAIM_BUCKET_NAME}" >/dev/null 2>&1; then
  awslocal --region "${AWS_REGION}" s3api create-bucket --bucket "${CLAIM_BUCKET_NAME}" >/dev/null
fi

ensure_table() {
  local table_name="$1"
  local has_sk="$2"
  local ttl_attr="$3"
  local has_sub_gsi="${4:-false}"

  echo "[localstack-init] ensuring DynamoDB table ${table_name}..."
  if ! awslocal --region "${AWS_REGION}" dynamodb describe-table --table-name "${table_name}" >/dev/null 2>&1; then
    if [ "${has_sk}" = "true" ]; then
      awslocal --region "${AWS_REGION}" dynamodb create-table \
        --table-name "${table_name}" \
        --billing-mode PAY_PER_REQUEST \
        --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
        --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE >/dev/null
    elif [ "${has_sub_gsi}" = "true" ]; then
      awslocal --region "${AWS_REGION}" dynamodb create-table \
        --table-name "${table_name}" \
        --billing-mode PAY_PER_REQUEST \
        --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sub,AttributeType=S \
        --key-schema AttributeName=pk,KeyType=HASH \
        --global-secondary-indexes '[{"IndexName":"sub-pk-index","KeySchema":[{"AttributeName":"sub","KeyType":"HASH"},{"AttributeName":"pk","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]' >/dev/null
    else
      awslocal --region "${AWS_REGION}" dynamodb create-table \
        --table-name "${table_name}" \
        --billing-mode PAY_PER_REQUEST \
        --attribute-definitions AttributeName=pk,AttributeType=S \
        --key-schema AttributeName=pk,KeyType=HASH >/dev/null
    fi
  elif [ "${has_sub_gsi}" = "true" ]; then
    local gsi_status
    gsi_status="$(awslocal --region "${AWS_REGION}" dynamodb describe-table \
      --table-name "${table_name}" \
      --query "Table.GlobalSecondaryIndexes[?IndexName=='sub-pk-index'].IndexStatus | [0]" \
      --output text 2>/dev/null || true)"
    if [ -z "${gsi_status}" ] || [ "${gsi_status}" = "None" ]; then
      echo "[localstack-init] adding GSI sub-pk-index to ${table_name}..."
      awslocal --region "${AWS_REGION}" dynamodb update-table \
        --table-name "${table_name}" \
        --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sub,AttributeType=S \
        --global-secondary-index-updates '[{"Create":{"IndexName":"sub-pk-index","KeySchema":[{"AttributeName":"sub","KeyType":"HASH"},{"AttributeName":"pk","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}}]' >/dev/null
    fi
  fi

  awslocal --region "${AWS_REGION}" dynamodb wait table-exists --table-name "${table_name}"

  if [ "${has_sub_gsi}" = "true" ]; then
    local i gsi_status
    for i in $(seq 1 120); do
      gsi_status="$(awslocal --region "${AWS_REGION}" dynamodb describe-table \
        --table-name "${table_name}" \
        --query "Table.GlobalSecondaryIndexes[?IndexName=='sub-pk-index'].IndexStatus | [0]" \
        --output text 2>/dev/null || true)"
      if [ "${gsi_status}" = "ACTIVE" ]; then
        break
      fi
      sleep 0.25
    done
    if [ "${gsi_status:-}" != "ACTIVE" ]; then
      echo "[localstack-init] ERROR: GSI sub-pk-index on ${table_name} did not become ACTIVE (status=${gsi_status:-unknown})" >&2
      exit 1
    fi
  fi

  local ttl_status
  ttl_status="$(awslocal --region "${AWS_REGION}" dynamodb describe-time-to-live \
    --table-name "${table_name}" \
    --query TimeToLiveDescription.TimeToLiveStatus --output text 2>/dev/null || true)"
  if [ "${ttl_status}" != "ENABLED" ]; then
    awslocal --region "${AWS_REGION}" dynamodb update-time-to-live \
      --table-name "${table_name}" \
      --time-to-live-specification "Enabled=true,AttributeName=${ttl_attr}" >/dev/null
  fi
}

ensure_table "${AUTH_TABLE_NAME}" "false" "expires_at" "true"
ensure_table "${CONTEXT_TABLE_NAME}" "true" "expires_at" "false"

echo "[localstack-init] ready"
