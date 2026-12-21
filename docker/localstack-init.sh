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

  echo "[localstack-init] ensuring DynamoDB table ${table_name}..."
  if ! awslocal --region "${AWS_REGION}" dynamodb describe-table --table-name "${table_name}" >/dev/null 2>&1; then
    if [ "${has_sk}" = "true" ]; then
      awslocal --region "${AWS_REGION}" dynamodb create-table \
        --table-name "${table_name}" \
        --billing-mode PAY_PER_REQUEST \
        --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
        --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE >/dev/null
    else
      awslocal --region "${AWS_REGION}" dynamodb create-table \
        --table-name "${table_name}" \
        --billing-mode PAY_PER_REQUEST \
        --attribute-definitions AttributeName=pk,AttributeType=S \
        --key-schema AttributeName=pk,KeyType=HASH >/dev/null
    fi
  fi

  awslocal --region "${AWS_REGION}" dynamodb wait table-exists --table-name "${table_name}"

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

ensure_table "${AUTH_TABLE_NAME}" "false" "expires_at"
ensure_table "${CONTEXT_TABLE_NAME}" "true" "expires_at"

echo "[localstack-init] ready"
