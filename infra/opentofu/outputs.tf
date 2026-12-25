output "envelope_queue_url" {
  description = "URL of the primary SQS envelope queue."
  value       = aws_sqs_queue.envelopes.url
}

output "envelope_queue_arn" {
  description = "ARN of the primary SQS envelope queue."
  value       = aws_sqs_queue.envelopes.arn
}

output "envelope_dlq_url" {
  description = "URL of the SQS envelope dead-letter queue."
  value       = aws_sqs_queue.envelopes_dlq.url
}

output "envelope_dlq_arn" {
  description = "ARN of the SQS envelope dead-letter queue."
  value       = aws_sqs_queue.envelopes_dlq.arn
}

output "claim_check_bucket" {
  description = "Name of the S3 claim-check bucket."
  value       = aws_s3_bucket.claim_check.bucket
}

output "auth_table_name" {
  description = "Name of the DynamoDB auth table."
  value       = aws_dynamodb_table.auth.name
}

output "auth_table_arn" {
  description = "ARN of the DynamoDB auth table."
  value       = aws_dynamodb_table.auth.arn
}

output "context_table_name" {
  description = "Name of the DynamoDB context table."
  value       = aws_dynamodb_table.context.name
}

output "context_table_arn" {
  description = "ARN of the DynamoDB context table."
  value       = aws_dynamodb_table.context.arn
}

output "kms_key_id" {
  description = "Key ID of the AWS KMS Ed25519 JWT signing key, or null when disabled."
  value       = var.enable_kms_signing ? aws_kms_key.auth_signing[0].key_id : null
}

output "kms_key_arn" {
  description = "ARN of the AWS KMS Ed25519 JWT signing key, or null when disabled."
  value       = var.enable_kms_signing ? aws_kms_key.auth_signing[0].arn : null
}

output "kms_key_alias" {
  description = "Alias of the AWS KMS Ed25519 JWT signing key, or null when disabled."
  value       = var.enable_kms_signing ? aws_kms_alias.auth_signing[0].name : null
}

output "iam_policy_arns" {
  description = "Least-privilege IAM policy ARNs for http, mcp, sse, and worker services."
  value = var.create_iam_policies ? {
    http   = aws_iam_policy.tessera_http[0].arn
    mcp    = aws_iam_policy.tessera_mcp[0].arn
    sse    = aws_iam_policy.tessera_sse[0].arn
    worker = aws_iam_policy.tessera_worker[0].arn
  } : {}
}

output "internal_mcp_client_private_key_secret_arn" {
  description = "ARN of the Secrets Manager secret holding the internal MCP Ed25519 private key PEM, or null when disabled."
  value       = var.enable_internal_mcp_client_secret ? aws_secretsmanager_secret.internal_mcp_client_private_key[0].arn : null
}

output "internal_mcp_client_private_key_secret_name" {
  description = "Name of the Secrets Manager secret holding the internal MCP Ed25519 private key PEM, or null when disabled."
  value       = var.enable_internal_mcp_client_secret ? aws_secretsmanager_secret.internal_mcp_client_private_key[0].name : null
}

output "internal_mcp_client_public_key_parameter_arn" {
  description = "ARN of the SSM Parameter Store entry holding the internal MCP Ed25519 public key PEM, or null when disabled."
  value       = var.enable_internal_mcp_client_secret ? aws_ssm_parameter.internal_mcp_client_public_key[0].arn : null
}

output "internal_mcp_client_public_key_parameter_name" {
  description = "Name of the SSM Parameter Store entry holding the internal MCP Ed25519 public key PEM, or null when disabled."
  value       = var.enable_internal_mcp_client_secret ? aws_ssm_parameter.internal_mcp_client_public_key[0].name : null
}
