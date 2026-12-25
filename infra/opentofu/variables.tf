variable "aws_region" {
  description = "AWS region where Tessera resources are provisioned."
  type        = string
  default     = "us-east-1"
}

variable "name_prefix" {
  description = "Prefix used for IAM policy names and related shared resources."
  type        = string
  default     = "tessera"
}

variable "queue_name" {
  description = "Name of the primary SQS envelope queue (DLQ is suffixed with -dlq)."
  type        = string
  default     = "tessera-envelopes"
}

variable "dlq_max_receive_count" {
  description = "Number of receives before SQS redrives a message to the DLQ."
  type        = number
  default     = 9
}

variable "queue_visibility_timeout_seconds" {
  description = "SQS visibility timeout in seconds for the envelope queue."
  type        = number
  default     = 60
}

variable "queue_receive_wait_time_seconds" {
  description = "Long-polling wait time in seconds for the envelope queue."
  type        = number
  default     = 5
}

variable "claim_bucket_name" {
  description = "Name of the S3 bucket storing oversized envelope/reply claim-check payloads."
  type        = string
  default     = "tessera-claim-check"
}

variable "claim_bucket_force_destroy" {
  description = "Allow destroying the claim-check bucket even when it contains objects."
  type        = bool
  default     = false
}

variable "auth_table_name" {
  description = "Name of the DynamoDB table storing auth records."
  type        = string
  default     = "tessera-auth"
}

variable "context_table_name" {
  description = "Name of the DynamoDB table storing session-scoped Agent context."
  type        = string
  default     = "tessera-context"
}

variable "enable_kms_signing" {
  description = "Create the AWS KMS Ed25519 JWT signing key (true for AWS, false for LocalStack 4.14.0)."
  type        = bool
  default     = true
}

variable "kms_key_alias" {
  description = "KMS alias for the Ed25519 JWT signing key."
  type        = string
  default     = "alias/tessera-auth-signing"
}

variable "kms_deletion_window_in_days" {
  description = "Waiting period before scheduled deletion of the KMS signing key."
  type        = number
  default     = 30
}

variable "create_iam_policies" {
  description = "Create least-privilege IAM policies separated for http, mcp, and worker services."
  type        = bool
  default     = true
}

variable "enable_internal_mcp_client_secret" {
  description = "Create the Secrets Manager secret container and SSM public key parameter for the internal MCP Ed25519 client keypair (populated out of band so private key material never enters OpenTofu state)."
  type        = bool
  default     = true
}

variable "internal_mcp_client_secret_name" {
  description = "Secrets Manager secret name for the internal MCP Ed25519 PKCS#8 private key PEM. Defaults to <name_prefix>/internal-mcp/client-private-key-pem."
  type        = string
  nullable    = true
  default     = null
}

variable "internal_mcp_client_public_key_parameter_name" {
  description = "SSM Parameter Store name for the internal MCP Ed25519 SPKI public key PEM. Defaults to /<name_prefix>/internal-mcp/client-public-key-pem."
  type        = string
  nullable    = true
  default     = null
}

variable "internal_mcp_client_secret_recovery_window_in_days" {
  description = "Secrets Manager recovery window in days before permanent deletion (use 0 for ephemeral/non-prod environments)."
  type        = number
  default     = 30
}

variable "localstack_endpoint" {
  description = "LocalStack gateway URL (e.g. http://127.0.0.1:14566). Leave null for real AWS."
  type        = string
  nullable    = true
  default     = null
}

variable "tags" {
  description = "Default tags applied to taggable AWS resources."
  type        = map(string)
  default = {
    Project   = "tessera"
    ManagedBy = "opentofu"
  }
}
