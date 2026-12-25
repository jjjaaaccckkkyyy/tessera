locals {
  internal_mcp_client_secret_name               = coalesce(var.internal_mcp_client_secret_name, "${var.name_prefix}/internal-mcp/client-private-key-pem")
  internal_mcp_client_public_key_parameter_name = coalesce(var.internal_mcp_client_public_key_parameter_name, "/${var.name_prefix}/internal-mcp/client-public-key-pem")
}

# -----------------------------------------------------------------------------
# SQS Envelope Queue + Dead-Letter Queue
# -----------------------------------------------------------------------------

resource "aws_sqs_queue" "envelopes_dlq" {
  name                      = "${var.queue_name}-dlq"
  message_retention_seconds = 1209600
}

resource "aws_sqs_queue" "envelopes" {
  name                       = var.queue_name
  visibility_timeout_seconds = var.queue_visibility_timeout_seconds
  receive_wait_time_seconds  = var.queue_receive_wait_time_seconds

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.envelopes_dlq.arn
    maxReceiveCount     = var.dlq_max_receive_count
  })
}

# -----------------------------------------------------------------------------
# S3 Claim-Check Bucket
# -----------------------------------------------------------------------------

resource "aws_s3_bucket" "claim_check" {
  bucket        = var.claim_bucket_name
  force_destroy = var.claim_bucket_force_destroy
}

resource "aws_s3_bucket_public_access_block" "claim_check" {
  bucket = aws_s3_bucket.claim_check.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "claim_check" {
  bucket = aws_s3_bucket.claim_check.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

# -----------------------------------------------------------------------------
# DynamoDB Tables
# -----------------------------------------------------------------------------

resource "aws_dynamodb_table" "auth" {
  name         = var.auth_table_name
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sub"
    type = "S"
  }

  global_secondary_index {
    name            = "sub-pk-index"
    hash_key        = "sub"
    range_key       = "pk"
    projection_type = "ALL"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }
}

resource "aws_dynamodb_table" "context" {
  name         = var.context_table_name
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  range_key    = "sk"

  attribute {
    name = "pk"
    type = "S"
  }

  attribute {
    name = "sk"
    type = "S"
  }

  ttl {
    attribute_name = "expires_at"
    enabled        = true
  }
}

# -----------------------------------------------------------------------------
# Optional AWS KMS P-256 (ES256) JWT Signing Key
# -----------------------------------------------------------------------------

resource "aws_kms_key" "auth_signing" {
  count = var.enable_kms_signing ? 1 : 0

  description              = "Tessera P-256 (ES256) JWT signing key (ADR-0012/ADR-0013)"
  customer_master_key_spec = "ECC_NIST_P256"
  key_usage                = "SIGN_VERIFY"
  enable_key_rotation      = false
  deletion_window_in_days  = var.kms_deletion_window_in_days
}

resource "aws_kms_alias" "auth_signing" {
  count = var.enable_kms_signing ? 1 : 0

  name          = var.kms_key_alias
  target_key_id = aws_kms_key.auth_signing[0].key_id
}

# -----------------------------------------------------------------------------
# Optional Internal MCP Ed25519 Client Keypair Containers (out-of-band values)
# -----------------------------------------------------------------------------

resource "aws_secretsmanager_secret" "internal_mcp_client_private_key" {
  count = var.enable_internal_mcp_client_secret ? 1 : 0

  name                    = local.internal_mcp_client_secret_name
  description             = "Ed25519 PKCS#8 private key PEM for tessera-worker RFC 7523 client assertions (populated out of band; never stored in OpenTofu state)."
  recovery_window_in_days = var.internal_mcp_client_secret_recovery_window_in_days
}

resource "aws_ssm_parameter" "internal_mcp_client_public_key" {
  count = var.enable_internal_mcp_client_secret ? 1 : 0

  name        = local.internal_mcp_client_public_key_parameter_name
  description = "Ed25519 SPKI public key PEM for tessera-http verification of tessera-worker client assertions (populated out of band)."
  type        = "String"
  value       = "UNSET"

  lifecycle {
    ignore_changes = [value]
  }
}

# -----------------------------------------------------------------------------
# Least-Privilege IAM Policies (ADR-0013 service separation)
# -----------------------------------------------------------------------------

data "aws_iam_policy_document" "tessera_http" {
  count = var.create_iam_policies ? 1 : 0

  statement {
    sid = "AuthTableAccess"
    actions = [
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:DeleteItem",
      "dynamodb:Query",
      "dynamodb:BatchWriteItem",
      "dynamodb:TransactWriteItems",
      "dynamodb:DescribeTable",
    ]
    resources = [
      aws_dynamodb_table.auth.arn,
      "${aws_dynamodb_table.auth.arn}/index/*",
    ]
  }

  statement {
    sid     = "ReadContextTableForAgentOwnership"
    actions = ["dynamodb:GetItem"]
    resources = [
      aws_dynamodb_table.context.arn,
    ]
  }

  dynamic "statement" {
    for_each = var.enable_kms_signing ? [1] : []
    content {
      sid = "KmsJwtSigning"
      actions = [
        "kms:Sign",
        "kms:GetPublicKey",
        "kms:DescribeKey",
      ]
      resources = [
        aws_kms_key.auth_signing[0].arn,
      ]
    }
  }

  dynamic "statement" {
    for_each = var.enable_internal_mcp_client_secret ? [1] : []
    content {
      sid = "InternalMcpClientPublicKeyRead"
      actions = [
        "ssm:GetParameter",
      ]
      resources = [
        aws_ssm_parameter.internal_mcp_client_public_key[0].arn,
      ]
    }
  }
}

resource "aws_iam_policy" "tessera_http" {
  count = var.create_iam_policies ? 1 : 0

  name        = "${var.name_prefix}-http"
  description = "Least-privilege policy for tessera http (auth table, optional KMS signing, and optional internal MCP public key read)."
  policy      = data.aws_iam_policy_document.tessera_http[0].json
}

data "aws_iam_policy_document" "tessera_mcp" {
  count = var.create_iam_policies ? 1 : 0

  statement {
    sid = "EnvelopeQueueEnqueue"
    actions = [
      "sqs:SendMessage",
      "sqs:GetQueueAttributes",
    ]
    resources = [
      aws_sqs_queue.envelopes.arn,
    ]
  }

  statement {
    sid = "ClaimCheckPut"
    actions = [
      "s3:PutObject",
    ]
    resources = [
      "${aws_s3_bucket.claim_check.arn}/*",
    ]
  }

  statement {
    sid = "AuthAndContextTablesAccess"
    actions = [
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:DeleteItem",
      "dynamodb:Query",
      "dynamodb:ConditionCheckItem",
      "dynamodb:TransactWriteItems",
    ]
    resources = [
      aws_dynamodb_table.auth.arn,
      "${aws_dynamodb_table.auth.arn}/index/*",
      aws_dynamodb_table.context.arn,
    ]
  }
}

resource "aws_iam_policy" "tessera_mcp" {
  count = var.create_iam_policies ? 1 : 0

  name        = "${var.name_prefix}-mcp"
  description = "Least-privilege policy for tessera mcp (SQS send, S3 put, auth/context tables)."
  policy      = data.aws_iam_policy_document.tessera_mcp[0].json
}

data "aws_iam_policy_document" "tessera_sse" {
  count = var.create_iam_policies ? 1 : 0

  statement {
    sid = "ContextTableSseAccess"
    actions = [
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:DeleteItem",
      "dynamodb:Query",
      "dynamodb:ConditionCheckItem",
      "dynamodb:TransactWriteItems",
    ]
    resources = [
      aws_dynamodb_table.context.arn,
    ]
  }
}

resource "aws_iam_policy" "tessera_sse" {
  count = var.create_iam_policies ? 1 : 0

  name        = "${var.name_prefix}-sse"
  description = "Least-privilege policy for tessera sse (context table only for 24h replay and HTTP/2 live push routes)."
  policy      = data.aws_iam_policy_document.tessera_sse[0].json
}

data "aws_iam_policy_document" "tessera_worker" {
  count = var.create_iam_policies ? 1 : 0

  statement {
    sid = "EnvelopeQueueConsume"
    actions = [
      "sqs:ReceiveMessage",
      "sqs:DeleteMessage",
      "sqs:ChangeMessageVisibility",
      "sqs:GetQueueAttributes",
    ]
    resources = [
      aws_sqs_queue.envelopes.arn,
    ]
  }

  statement {
    sid = "ClaimCheckReadWrite"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
    ]
    resources = [
      "${aws_s3_bucket.claim_check.arn}/*",
    ]
  }

  statement {
    sid = "ContextTableAccess"
    actions = [
      "dynamodb:GetItem",
      "dynamodb:PutItem",
      "dynamodb:UpdateItem",
      "dynamodb:DeleteItem",
      "dynamodb:Query",
      "dynamodb:ConditionCheckItem",
      "dynamodb:TransactWriteItems",
    ]
    resources = [
      aws_dynamodb_table.context.arn,
    ]
  }

  dynamic "statement" {
    for_each = var.enable_internal_mcp_client_secret ? [1] : []
    content {
      sid = "InternalMcpClientPrivateKeyRead"
      actions = [
        "secretsmanager:GetSecretValue",
        "secretsmanager:DescribeSecret",
      ]
      resources = [
        aws_secretsmanager_secret.internal_mcp_client_private_key[0].arn,
      ]
    }
  }
}

resource "aws_iam_policy" "tessera_worker" {
  count = var.create_iam_policies ? 1 : 0

  name        = "${var.name_prefix}-worker"
  description = "Least-privilege policy for tessera worker (SQS consume, S3 claim checks, context table, and optional internal MCP private key read)."
  policy      = data.aws_iam_policy_document.tessera_worker[0].json
}
