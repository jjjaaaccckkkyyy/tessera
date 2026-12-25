# Tessera OpenTofu Stack

Declarative OpenTofu configuration that provisions Tessera's AWS resources identically for LocalStack 4.14.0 and real AWS.

## What it provisions

- **SQS**: primary envelope queue (`tessera-envelopes`) with visibility timeout, long polling, and redrive policy to a dead-letter queue (`tessera-envelopes-dlq`, 14-day retention, `maxReceiveCount = 9`).
- **S3**: claim-check bucket (`tessera-claim-check`) with all public-access blocks enabled and `AES256` default server-side encryption.
- **DynamoDB**:
  - Auth table (`tessera-auth`): `PAY_PER_REQUEST`, partition key `pk` (`S`), GSI `sub-pk-index` (`sub` `HASH` / `pk` `RANGE`, `ALL` projection), TTL on `expires_at`.
  - Context table (`tessera-context`): `PAY_PER_REQUEST`, partition key `pk` (`S`), sort key `sk` (`S`), TTL on `expires_at`.
- **AWS KMS (optional)**: asymmetric P-256 (`ES256`) signing key (`ECC_NIST_P256`, `SIGN_VERIFY`, automatic rotation disabled) and alias (`alias/tessera-auth-signing`) for `tessera http` JWT signing per ADR-0012/ADR-0013.
- **Internal MCP client keypair containers (optional)**: empty Secrets Manager secret (`<name_prefix>/internal-mcp/client-private-key-pem`, no `aws_secretsmanager_secret_version`) and SSM parameter (`/<name_prefix>/internal-mcp/client-public-key-pem`, `ignore_changes = [value]`) populated out of band so private key material never enters OpenTofu state.
- **IAM policies (optional)**: three least-privilege managed policies matching ADR-0013 service separation (see below).

## LocalStack usage

Start LocalStack (and Redis/Mailpit) via Docker Compose, then apply the stack with the wrapper script:

```sh
docker compose up -d --wait
cargo xtask setup-localstack
```

`cargo xtask setup-localstack` runs `tofu` if installed on `PATH`, or falls back to the `ghcr.io/opentofu/opentofu:1.11` container. It stores state, `TF_DATA_DIR`, and the provider plugin cache under the gitignored `.local/opentofu/` directory so `infra/opentofu/` stays clean.

`environments/localstack.tfvars` sets `enable_kms_signing = true` so local development uses the same AWS KMS `ECC_NIST_P256` (`ES256`) signing path as production, configured via `KMS_SIGNING_KEY_ID` / `KMS_SIGNING_KID` and `KMS_ENDPOINT_URL` alongside the checked-in `config/auth.json` client registry.

## Real AWS usage

Copy `environments/aws.tfvars.example` to a gitignored file (for example `environments/prod.tfvars`), edit globally unique resource names (especially `claim_bucket_name`), and apply with `enable_kms_signing = true`:

```sh
cd infra/opentofu
cp environments/aws.tfvars.example environments/prod.tfvars
# edit environments/prod.tfvars and configure a remote state backend

tofu init
tofu plan -var-file=environments/prod.tfvars
tofu apply -var-file=environments/prod.tfvars
```

### Remote state backend

No `backend` block is hardcoded in this stack so LocalStack can use local state under `.local/opentofu/localstack.tfstate`. For shared or production AWS environments, add a `backend "s3"` block in a `backend.tf` override (or pass backend settings via `tofu init -backend-config=...`) with encryption and state locking enabled (`use_lockfile = true` or a DynamoDB lock table).

### Populating / rotating the internal MCP client keypair

Generate an Ed25519 keypair in memory and write the private key to Secrets Manager (`INTERNAL_MCP_CLIENT_KEY_PEM` on `tessera worker`) and the public key to SSM Parameter Store (`INTERNAL_MCP_CLIENT_PUBLIC_KEY_PEM` on `tessera http`) without touching disk or OpenTofu state:

```sh
SECRET_NAME=$(tofu -chdir=infra/opentofu output -raw internal_mcp_client_private_key_secret_name)
PARAM_NAME=$(tofu -chdir=infra/opentofu output -raw internal_mcp_client_public_key_parameter_name)
KEY=$(openssl genpkey -algorithm ED25519 2>/dev/null)
PUB=$(printf '%s\n' "$KEY" | openssl pkey -pubout 2>/dev/null)

aws secretsmanager put-secret-value --secret-id "$SECRET_NAME" --secret-string "$KEY"
aws ssm put-parameter --name "$PARAM_NAME" --type String --value "$PUB" --overwrite
unset KEY PUB
```

`environments/localstack.tfvars` sets `enable_internal_mcp_client_secret = false` because local `docker-compose.yml` only enables `sqs,s3,dynamodb,iam,sts,kms` and `cargo xtask dev` uses `.env` or ephemeral keys.

### Service IAM boundaries

When `create_iam_policies = true`, the stack creates three separate managed policies matching ADR-0013:

| Policy | Allowed | Denied / omitted |
| --- | --- | --- |
| `<name_prefix>-http` | Auth table + index read/write/describe; read-only `dynamodb:GetItem` on the context table for agent ownership checks; optional `kms:Sign`, `kms:GetPublicKey`, `kms:DescribeKey` on the signing key; optional `ssm:GetParameter` on the internal MCP public key parameter | Zero SQS, zero S3, zero context-table writes, zero Secrets Manager permissions |
| `<name_prefix>-mcp` | SQS `SendMessage` / `GetQueueAttributes`; S3 `PutObject` on claim checks; auth table (+ index) and context table read/write/transact | Zero `kms:Sign`, zero `sqs:ReceiveMessage`, zero internal MCP key permissions |
| `<name_prefix>-worker` | SQS `ReceiveMessage` / `DeleteMessage` / `ChangeMessageVisibility` / `GetQueueAttributes`; S3 `GetObject` / `PutObject` / `DeleteObject` on claim checks; context table read/write; optional `secretsmanager:GetSecretValue` / `secretsmanager:DescribeSecret` on the internal MCP private key secret | Zero auth table permissions, zero `kms:Sign` |

Attach each policy only to its corresponding service execution role.

### Upgrading / validation

Run formatting and validation checks without touching local state:

```sh
tofu fmt -check -recursive infra/opentofu
TF_DATA_DIR=.local/opentofu/validate-data tofu -chdir=infra/opentofu init -backend=false
TF_DATA_DIR=.local/opentofu/validate-data tofu -chdir=infra/opentofu validate
```
