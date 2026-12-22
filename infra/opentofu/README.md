# Tessera OpenTofu Stack

Declarative OpenTofu configuration that provisions Tessera's AWS resources identically for LocalStack 4.14.0 and real AWS.

## What it provisions

- **SQS**: primary envelope queue (`tessera-envelopes`) with visibility timeout, long polling, and redrive policy to a dead-letter queue (`tessera-envelopes-dlq`, 14-day retention, `maxReceiveCount = 9`).
- **S3**: claim-check bucket (`tessera-claim-check`) with all public-access blocks enabled and `AES256` default server-side encryption.
- **DynamoDB**:
  - Auth table (`tessera-auth`): `PAY_PER_REQUEST`, partition key `pk` (`S`), GSI `sub-pk-index` (`sub` `HASH` / `pk` `RANGE`, `ALL` projection), TTL on `expires_at`.
  - Context table (`tessera-context`): `PAY_PER_REQUEST`, partition key `pk` (`S`), sort key `sk` (`S`), TTL on `expires_at`.
- **AWS KMS (optional)**: asymmetric P-256 (`ES256`) signing key (`ECC_NIST_P256`, `SIGN_VERIFY`, automatic rotation disabled) and alias (`alias/tessera-auth-signing`) for `tessera http` JWT signing per ADR-0012/ADR-0013.
- **IAM policies (optional)**: three least-privilege managed policies matching ADR-0013 service separation (see below).

## LocalStack usage

Start LocalStack (and Redis/Mailpit) via Docker Compose, then apply the stack with the wrapper script:

```sh
docker compose up -d --wait
./scripts/local/setup-localstack.sh
```

`scripts/local/setup-localstack.sh` runs `tofu` if installed on `PATH`, or falls back to the `ghcr.io/opentofu/opentofu:1.11` container. It stores state, `TF_DATA_DIR`, and the provider plugin cache under the gitignored `.local/opentofu/` directory so `infra/opentofu/` stays clean.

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

### Service IAM boundaries

When `create_iam_policies = true`, the stack creates three separate managed policies matching ADR-0013:

| Policy | Allowed | Denied / omitted |
| --- | --- | --- |
| `<name_prefix>-http` | Auth table + index read/write/describe; optional `kms:Sign`, `kms:GetPublicKey`, `kms:DescribeKey` on the signing key | Zero SQS, zero S3, zero context table permissions |
| `<name_prefix>-mcp` | SQS `SendMessage` / `GetQueueAttributes`; S3 `PutObject` on claim checks; auth table (+ index) and context table read/write/transact | Zero `kms:Sign`, zero `sqs:ReceiveMessage` |
| `<name_prefix>-worker` | SQS `ReceiveMessage` / `DeleteMessage` / `ChangeMessageVisibility` / `GetQueueAttributes`; S3 `GetObject` / `PutObject` / `DeleteObject` on claim checks; context table read/write | Zero auth table permissions, zero `kms:Sign` |

Attach each policy only to its corresponding service execution role.

### Upgrading / validation

Run formatting and validation checks without touching local state:

```sh
tofu fmt -check -recursive infra/opentofu
TF_DATA_DIR=.local/opentofu/validate-data tofu -chdir=infra/opentofu init -backend=false
TF_DATA_DIR=.local/opentofu/validate-data tofu -chdir=infra/opentofu validate
```
