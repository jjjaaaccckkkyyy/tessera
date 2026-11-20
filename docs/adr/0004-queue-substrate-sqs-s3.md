# Queue substrate is SQS + S3 claim-check (record, not re-decision)

The source ADR chain's last word describes Redis Streams / processing lists, but the shipped system runs on an SQS Standard envelope queue with an S3 claim-check pointer for oversize envelopes, settled-marks and steering in Redis, and LocalStack for local runs. Tessera adopts the shipped substrate as-is: no ADR in the old chain records that migration, so this ADR is the record. The at-least-once + settle-after-post contract and the 8-delivery cap ride along unchanged.
