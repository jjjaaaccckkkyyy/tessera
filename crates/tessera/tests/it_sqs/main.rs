//! LocalStack (SQS, S3, DynamoDB) and Redis integration tests. Run with `--features it-sqs`.

#![cfg(feature = "it-sqs")]

#[path = "../it_support/mod.rs"]
mod it_support;
#[path = "../support/mod.rs"]
mod support;

mod dynamodb_compact;
mod dynamodb_context;
mod sqs_continuity;
mod sqs_drain;
mod sqs_intake;
mod sqs_sse_delivery;
mod sqs_steering;
