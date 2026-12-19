//! SQS Standard operations, visibility extensions and S3 claim checks for
//! oversized Envelopes. The daemon decides when to settle or retry a message.

pub mod claim_check;
pub mod sqs;
