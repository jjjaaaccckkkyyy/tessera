//! The claim-check path: an envelope whose normalized bytes exceed the SQS
//! inline bound is uploaded to S3 and a small pointer rides the queue instead.

use aws_config::SdkConfig;
use aws_sdk_s3::primitives::ByteStream;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Duration;

/// The largest SQS message body; above it an envelope needs the claim-check.
pub const SQS_INLINE_BYTES: usize = 1_048_576;
/// The request and normalized-envelope cap when a claim-check store exists.
pub const CLAIM_CHECK_MAX_BODY_BYTES: usize = 16_777_216;
pub const CLAIM_CHECK_PREFIX: &str = "tessera-envelopes/";
const ENCODED_ID_MAX: usize = 512;

/// The S3 key for a messageId: `encodeURIComponent(id)`, or `sha256-<hex>` of
/// the id when the encoding is longer than 512 bytes or is a dot segment.
pub fn claim_check_key(message_id: &str) -> String {
    let encoded = encode_uri_component(message_id);
    let stem = if encoded.len() > ENCODED_ID_MAX || encoded == "." || encoded == ".." {
        let digest = Sha256::digest(message_id.as_bytes());
        let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
        format!("sha256-{hex}")
    } else {
        encoded
    };
    format!("{CLAIM_CHECK_PREFIX}{stem}.json")
}

fn encode_uri_component(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&byte) {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// The queue body that stands in for an uploaded envelope.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClaimCheckPointer {
    pub v: u8,
    pub claim_check: bool,
    pub bucket: String,
    pub key: String,
    pub message_id: String,
    pub agent_id: String,
    pub interface_id: String,
    pub bytes: usize,
}

#[derive(Clone, Debug)]
pub struct ClaimCheckStore {
    client: aws_sdk_s3::Client,
    bucket: String,
}

impl ClaimCheckStore {
    /// `force_path_style` is needed for custom endpoints such as LocalStack.
    pub fn new(sdk: &SdkConfig, bucket: &str, force_path_style: bool) -> Self {
        let config = aws_sdk_s3::config::Builder::from(sdk)
            .force_path_style(force_path_style)
            .build();
        Self {
            client: aws_sdk_s3::Client::from_conf(config),
            bucket: bucket.to_owned(),
        }
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub async fn put(&self, key: &str, body: Vec<u8>) -> anyhow::Result<()> {
        self.client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_type("application/json")
            .body(ByteStream::from(body))
            .send()
            .await?;
        Ok(())
    }

    /// Deletes `key`, abandoning the wait after 5 s: every post-failure and
    /// settle caller treats a wedged S3 as a failed delete and moves on,
    /// leaving the bucket lifecycle to reap the leftover.
    pub async fn delete(&self, key: &str) -> anyhow::Result<()> {
        tokio::time::timeout(
            CLAIM_CHECK_DELETE_TIMEOUT,
            self.client
                .delete_object()
                .bucket(&self.bucket)
                .key(key)
                .send(),
        )
        .await
        .map_err(|_| anyhow::anyhow!("claim-check S3 delete timed out"))??;
        Ok(())
    }
}
/// How long a post-failure or settle delete waits on S3 before giving up
/// and letting the bucket lifecycle reap the leftover.
pub const CLAIM_CHECK_DELETE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the drain waits for one claim-check fetch before treating it as
/// a transient failure and abandoning the message for redelivery.
pub const CLAIM_CHECK_FETCH_TIMEOUT: Duration = Duration::from_secs(15);

/// The drain-side fetch failure: the object grew past the bound (`Oversize`,
/// deleted) or anything else (`Transient`, abandoned for redelivery and
/// poisoned past the delivery cap).
#[derive(Debug, thiserror::Error)]
pub enum ClaimCheckFetchError {
    #[error("claim-check object exceeds its byte limit")]
    Oversize,
    #[error("claim-check fetch failed: {0}")]
    Transient(String),
}

impl ClaimCheckStore {
    /// Fetches `key`, refusing to buffer past `max_bytes`. A missing or
    /// unreadable object is transient: the pointer is left for redelivery.
    pub async fn get(&self, key: &str, max_bytes: usize) -> Result<Vec<u8>, ClaimCheckFetchError> {
        let out = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
            .map_err(|error| ClaimCheckFetchError::Transient(format!("{error:?}")))?;
        let mut stream = out.body;
        let mut buf = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|error| ClaimCheckFetchError::Transient(format!("{error:?}")))?;
            buf.extend_from_slice(&chunk);
            if buf.len() > max_bytes {
                return Err(ClaimCheckFetchError::Oversize);
            }
        }
        Ok(buf)
    }
}
