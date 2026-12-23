//! The claim-check path: an envelope whose normalized bytes exceed the SQS
//! inline bound is uploaded to S3 and a small pointer rides the queue instead.

use aws_config::SdkConfig;
use aws_config::retry::RetryConfig;
use aws_sdk_s3::primitives::ByteStream;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::time::Duration;
use tokio_util::sync::CancellationToken;

/// The largest SQS message body; above it an envelope needs the claim-check.
pub const SQS_INLINE_BYTES: usize = 1_048_576;
/// The request and normalized-envelope cap when a claim-check store exists.
pub const CLAIM_CHECK_MAX_BODY_BYTES: usize = 16_777_216;
pub const CLAIM_CHECK_PREFIX: &str = "tessera-envelopes/";
const ENCODED_ID_MAX: usize = 512;

/// The S3 key for a generationId: `encodeURIComponent(id)`, or `sha256-<hex>` of
/// the id when the encoding is longer than 512 bytes or is a dot segment.
pub fn claim_check_key(generation_id: &str) -> String {
    let encoded = encode_uri_component(generation_id);
    let stem = if encoded.len() > ENCODED_ID_MAX || encoded == "." || encoded == ".." {
        let digest = Sha256::digest(generation_id.as_bytes());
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
    pub generation_id: String,
    pub agent_id: String,
    pub interface_id: String,
    pub bytes: usize,
}

#[derive(Clone, Debug)]
pub struct ClaimCheckStore {
    client: aws_sdk_s3::Client,
    bucket: String,
    put_timeout: Duration,
    delete_timeout: Duration,
}

impl ClaimCheckStore {
    /// `force_path_style` is needed for custom endpoints such as LocalStack.
    /// Retries stay capped at the client: three attempts, then the caller
    /// sees the error — an unbounded SDK retry would wedge the intake door
    /// and the drain behind one slow bucket.
    pub fn new(sdk: &SdkConfig, bucket: &str, force_path_style: bool) -> Self {
        Self::with_timeouts(
            sdk,
            bucket,
            force_path_style,
            CLAIM_CHECK_PUT_TIMEOUT,
            CLAIM_CHECK_DELETE_TIMEOUT,
        )
    }

    /// Construct a store with custom put and delete timeouts. Production
    /// callers use [`Self::new`]; tests shorten the caps against a wedged
    /// loopback server.
    pub fn with_timeouts(
        sdk: &SdkConfig,
        bucket: &str,
        force_path_style: bool,
        put_timeout: Duration,
        delete_timeout: Duration,
    ) -> Self {
        let config = aws_sdk_s3::config::Builder::from(sdk)
            .force_path_style(force_path_style)
            .retry_config(RetryConfig::standard().with_max_attempts(3))
            .build();
        Self {
            client: aws_sdk_s3::Client::from_conf(config),
            bucket: bucket.to_owned(),
            put_timeout,
            delete_timeout,
        }
    }

    /// Build a store for `bucket`, deriving the bucket's region first: the
    /// queue's region is not necessarily the bucket's, and S3 answers a
    /// wrong-region client with a redirect error. The location probe runs
    /// once here, never per request; when it fails (LocalStack answers
    /// without one, the endpoint is down) the queue's region stands.
    pub async fn resolve(sdk: &SdkConfig, bucket: &str, force_path_style: bool) -> Self {
        let store = Self::new(sdk, bucket, force_path_style);
        let derived = tokio::time::timeout(CLAIM_CHECK_REGION_PROBE_TIMEOUT, store.bucket_region())
            .await
            .ok()
            .flatten();
        match derived {
            Some(region)
                if sdk.region().map(aws_config::Region::as_ref) != Some(region.as_ref()) =>
            {
                log::debug!(
                    bucket,
                    region = region.as_ref();
                    "claim-check bucket region overridden"
                );
                let config = aws_sdk_s3::config::Builder::from(sdk)
                    .force_path_style(force_path_style)
                    .retry_config(RetryConfig::standard().with_max_attempts(3))
                    .region(region)
                    .build();
                Self {
                    client: aws_sdk_s3::Client::from_conf(config),
                    bucket: bucket.to_owned(),
                    put_timeout: CLAIM_CHECK_PUT_TIMEOUT,
                    delete_timeout: CLAIM_CHECK_DELETE_TIMEOUT,
                }
            }
            _ => {
                log::debug!(
                    bucket,
                    region = sdk.region().map(aws_config::Region::as_ref).unwrap_or("");
                    "claim-check using configured region"
                );
                store
            }
        }
    }

    /// The bucket's home region from `GetBucketLocation`: empty means the
    /// `us-east-1` default, `EU` the legacy `eu-west-1`. `None` leaves the
    /// caller on the configured region.
    async fn bucket_region(&self) -> Option<aws_config::Region> {
        let out = self
            .client
            .get_bucket_location()
            .bucket(&self.bucket)
            .send()
            .await
            .ok()?;
        let location = out
            .location_constraint()
            .map(|constraint| constraint.as_str().to_owned())
            .unwrap_or_default();
        let region = match location.as_str() {
            "" => "us-east-1".to_owned(),
            "EU" => "eu-west-1".to_owned(),
            region => region.to_owned(),
        };
        Some(aws_config::Region::new(region))
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// Uploads `key`, giving up at the put cap and abandoning the
    /// request when `cancel` fires: a wedged S3 must neither hold the intake
    /// door past its timeout nor outlive daemon shutdown.
    pub async fn put(
        &self,
        key: &str,
        body: Vec<u8>,
        cancel: &CancellationToken,
    ) -> anyhow::Result<()> {
        if cancel.is_cancelled() {
            anyhow::bail!("claim-check S3 upload cancelled");
        }
        let bytes = body.len();
        let send = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .content_type("application/json")
            .body(ByteStream::from(body))
            .send();
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                log::debug!(bucket:% = self.bucket, key, bytes, outcome = "cancelled"; "claim-check put");
                anyhow::bail!("claim-check S3 upload cancelled");
            }
            result = tokio::time::timeout(self.put_timeout, send) => {
                result
                    .map_err(|_| anyhow::anyhow!("claim-check S3 upload timed out"))??;
                log::debug!(bucket:% = self.bucket, key, bytes, outcome = "ok"; "claim-check put");
                Ok(())
            }
        }
    }

    /// Deletes `key`, abandoning the wait after 5 s: every post-failure and
    /// settle caller treats a wedged S3 as a failed delete and moves on,
    /// leaving the bucket lifecycle to reap the leftover.
    pub async fn delete(&self, key: &str) -> anyhow::Result<()> {
        tokio::time::timeout(
            self.delete_timeout,
            self.client
                .delete_object()
                .bucket(&self.bucket)
                .key(key)
                .send(),
        )
        .await
        .map_err(|_| anyhow::anyhow!("claim-check S3 delete timed out"))??;
        log::debug!(bucket:% = self.bucket, key; "claim-check deleted");
        Ok(())
    }
}
/// How long a post-failure or settle delete waits on S3 before giving up
/// and letting the bucket lifecycle reap the leftover.
pub const CLAIM_CHECK_DELETE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the drain waits for one claim-check fetch before treating it as
/// a transient failure and abandoning the message for redelivery.
pub const CLAIM_CHECK_FETCH_TIMEOUT: Duration = Duration::from_secs(15);
/// How long an intake claim-check upload waits on S3 before failing the
/// push: 16 MiB needs more headroom than a fetch.
pub const CLAIM_CHECK_PUT_TIMEOUT: Duration = Duration::from_secs(30);
/// How long region derivation waits on `GetBucketLocation` before keeping
/// the queue's region.
const CLAIM_CHECK_REGION_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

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
                log::debug!(bucket:% = self.bucket, key, bytes = buf.len(), max_bytes, outcome = "oversize"; "claim-check get");
                return Err(ClaimCheckFetchError::Oversize);
            }
        }
        log::debug!(bucket:% = self.bucket, key, bytes = buf.len(), outcome = "ok"; "claim-check get");
        Ok(buf)
    }
}
