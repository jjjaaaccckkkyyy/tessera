//! The Digest proof on every outcome POST: `x-timestamp` (decimal unix
//! seconds) and `x-digest`, the lowercase hex HMAC-SHA3-512 under the shared
//! secret of `"<timestamp>:<hex(SHA3-512(body))>"`. Receivers accept proofs
//! within ±300 s; replays inside the window rely on generationId idempotency.

use std::time::{SystemTime, UNIX_EPOCH};

use hmac::{KeyInit as _, Mac as _, SimpleHmac};
use sha3::{Digest as _, Sha3_512};
use subtle::ConstantTimeEq;

pub const TIMESTAMP_HEADER: &str = "x-timestamp";
pub const DIGEST_HEADER: &str = "x-digest";
pub const DIGEST_FRESHNESS_SECONDS: u64 = 300;
/// JavaScript's `Number.MAX_SAFE_INTEGER`; a real unix second never needs more.
const MAX_SAFE_SECONDS: u64 = (1 << 53) - 1;

type HmacSha3_512 = SimpleHmac<Sha3_512>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DigestProof {
    pub timestamp: String,
    pub digest: String,
}

pub fn now_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

pub fn build_digest_proof(secret: &str, body: &[u8], timestamp_seconds: u64) -> DigestProof {
    let timestamp = timestamp_seconds.to_string();
    let body_hash = hex::encode(Sha3_512::digest(body));
    let mut mac =
        HmacSha3_512::new_from_slice(secret.as_bytes()).expect("HMAC takes any key length");
    mac.update(format!("{timestamp}:{body_hash}").as_bytes());
    DigestProof {
        timestamp,
        digest: hex::encode(mac.finalize().into_bytes()),
    }
}

/// One boolean for every refusal (absent, malformed, stale, or wrong), so a
/// receiver answers 403 without telling a prober which check failed.
pub fn verify_digest_proof(
    secret: &str,
    body: &[u8],
    timestamp: Option<&str>,
    digest_hex: Option<&str>,
    now_seconds: u64,
) -> bool {
    let (Some(timestamp), Some(digest_hex)) = (timestamp, digest_hex) else {
        return false;
    };
    let decimal = !timestamp.is_empty() && timestamp.bytes().all(|b| b.is_ascii_digit());
    let hex = !digest_hex.is_empty()
        && digest_hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if !decimal || !hex {
        return false;
    }
    let Ok(seconds) = timestamp.parse::<u64>() else {
        return false;
    };
    if seconds > MAX_SAFE_SECONDS || now_seconds.abs_diff(seconds) > DIGEST_FRESHNESS_SECONDS {
        return false;
    }
    let expected = build_digest_proof(secret, body, seconds).digest;
    expected.len() == digest_hex.len()
        && bool::from(expected.as_bytes().ct_eq(digest_hex.as_bytes()))
}
