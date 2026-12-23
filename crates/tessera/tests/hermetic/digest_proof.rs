//! Digest proof construction and verification: the pinned HMAC-SHA3-512
//! vector, the freshness window, and malformed-proof refusals.

use tessera::digest_proof::{
    DIGEST_FRESHNESS_SECONDS, DigestProof, build_digest_proof, now_seconds, verify_digest_proof,
};

const SECRET: &str = "caller-route-secret-0123456789";
const BODY: &str = r#"{"v":1}"#;
const TS: u64 = 1_792_668_000;
// Pinned, not derived: the outer HMAC over `<TS>:<sha3-512-hex(BODY)>`.
const DIGEST: &str = "99835e18f26b34a7f342036ffd4b5678cc8edb76a9b434e1b1448b920fb4c1b953d93ca72839252549e3827bc61ce716122d48a81013fed24ebb962299477ad1";

fn verify(proof: &DigestProof, now: u64) -> bool {
    verify_digest_proof(
        SECRET,
        BODY.as_bytes(),
        Some(&proof.timestamp),
        Some(&proof.digest),
        now,
    )
}

#[test]
fn reproduces_the_pinned_vector() {
    let proof = build_digest_proof(SECRET, BODY.as_bytes(), TS);
    assert_eq!(proof.timestamp, "1792668000");
    assert_eq!(proof.digest, DIGEST);
    assert_eq!(proof.digest.len(), 128);
}

#[test]
fn the_timestamp_is_plain_decimal_unix_seconds() {
    assert_eq!(
        build_digest_proof(SECRET, BODY.as_bytes(), 0).timestamp,
        "0"
    );
    let ts = build_digest_proof(SECRET, BODY.as_bytes(), TS).timestamp;
    assert!(ts.bytes().all(|b| b.is_ascii_digit()), "{ts}");
}

#[test]
fn another_body_or_another_secret_is_another_digest() {
    let base = build_digest_proof(SECRET, BODY.as_bytes(), TS).digest;
    assert_ne!(build_digest_proof(SECRET, br#"{"v":2}"#, TS).digest, base);
    assert_ne!(
        build_digest_proof("another-secret-0123456789", BODY.as_bytes(), TS).digest,
        base
    );
}

#[test]
fn a_fresh_matching_proof_verifies() {
    let proof = build_digest_proof(SECRET, BODY.as_bytes(), TS);
    assert!(verify(&proof, TS));
}

#[test]
fn the_window_is_inclusive_at_its_edges_in_both_directions() {
    let proof = build_digest_proof(SECRET, BODY.as_bytes(), TS);
    assert!(verify(&proof, TS + DIGEST_FRESHNESS_SECONDS));
    assert!(verify(&proof, TS - DIGEST_FRESHNESS_SECONDS));
    assert!(!verify(&proof, TS + DIGEST_FRESHNESS_SECONDS + 1));
    assert!(!verify(&proof, TS - DIGEST_FRESHNESS_SECONDS - 1));
}

#[test]
fn a_just_built_proof_verifies_against_the_wall_clock() {
    let now = now_seconds();
    let proof = build_digest_proof(SECRET, BODY.as_bytes(), now);
    assert!(verify(&proof, now_seconds()));
}

#[test]
fn a_proof_under_the_wrong_secret_is_refused() {
    let proof = build_digest_proof("not-the-run-s-secret-0123456789", BODY.as_bytes(), TS);
    assert!(!verify(&proof, TS));
}

#[test]
fn malformed_proofs_are_refused() {
    let proof = build_digest_proof(SECRET, BODY.as_bytes(), TS);
    let body = BODY.as_bytes();
    let ts = Some(proof.timestamp.as_str());
    assert!(!verify_digest_proof(
        SECRET,
        body,
        ts,
        Some(&proof.digest[..64]),
        TS
    ));
    let non_hex = format!("zz{}", &proof.digest[2..]);
    assert!(!verify_digest_proof(SECRET, body, ts, Some(&non_hex), TS));
    let upper = proof.digest.to_uppercase();
    assert!(!verify_digest_proof(SECRET, body, ts, Some(&upper), TS));
    assert!(!verify_digest_proof(SECRET, body, ts, Some(""), TS));
    assert!(!verify_digest_proof(SECRET, body, ts, None, TS));
    assert!(!verify_digest_proof(
        SECRET,
        body,
        None,
        Some(&proof.digest),
        TS
    ));
    assert!(!verify_digest_proof(
        SECRET,
        body,
        Some("not-a-timestamp"),
        Some(&proof.digest),
        TS
    ));
    assert!(!verify_digest_proof(
        SECRET,
        body,
        Some(""),
        Some(&proof.digest),
        TS
    ));
    assert!(!verify_digest_proof(
        SECRET,
        body,
        Some("99999999999999999999"),
        Some(&proof.digest),
        TS
    ));
}
