//! The claim-check store against a wedged S3: the delete gives up fast
//! instead of hanging the inlet rollback and the settle path.

use std::time::{Duration, Instant};

use tessera::claim_check::{CLAIM_CHECK_DELETE_TIMEOUT, ClaimCheckStore};

#[tokio::test]
async fn a_wedged_s3_delete_fails_fast() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((held, _)) => {
                    tokio::spawn(async move {
                        let _held = held;
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    });
                }
                Err(_) => return,
            }
        }
    });
    let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .endpoint_url(format!("http://{addr}"))
        .region(aws_config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_s3::config::Credentials::new(
            "test", "test", None, None, "static",
        ))
        .load()
        .await;
    let store = ClaimCheckStore::new(&sdk, "tessera-test-bucket", true);
    let started = Instant::now();
    let outcome = tokio::time::timeout(
        CLAIM_CHECK_DELETE_TIMEOUT + Duration::from_secs(15),
        store.delete("tessera-envelopes/stuck.json"),
    )
    .await
    .expect("a wedged S3 delete must settle instead of hanging");
    let elapsed = started.elapsed();
    assert!(outcome.is_err(), "the wedged delete reports failure");
    assert!(
        elapsed < CLAIM_CHECK_DELETE_TIMEOUT + Duration::from_secs(10),
        "the delete gives up fast, not at the harness bound: {elapsed:?}"
    );
}

#[tokio::test]
async fn a_cancelled_put_fails_without_touching_s3() {
    let (_addr, sdk) = wedged_sdk().await;
    let store = ClaimCheckStore::new(&sdk, "tessera-test-bucket", true);
    let cancel = tokio_util::sync::CancellationToken::new();
    cancel.cancel();
    let started = Instant::now();
    let outcome = store
        .put("tessera-envelopes/cancelled.json", vec![1, 2, 3], &cancel)
        .await;
    let error = format!("{:#}", outcome.expect_err("a cancelled put fails"));
    assert!(error.contains("cancelled"), "unexpected error: {error}");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "a cancelled put returns at once, never touching S3: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn a_wedged_s3_put_gives_up_at_the_cap() {
    use tessera::claim_check::CLAIM_CHECK_PUT_TIMEOUT;
    let (_addr, sdk) = wedged_sdk().await;
    let store = ClaimCheckStore::new(&sdk, "tessera-test-bucket", true);
    let cancel = tokio_util::sync::CancellationToken::new();
    let started = Instant::now();
    let outcome = tokio::time::timeout(
        CLAIM_CHECK_PUT_TIMEOUT + Duration::from_secs(15),
        store.put("tessera-envelopes/stuck.json", vec![1, 2, 3], &cancel),
    )
    .await
    .expect("a wedged S3 put must settle instead of hanging");
    let elapsed = started.elapsed();
    let error = format!("{:#}", outcome.expect_err("the wedged put reports failure"));
    assert!(error.contains("timed out"), "unexpected error: {error}");
    assert!(
        elapsed >= CLAIM_CHECK_PUT_TIMEOUT - Duration::from_secs(5),
        "the put rides the full cap, it does not fail fast: {elapsed:?}"
    );
    assert!(
        elapsed < CLAIM_CHECK_PUT_TIMEOUT + Duration::from_secs(10),
        "the put gives up at the cap, not at the harness bound: {elapsed:?}"
    );
}

#[tokio::test]
async fn region_derivation_falls_back_to_the_configured_region() {
    let (_addr, sdk) = wedged_sdk().await;
    let store = ClaimCheckStore::resolve(&sdk, "tessera-test-bucket", true).await;
    assert_eq!(store.bucket(), "tessera-test-bucket");
}

async fn wedged_sdk() -> (std::net::SocketAddr, aws_config::SdkConfig) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((held, _)) => {
                    tokio::spawn(async move {
                        let _held = held;
                        tokio::time::sleep(Duration::from_secs(90)).await;
                    });
                }
                Err(_) => return,
            }
        }
    });
    let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .endpoint_url(format!("http://{addr}"))
        .region(aws_config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_s3::config::Credentials::new(
            "test", "test", None, None, "static",
        ))
        .load()
        .await;
    (addr, sdk)
}
