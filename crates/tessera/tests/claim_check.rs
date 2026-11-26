//! The claim-check store against a wedged S3: the delete gives up fast
//! instead of hanging the inlet rollback and the settle path.

use std::time::{Duration, Instant};

use tessera::claim_check::{CLAIM_CHECK_DELETE_TIMEOUT, ClaimCheckStore};

#[tokio::test]
async fn a_wedged_s3_delete_fails_fast() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap();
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
