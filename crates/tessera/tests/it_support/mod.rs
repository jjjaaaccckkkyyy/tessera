//! Real Redis + LocalStack for the service-backed tiers. Each harness owns a
//! unique Redis key prefix and uniquely named SQS queue / S3 bucket, so runs
//! can overlap on the shared servers; nothing here flushes a db or purges a
//! queue. Leftovers from a crashed run are inert and carry a `tessera-it-`
//! (queue, bucket) or `tessera-test-` (key) prefix.

#![allow(dead_code)]

pub mod loopback;

use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};

use aws_config::SdkConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_sqs::types::QueueAttributeName;
use redis::aio::ConnectionManager;
use tessera::claim_check::ClaimCheckStore;
use tessera::config::{InferenceConfig, IntakeConfig};
use tessera::drain::SQS_MAX_RECEIVE_COUNT;
use tessera::envelope::InferenceRoute;
use tessera::intake::{InletKnobs, Owners, SqsInlet};
use tessera::keys::Keys;
use tessera::sqs::SqsFabric;
use tessera_auth::{JwtVerifier, test_auth, test_id_token, test_token};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_store::steering::SteeringDeps;
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;

pub const TESSERA_DBS: std::ops::RangeInclusive<i64> = 25..=31;
pub const IT_SCOPES: &str =
    "openid prompts:write outlets:write outlets:read tasks:read steering:write";

pub fn token() -> String {
    test_token("agent-it", "it", IT_SCOPES)
}

pub fn id_token() -> String {
    test_id_token("agent-it", "it", Some("Atlas"), None)
}

fn required(var: &str) -> String {
    std::env::var(var).unwrap_or_else(|_| {
        panic!("{var} is required by the selected service test tier (see .cargo/config.toml)")
    })
}

pub fn redis_url() -> String {
    let url = required("TEST_REDIS_URL");
    let db = url
        .rsplit_once('/')
        .and_then(|(_, db)| db.parse::<i64>().ok())
        .unwrap_or_else(|| panic!("TEST_REDIS_URL must name a db in 25..=31: {url}"));
    assert!(
        TESSERA_DBS.contains(&db),
        "TEST_REDIS_URL db {db} is outside Tessera's 25..=31 band; dbs 0..=24 belong to other projects"
    );
    url
}

pub fn sqs_endpoint() -> String {
    required("TEST_SQS_ENDPOINT_URL")
}

/// `<ts36>-<pid36>-<8hex>`: unique across concurrent runs and tests.
pub fn run_suffix() -> String {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis();
    let rand = uuid::Uuid::new_v4().simple().to_string();
    format!(
        "{}-{}-{}",
        base36(ms),
        base36(std::process::id() as u128),
        &rand[..8]
    )
}

fn base36(mut n: u128) -> String {
    let digits = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut out = Vec::new();
    loop {
        out.push(digits[(n % 36) as usize]);
        n /= 36;
        if n == 0 {
            break;
        }
    }
    out.reverse();
    String::from_utf8(out).unwrap()
}

pub async fn localstack_config() -> SdkConfig {
    aws_config::defaults(aws_config::BehaviorVersion::latest())
        .endpoint_url(sqs_endpoint())
        .region(aws_config::Region::new("us-east-1"))
        .credentials_provider(aws_sdk_sqs::config::Credentials::new(
            "test", "test", None, None, "static",
        ))
        .load()
        .await
}

pub struct Infra {
    pub redis: ConnectionManager,
    pub prefix: String,
    pub keys: Keys,
    pub sdk: SdkConfig,
    pub sqs: aws_sdk_sqs::Client,
    pub s3: aws_sdk_s3::Client,
    pub queue_url: String,
    /// The dead-letter queue the main queue redrives to, when created with one.
    pub dlq_url: Option<String>,
    pub bucket: Option<String>,
}

impl Infra {
    pub async fn new(with_bucket: bool) -> Self {
        Self::build(with_bucket, None).await
    }

    /// A queue shaped like production: a DLQ, a RedrivePolicy at
    /// `maxReceiveCount` = cap + 1, and the given default visibility.
    pub async fn with_dlq(visibility_seconds: i32) -> Self {
        Self::build(false, Some(visibility_seconds)).await
    }

    /// A queue shaped like production (DLQ + redrive, short visibility for
    /// fast redelivery) plus a claim-check bucket.
    pub async fn with_dlq_and_bucket(visibility_seconds: i32) -> Self {
        let mut infra = Self::build(false, Some(visibility_seconds)).await;
        let name = format!(
            "tessera-it-{}",
            &uuid::Uuid::new_v4().simple().to_string()[..12]
        );
        infra
            .s3
            .create_bucket()
            .bucket(&name)
            .send()
            .await
            .expect("create per-run bucket");
        infra.bucket = Some(name);
        infra
    }

    async fn build(with_bucket: bool, redrive_visibility: Option<i32>) -> Self {
        let redis = tessera::redis_client::connect(&redis_url())
            .await
            .expect("connect to test redis");
        let suffix = run_suffix();
        let prefix = format!("tessera-test-{suffix}:");
        let sdk = localstack_config().await;
        let sqs = aws_sdk_sqs::Client::new(&sdk);
        let s3 = aws_sdk_s3::Client::from_conf(
            aws_sdk_s3::config::Builder::from(&sdk)
                .force_path_style(true)
                .build(),
        );
        let mut create = sqs
            .create_queue()
            .queue_name(format!("tessera-it-{suffix}"));
        let mut dlq_url = None;
        if let Some(visibility) = redrive_visibility {
            let dlq = sqs
                .create_queue()
                .queue_name(format!("tessera-it-{suffix}-dlq"))
                .attributes(QueueAttributeName::MessageRetentionPeriod, "1209600")
                .send()
                .await
                .expect("create per-run dlq")
                .queue_url
                .expect("dlq url");
            let arn = sqs
                .get_queue_attributes()
                .queue_url(&dlq)
                .attribute_names(QueueAttributeName::QueueArn)
                .send()
                .await
                .expect("dlq arn")
                .attributes
                .and_then(|a| a.get(&QueueAttributeName::QueueArn).cloned())
                .expect("dlq arn attribute");
            let redrive = serde_json::json!({
                "deadLetterTargetArn": arn,
                "maxReceiveCount": SQS_MAX_RECEIVE_COUNT.to_string(),
            });
            create = create
                .attributes(QueueAttributeName::RedrivePolicy, redrive.to_string())
                .attributes(
                    QueueAttributeName::VisibilityTimeout,
                    visibility.to_string(),
                );
            dlq_url = Some(dlq);
        }
        let queue_url = create
            .send()
            .await
            .expect("create per-run queue")
            .queue_url
            .expect("queue url");
        let bucket = if with_bucket {
            let name = format!(
                "tessera-it-{}",
                &uuid::Uuid::new_v4().simple().to_string()[..12]
            );
            s3.create_bucket()
                .bucket(&name)
                .send()
                .await
                .expect("create per-run bucket");
            Some(name)
        } else {
            None
        };
        Self {
            redis,
            keys: Keys::with_prefix(&prefix),
            prefix,
            sdk,
            sqs,
            s3,
            queue_url,
            dlq_url,
            bucket,
        }
    }

    pub fn fabric(&self) -> SqsFabric {
        SqsFabric::new(&self.sdk, &self.queue_url)
    }

    pub fn store(&self) -> Option<ClaimCheckStore> {
        self.bucket
            .as_ref()
            .map(|b| ClaimCheckStore::new(&self.sdk, b, true))
    }

    pub fn inlet(&self, knobs: InletKnobs) -> SqsInlet {
        SqsInlet::new(
            self.redis.clone(),
            redis::Client::open(redis_url()).expect("open test redis"),
            self.keys.clone(),
            self.fabric(),
            self.store(),
            knobs,
        )
    }

    pub fn intake_config(&self, max_backlog: u64) -> IntakeConfig {
        IntakeConfig {
            port: 0,
            body_warn_bytes: 1_048_576,
            seen_ttl_seconds: 3600,
            max_backlog,
        }
    }

    pub fn mcp_router(
        &self,
        max_backlog: u64,
        steering: Option<SteeringDeps>,
    ) -> (axum::Router, CancellationToken) {
        let config = self.intake_config(max_backlog);
        let inlet = self.inlet(InletKnobs::from(&config));
        self.mcp_router_with_inlet(inlet, steering)
    }

    pub fn mcp_router_with_inlet(
        &self,
        inlet: SqsInlet,
        steering: Option<SteeringDeps>,
    ) -> (axum::Router, CancellationToken) {
        let auth = test_auth();
        let verifier = JwtVerifier::from_jwks_value(
            auth.issuer().to_owned(),
            vec![auth.audience().to_owned()],
            &auth.jwks_json(),
        )
        .expect("build test verifier");
        let shutdown = CancellationToken::new();
        let router = build_router(McpServerDeps {
            public_url: auth.origin().to_owned(),
            oauth_issuer_url: auth.issuer().to_owned(),
            allowed_origins: vec![auth.origin().to_owned()],
            verifier,
            owners: Owners::memory(),
            streams: Streams::memory(),
            inlet,
            inference: tessera::config::inference_admission(inference()),
            tasks: None,
            steering,
            readiness: Some(self.redis.clone()),
            shutdown: shutdown.clone(),
        });
        (router, shutdown)
    }

    pub async fn seen(&self, generation_id: &str) -> Option<String> {
        redis::cmd("GET")
            .arg(self.keys.seen(generation_id))
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    pub async fn ttl(&self, key: &str) -> i64 {
        redis::cmd("TTL")
            .arg(key)
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    /// The push's generation record: usage counters, pending steering, and
    /// settle status share one hash.
    pub async fn record(&self, generation_id: &str) -> HashMap<String, String> {
        redis::cmd("HGETALL")
            .arg(self.keys.generation_record(generation_id))
            .query_async(&mut self.redis.clone())
            .await
            .unwrap()
    }

    pub async fn record_status(&self, generation_id: &str) -> Option<String> {
        self.record(generation_id).await.remove("status")
    }

    /// Every body currently on the queue. Received messages stay invisible for
    /// the rest of the test, so each body is returned once.
    pub async fn queued_bodies(&self) -> Vec<String> {
        let mut bodies = Vec::new();
        loop {
            let out = self
                .sqs
                .receive_message()
                .queue_url(&self.queue_url)
                .max_number_of_messages(10)
                .visibility_timeout(300)
                .wait_time_seconds(1)
                .send()
                .await
                .expect("receive");
            let messages = out.messages.unwrap_or_default();
            if messages.is_empty() {
                return bodies;
            }
            bodies.extend(messages.into_iter().filter_map(|m| m.body));
        }
    }

    pub async fn object(&self, key: &str) -> Option<Vec<u8>> {
        let bucket = self.bucket.as_ref()?;
        match self.s3.get_object().bucket(bucket).key(key).send().await {
            Ok(out) => Some(out.body.collect().await.unwrap().into_bytes().to_vec()),
            Err(_) => None,
        }
    }

    pub async fn put_object(&self, key: &str, body: &[u8]) {
        let bucket = self.bucket.as_ref().expect("bucket");
        self.s3
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(body.to_vec()))
            .send()
            .await
            .unwrap();
    }

    pub async fn teardown(self) {
        let mut con = self.redis.clone();
        let mut cursor: u64 = 0;
        loop {
            let (next, keys): (u64, Vec<String>) = redis::cmd("SCAN")
                .arg(cursor)
                .arg("MATCH")
                .arg(format!("{}*", self.prefix))
                .arg("COUNT")
                .arg(500)
                .query_async(&mut con)
                .await
                .unwrap();
            if !keys.is_empty() {
                let _: i64 = redis::cmd("UNLINK")
                    .arg(&keys)
                    .query_async(&mut con)
                    .await
                    .unwrap();
            }
            if next == 0 {
                break;
            }
            cursor = next;
        }
        let _ = self
            .sqs
            .delete_queue()
            .queue_url(&self.queue_url)
            .send()
            .await;
        if let Some(dlq) = &self.dlq_url {
            let _ = self.sqs.delete_queue().queue_url(dlq).send().await;
        }
        if let Some(bucket) = &self.bucket {
            if let Ok(list) = self.s3.list_objects_v2().bucket(bucket).send().await {
                for object in list.contents.unwrap_or_default() {
                    if let Some(key) = object.key {
                        let _ = self.s3.delete_object().bucket(bucket).key(key).send().await;
                    }
                }
            }
            let _ = self.s3.delete_bucket().bucket(bucket).send().await;
        }
    }
}

pub fn inference() -> InferenceConfig {
    InferenceConfig {
        openrouter_api_key: Some("sk-or-test".into()),
        openrouter_base_url: None,
        isoquant_api_key: None,
        isoquant_base_url: tessera::config::DEFAULT_ISOQUANT_BASE_URL.to_owned(),
        isoquant_pricing: tessera::config::default_isoquant_pricing(),
        default_route: vec![InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017",
        )],
        effort_default: tessera::generation::Effort::High,
        effort_max: tessera::generation::Effort::Max,
        max_output_tokens: 3500,
        temperature: 0.9,
        timeout_ms: 60_000,
        idle_timeout_ms: 35_000,
        recursion_limit: Some(17),
        inline_compact_enabled: false,
        inline_compact_token_threshold: tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
        inline_compact_keep_messages: tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
        inline_compact_summary_target_tokens:
            tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
        inline_compact_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
        inline_compact_inference_routing: None,
    }
}
