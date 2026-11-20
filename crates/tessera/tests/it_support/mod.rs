//! Real Redis + LocalStack for the service-backed tiers. Each harness owns a
//! unique Redis key prefix and uniquely named SQS queue / S3 bucket, so runs
//! can overlap on the shared servers; nothing here flushes a db or purges a
//! queue. Leftovers from a crashed run are inert and carry a `tessera-it-`
//! (queue, bucket) or `tessera-test-` (key) prefix.

#![allow(dead_code)]

use std::time::{SystemTime, UNIX_EPOCH};

use aws_config::SdkConfig;
use aws_sdk_s3::primitives::ByteStream;
use redis::aio::ConnectionManager;
use tessera::claim_check::ClaimCheckStore;
use tessera::config::{InferenceConfig, IntakeConfig, IntakeKey};
use tessera::envelope::InferenceRoute;
use tessera::intake::{Door, InletKnobs, SqsInlet};
use tessera::keys::Keys;
use tessera::sqs::SqsFabric;

pub const KEY: &str = "it-producer-key-01";
pub const TESSERA_DBS: std::ops::RangeInclusive<i64> = 25..=31;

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
    pub bucket: Option<String>,
}

impl Infra {
    pub async fn new(with_bucket: bool) -> Self {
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
        let queue_url = sqs
            .create_queue()
            .queue_name(format!("tessera-it-{suffix}"))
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
            self.keys.clone(),
            self.fabric(),
            self.store(),
            knobs,
        )
    }

    pub fn intake_config(&self, max_backlog: u64) -> IntakeConfig {
        IntakeConfig {
            port: 0,
            keys: vec![IntakeKey {
                name: "it".into(),
                key: KEY.into(),
                actor: false,
            }],
            body_warn_bytes: 1_048_576,
            seen_ttl_seconds: 3600,
            max_backlog,
        }
    }

    pub fn door(&self, max_backlog: u64) -> Door<SqsInlet> {
        let config = self.intake_config(max_backlog);
        let inlet = self.inlet(InletKnobs::from(&config));
        Door::new(config, inference(), inlet)
    }

    pub async fn seen(&self, message_id: &str) -> Option<String> {
        redis::cmd("GET")
            .arg(self.keys.seen(message_id))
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
        default_route: vec![InferenceRoute::openrouter(
            "deepseek/deepseek-v4.1-flash-1017",
        )],
    }
}
