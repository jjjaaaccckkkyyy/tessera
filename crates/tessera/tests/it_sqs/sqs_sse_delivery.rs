//! Live SQS + DynamoDB SSE delivery integration tests: unregistered stream
//! poison settlement and idempotent reply convergence on redelivery.
//! `cargo test --features it-sqs` (needs TEST_REDIS_URL + TEST_SQS_ENDPOINT_URL).

use crate::it_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use aws_sdk_dynamodb::Client as DynamoClient;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType,
};
use serde_json::{Map, Value, json};
use tessera::context::{ContextKey, ContextLoader, ContextStore, LoadedContext};
use tessera::drain::{AttemptError, DrainKnobs, DrainParts, Reply, Responder};
use tessera::envelope::{Envelope, InferenceRoute, validate_envelope};
use tessera::outlet::{CallbackBody, OutletEmitter, OutletRegistry, StreamKnobs};
use tessera_transport::{AllowedPushHosts, Http2BusConfig, Http2LiveBus, Streams};
use tokio_util::sync::CancellationToken;

struct TempOutletTable {
    db: DynamoClient,
    name: String,
    bus: Http2LiveBus,
}

impl TempOutletTable {
    async fn create(prefix: &str) -> (Streams, Self) {
        let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new("us-east-1"))
            .endpoint_url(it_support::sqs_endpoint())
            .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
                "test", "test", None, None, "it-sqs",
            ))
            .load()
            .await;
        let db = DynamoClient::new(&sdk);
        let name = format!("tessera-it-sse-{}", it_support::run_suffix());
        db.create_table()
            .table_name(&name)
            .billing_mode(BillingMode::PayPerRequest)
            .attribute_definitions(
                AttributeDefinition::builder()
                    .attribute_name("pk")
                    .attribute_type(ScalarAttributeType::S)
                    .build()
                    .unwrap(),
            )
            .attribute_definitions(
                AttributeDefinition::builder()
                    .attribute_name("sk")
                    .attribute_type(ScalarAttributeType::S)
                    .build()
                    .unwrap(),
            )
            .key_schema(
                KeySchemaElement::builder()
                    .attribute_name("pk")
                    .key_type(KeyType::Hash)
                    .build()
                    .unwrap(),
            )
            .key_schema(
                KeySchemaElement::builder()
                    .attribute_name("sk")
                    .key_type(KeyType::Range)
                    .build()
                    .unwrap(),
            )
            .send()
            .await
            .unwrap();
        let bus_config =
            Http2BusConfig::new("it-sqs-live-push-secret", AllowedPushHosts::loopback()).unwrap();
        let (streams, bus) =
            Streams::dynamodb_with_http2(db.clone(), &name, prefix, bus_config).unwrap();
        (streams, Self { db, name, bus })
    }

    async fn teardown(self) {
        self.bus.shutdown();
        let _ = self.db.delete_table().table_name(self.name).send().await;
    }
}

fn validate(wire: &Value) -> Result<Envelope, String> {
    validate_envelope(wire, &[InferenceRoute::openrouter("a/b")])
}

fn sse_registry(
    streams: Streams,
    attempts: u32,
    timeout_ms: u64,
    backoff_ms: u64,
) -> OutletRegistry {
    OutletRegistry::with_sse(
        StreamKnobs {
            report_plan_enabled: true,
            attempts,
            attempt_timeout: Duration::from_millis(timeout_ms),
            backoff_base: Duration::from_millis(backoff_ms),
            ..StreamKnobs::default()
        },
        streams,
    )
}

struct DivergentResponder {
    calls: AtomicU32,
}

impl Responder for DivergentResponder {
    async fn respond(
        &self,
        _envelope: &Envelope,
        _context: LoadedContext,
        _emitter: OutletEmitter,
        _delivery_count: Option<u32>,
        _cancel: CancellationToken,
    ) -> Result<Reply, AttemptError> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        Ok(Reply::text(format!("generated attempt {n}")))
    }
}

#[tokio::test]
async fn unregistered_sse_stream_is_poisoned_without_invoking_responder() {
    let infra = it_support::Infra::with_dlq(2).await;
    let (streams, table) = TempOutletTable::create(&infra.prefix).await;
    let context = ContextStore::memory(infra.keys.clone(), 2_592_000);
    let context_loader: Arc<dyn ContextLoader> = Arc::new(context.clone());

    let missing_msg = format!("sse-fail-{}", it_support::run_suffix());
    let wire_fail = json!({
        "v": 1,
        "userId": "agent-it",
        "interfaceId": "web",
        "outlet": {"service": "sse", "target": {"outletId": "unregistered-outlet"}},
        "prompt": "hello",
        "generationId": missing_msg,
        "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    });
    infra.send_envelope(&wire_fail).await;

    let responder_fail = Arc::new(DivergentResponder {
        calls: AtomicU32::new(0),
    });
    let drain_fail = tessera::drain::start(
        DrainParts {
            context: context.clone(),
            context_loader,
            redis: infra.redis.clone(),
            keys: infra.keys.clone(),
            fabric: infra.fabric(),
            outlet_registry: Arc::new(sse_registry(streams, 1, 1_000, 10)),
            responder: Arc::clone(&responder_fail),
            default_route: it_support::inference().default_route,
            store: None,
            usage: None,
            durable_usage: None,
            compactor: None,
        },
        it_support::loopback::fast_knobs(),
    );
    infra.wait_queue_empty(Duration::from_secs(15)).await;
    assert_eq!(responder_fail.calls.load(Ordering::SeqCst), 0);
    let key = ContextKey::new("agent-it", tessera::envelope::DEFAULT_SESSION_ID);
    assert!(
        context
            .load(&key)
            .await
            .unwrap()
            .context
            .messages
            .is_empty()
    );
    let record = infra.record(&missing_msg).await;
    assert_eq!(record.get("status").map(String::as_str), Some("settled"));
    assert_eq!(record.get("verdict").map(String::as_str), Some("failed"));
    assert!(!record.contains_key("terminalBodyJson"));
    assert!(drain_fail.shutdown().await);
    table.teardown().await;
    infra.teardown().await;
}

#[tokio::test]
async fn retried_settlement_uses_the_original_stored_reply() {
    let infra = it_support::Infra::with_dlq(2).await;
    let (streams, table) = TempOutletTable::create(&infra.prefix).await;
    let context = ContextStore::memory(infra.keys.clone(), 2_592_000);
    let context_loader: Arc<dyn ContextLoader> = Arc::new(context.clone());
    let outlet_id = streams.register("agent-it", "sub-it", "it").await.unwrap();
    let retry_msg = format!("sse-retry-{}", it_support::run_suffix());
    let wire_retry = json!({
        "v": 1,
        "userId": "agent-it",
        "interfaceId": "web",
        "outlet": {"service": "sse", "target": {"outletId": outlet_id}},
        "prompt": "second push",
        "generationId": retry_msg,
        "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
    });
    let env_retry = validate(&wire_retry).unwrap();
    let original = CallbackBody::delivered(&env_retry, "original stored reply".into(), Map::new());
    streams
        .publish(
            &outlet_id,
            "agent-it",
            &retry_msg,
            "reply",
            &serde_json::to_value(&original).unwrap(),
        )
        .await
        .unwrap();

    infra.send_envelope(&wire_retry).await;
    let drain_retry = tessera::drain::start(
        DrainParts {
            context: context.clone(),
            context_loader,
            redis: infra.redis.clone(),
            keys: infra.keys.clone(),
            fabric: infra.fabric(),
            outlet_registry: Arc::new(sse_registry(streams, 2, 1_000, 10)),
            responder: DivergentResponder {
                calls: AtomicU32::new(0),
            },
            default_route: it_support::inference().default_route,
            store: None,
            usage: None,
            durable_usage: None,
            compactor: None,
        },
        DrainKnobs {
            loops: 1,
            concurrency: 1,
            ..it_support::loopback::fast_knobs()
        },
    );
    infra.wait_queue_empty(Duration::from_secs(15)).await;
    assert_eq!(
        infra.record_status(&retry_msg).await.as_deref(),
        Some("settled")
    );
    let key = ContextKey::new("agent-it", tessera::envelope::DEFAULT_SESSION_ID);
    let loaded = context.load(&key).await.unwrap();
    assert_eq!(loaded.context.messages.len(), 2);
    assert_eq!(loaded.context.messages[1].text, "original stored reply");

    assert!(drain_retry.shutdown().await);
    table.teardown().await;
    infra.teardown().await;
}
