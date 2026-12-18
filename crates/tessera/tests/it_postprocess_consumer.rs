//! The postprocess consumer against real Redis and LocalStack: the loopback
//! sink routes admit and reject deliveries, the consumer compacts an
//! over-cap conversation through the mock into the sink, sink failure
//! leaves for redelivery, and the publisher round-trips inline and
//! claim-check jobs with `replyTo` redacted.
//! `cargo test --features it-sqs` (needs TEST_REDIS_URL + TEST_SQS_ENDPOINT_URL).

#![cfg(feature = "it-sqs")]

mod it_support;
mod support;

use std::collections::HashMap;

use it_support::Infra;
use serde_json::{Map, Value, json};
use tessera::claim_check::ClaimCheckStore;
use tessera::context::{CONTEXT_IDLE_TTL_SECONDS, ContextStore};
use tessera::envelope::{Envelope, InferenceRoute, validate_envelope};
use tessera::generation::{Effort, GenerationConfig, Generator, OpenRouterConfig};
use tessera::postprocess::consumer::{Consumer, ProcessVerdict};
use tessera::postprocess::{
    CompactionGateConfig, LoopbackSink, PostprocessPublisher, SummarySink, build_summary_delivery,
    encode_job, mint_job, parse_claim_pointer, parse_postprocess_job,
};
use tessera::sqs::SqsFabric;

const SINK_SECRET: &str = "it-sink-secret";
const AGENT: &str = "agent-pp";
const INTERFACE: &str = "web";

fn wire(model: &str, message_id: &str) -> Value {
    json!({
        "v": 1, "agentId": AGENT, "agentName": "Pp", "interfaceId": INTERFACE,
        "messageText": "fold the context", "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inference": [{"service": "openrouter", "model": model}],
    })
}

fn envelope(model: &str, message_id: &str) -> Envelope {
    validate_envelope(
        &wire(model, message_id),
        &[InferenceRoute::openrouter(model)],
    )
    .expect("the test wire validates")
}

fn delivered(envelope: &Envelope, reply: &str) -> tessera::outlet::CallbackBody {
    tessera::outlet::CallbackBody::delivered(envelope, reply.into(), Map::new())
}

fn generation_config() -> GenerationConfig {
    GenerationConfig {
        effort_default: Effort::Low,
        effort_max: Effort::Max,
        max_output_tokens: 4096,
        temperature: 0.9,
        timeout_ms: 20_000,
        idle_timeout_ms: 10_000,
        total_ceiling_ms: 50_000,
        recursion_limit: None,
        compaction_enabled: false,
        compaction_token_threshold: tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
        compaction_keep_messages: tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
        compaction_summary_target_tokens:
            tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
        compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
        compaction_inference_routing: None,
        has_openrouter_key: true,
        has_isoquant_key: false,
    }
}

async fn served_sink() -> (LoopbackSink, String) {
    let sink = LoopbackSink::new(SINK_SECRET);
    let served = sink.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        axum::serve(listener, served.router::<()>()).await.unwrap();
    });
    (sink, url)
}

async fn seed_over_cap(store: &ContextStore) {
    for i in 0..110 {
        store
            .append_delivered(AGENT, INTERFACE, &format!("human {i}"), &format!("ai {i}"))
            .await
            .expect("seeding appends");
    }
}

fn consumer(
    store: ContextStore,
    generator: Generator,
    sink: SummarySink,
) -> Consumer<ContextStore> {
    Consumer {
        store,
        generator,
        generation: generation_config(),
        gate: CompactionGateConfig::default(),
        sink,
        default_route: tessera::envelope::openrouter_only("mock/compact"),
        visibility_seconds: 300,
        prompt_name: "tessera-bundled-compaction".into(),
        claim_store: None,
    }
}

#[tokio::test]
async fn the_sink_round_trips_a_signed_delivery_and_refuses_the_rest() {
    let (sink_state, base) = served_sink().await;
    let sink = SummarySink::new(&format!("{base}/postprocess"), SINK_SECRET);
    let envelope = envelope("mock/compact", "m-sink-1");
    let body = delivered(&envelope, "folded");
    let job = mint_job(&envelope, &body, 1_700_000_000_000);
    let queued = encode_job(&job, "claim-sink-1").expect("a small job rides inline");
    let inline = match queued {
        tessera::postprocess::QueuedJob::Inline(inline) => inline,
        other => panic!("expected an inline job, got {other:?}"),
    };
    let parsed = parse_postprocess_job(&inline).expect("the queued body parses");
    assert_eq!(parsed.version, 1);
    assert!(
        parsed.envelope.get("replyTo").is_none(),
        "the minted job carries no callback secret"
    );
    let delivery = build_summary_delivery(
        AGENT,
        INTERFACE,
        "m-sink-1",
        "",
        &tessera::postprocess::CompactionSplit {
            anchor_index: 0,
            evicted: vec![],
            kept: vec![tessera::context::ContextMessage {
                role: tessera::context::ContextRole::Ai,
                text: "bridges".into(),
            }],
        },
        "the folded story",
        tessera::outlet::Outcome::Delivered,
        1_700_000_000_001,
        None,
        None,
    );
    sink.deliver(&delivery)
        .await
        .expect("a signed delivery lands");
    let stored = sink_state
        .get(AGENT, INTERFACE)
        .await
        .expect("the delivery is stored");
    assert!(!stored.summary.is_empty(), "the summary survives the sink");

    let http = reqwest::Client::new();
    let forged = http
        .post(format!("{base}/postprocess"))
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(forged.status(), 403, "an unsigned delivery is refused");
    let listed: Value = http
        .get(format!("{base}/conversations"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        listed,
        json!([{"agentId": AGENT, "interfaceId": INTERFACE, "messageCount": 1}])
    );
}

#[tokio::test]
async fn the_consumer_compacts_an_over_cap_conversation_into_the_sink() {
    let mock = support::mock_openai::start().await;
    let infra = Infra::new(false).await;
    let (sink_state, base) = served_sink().await;
    let store = ContextStore::new(
        infra.redis.clone(),
        infra.keys.clone(),
        CONTEXT_IDLE_TTL_SECONDS,
    );
    seed_over_cap(&store).await;
    let generator = Generator::openrouter(
        OpenRouterConfig::new("sk-or-test").with_base_url(mock.base_url.clone()),
    );
    let sink = SummarySink::new(&format!("{base}/postprocess"), SINK_SECRET);
    let worker = consumer(store.clone(), generator, sink);

    let envelope = envelope("mock/compact", "m-pp-1");
    let body = delivered(&envelope, "fold me");
    let job = mint_job(&envelope, &body, 1_700_000_000_000);
    let inline = match encode_job(&job, "claim-pp-1").expect("inline") {
        tessera::postprocess::QueuedJob::Inline(inline) => inline,
        other => panic!("expected an inline job, got {other:?}"),
    };
    let (verdict, claim) = worker.process_body(&inline).await;
    assert_eq!(verdict, ProcessVerdict::Delete, "a sunk delivery deletes");
    assert!(claim.is_none(), "inline jobs carry no claim to release");
    let stored = sink_state
        .get(AGENT, INTERFACE)
        .await
        .expect("the summary delivery landed");
    assert!(
        stored.summary.contains("bridges"),
        "the mock summary survives: {}",
        stored.summary
    );
    let trimmed = store.load(AGENT, INTERFACE).await.expect("the store loads");
    assert!(
        trimmed.messages.len() < 220,
        "the rewrite trimmed the store, kept {}",
        trimmed.messages.len()
    );
}

#[tokio::test]
async fn a_dead_sink_leaves_the_job_for_redelivery() {
    let mock = support::mock_openai::start().await;
    let infra = Infra::new(false).await;
    let store = ContextStore::new(
        infra.redis.clone(),
        infra.keys.clone(),
        CONTEXT_IDLE_TTL_SECONDS,
    );
    seed_over_cap(&store).await;
    let generator = Generator::openrouter(
        OpenRouterConfig::new("sk-or-test").with_base_url(mock.base_url.clone()),
    );
    let sink = SummarySink::new("http://127.0.0.1:9/postprocess", SINK_SECRET);
    let worker = consumer(store, generator, sink);

    let envelope = envelope("mock/compact", "m-pp-2");
    let body = delivered(&envelope, "fold me");
    let job = mint_job(&envelope, &body, 1_700_000_000_000);
    let inline = match encode_job(&job, "claim-pp-2").expect("inline") {
        tessera::postprocess::QueuedJob::Inline(inline) => inline,
        other => panic!("expected an inline job, got {other:?}"),
    };
    let (verdict, _) = worker.process_body(&inline).await;
    assert_eq!(
        verdict,
        ProcessVerdict::Leave,
        "an undelivered summary retries"
    );
}

#[tokio::test]
async fn an_under_cap_conversation_deletes_without_generation() {
    let mock = support::mock_openai::start().await;
    let infra = Infra::new(false).await;
    let store = ContextStore::new(
        infra.redis.clone(),
        infra.keys.clone(),
        CONTEXT_IDLE_TTL_SECONDS,
    );
    let generator = Generator::openrouter(
        OpenRouterConfig::new("sk-or-test").with_base_url(mock.base_url.clone()),
    );
    let (_, base) = served_sink().await;
    let sink = SummarySink::new(&format!("{base}/postprocess"), SINK_SECRET);
    let worker = consumer(store, generator, sink);

    let envelope = envelope("mock/compact", "m-pp-3");
    let body = delivered(&envelope, "nothing owed");
    let job = mint_job(&envelope, &body, 1_700_000_000_000);
    let inline = match encode_job(&job, "claim-pp-3").expect("inline") {
        tessera::postprocess::QueuedJob::Inline(inline) => inline,
        other => panic!("expected an inline job, got {other:?}"),
    };
    let (verdict, _) = worker.process_body(&inline).await;
    assert_eq!(verdict, ProcessVerdict::Delete, "a skip is durable");
    assert!(
        mock.recorded.bodies().await.is_empty(),
        "no generation fires under cap"
    );
}

#[tokio::test]
async fn the_publisher_round_trips_inline_and_never_panics_broken() {
    let infra = Infra::new(false).await;
    let sdk = it_support::localstack_config().await;
    let fabric = SqsFabric::new(&sdk, &infra.queue_url);
    let publisher = PostprocessPublisher::new(fabric, None);
    let envelope = envelope("mock/compact", "m-pp-4");
    let body = delivered(&envelope, "round trip");
    publisher.publish(&envelope, &body).await;

    let received = infra
        .sqs
        .receive_message()
        .queue_url(&infra.queue_url)
        .max_number_of_messages(1)
        .wait_time_seconds(5)
        .send()
        .await
        .expect("LocalStack receives");
    let messages = received.messages();
    assert_eq!(messages.len(), 1, "one job lands on the queue");
    let queued = messages[0].body().expect("a body rides along");
    let parsed = parse_postprocess_job(queued).expect("the queued body parses");
    assert_eq!(parsed.outcome.message_id, "m-pp-4");

    let broken = PostprocessPublisher::new(
        SqsFabric::new(&sdk, "http://127.0.0.1:9/no-such-queue"),
        None,
    );
    broken.publish(&envelope, &body).await;
}

#[tokio::test]
async fn the_publisher_lifts_oversize_jobs_to_the_claim_check_bucket() {
    let infra = Infra::new(true).await;
    let sdk = it_support::localstack_config().await;
    let bucket = infra
        .bucket
        .clone()
        .expect("Infra::new(true) makes a bucket");
    let store = ClaimCheckStore::new(&sdk, &bucket, true);
    let fabric = SqsFabric::new(&sdk, &infra.queue_url);
    let publisher = PostprocessPublisher::new(fabric, Some(store));

    let envelope = envelope("mock/compact", "m-pp-5");
    let big_reply = "x".repeat(1_200_000);
    let body = delivered(&envelope, &big_reply);
    let job = mint_job(&envelope, &body, 1_700_000_000_000);
    match encode_job(&job, "claim-pp-5").expect("under the claim cap") {
        tessera::postprocess::QueuedJob::ClaimCheck { .. } => {}
        other => panic!("expected a claim-check lift, got {other:?}"),
    }
    publisher.publish(&envelope, &body).await;

    let received = infra
        .sqs
        .receive_message()
        .queue_url(&infra.queue_url)
        .max_number_of_messages(1)
        .wait_time_seconds(5)
        .send()
        .await
        .expect("LocalStack receives");
    let messages = received.messages();
    assert_eq!(messages.len(), 1, "the pointer lands on the queue");
    let pointer = parse_claim_pointer(messages[0].body().expect("a pointer body"))
        .expect("the pointer parses");
    assert_eq!(pointer.message_id, "m-pp-5");
    assert_eq!(pointer.agent_id, AGENT);
    let fetched: HashMap<String, Value> = {
        let object = infra
            .s3
            .get_object()
            .bucket(&bucket)
            .key(&pointer.key)
            .send()
            .await
            .expect("the job object lands in the bucket");
        let bytes = object
            .body
            .collect()
            .await
            .expect("a body streams")
            .into_bytes();
        serde_json::from_slice(&bytes).expect("the lifted job parses")
    };
    assert_eq!(fetched["version"], json!(1));
    assert!(
        !fetched.contains_key("replyTo"),
        "the lifted job stays redacted"
    );
}
