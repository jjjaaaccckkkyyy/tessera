//! Registered SSE Outlet delivery: schema validation for `outletId`,
//! streaming-only plan and terminal reply delivery via `tessera_transport::Streams`,
//! timeout/retry enforcement, idempotent reply convergence without divergence on
//! redelivery, and preserved local callback behavior.

mod support;

use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};
use support::outlet_receiver::OutletReceiver;
use tessera::envelope::{
    Envelope, InferenceRoute, OUTLET_ID_MAX, PlanEvent, PlanSource, ReplyTo, validate_envelope,
};
use tessera::generation::plan::{PlanHook, PlanReporter, RoundCall, ToolRound};
use tessera::outlet::{
    CallbackBody, LegacyOutletError as OutletError, Outcome, Outlet, OutletConfig,
};
use tessera_transport::Streams;
use tokio::net::TcpListener;

const CALLBACK_SECRET: &str = "local-callback-secret-0123456789";

fn envelope_wire(outlet_id: Option<&str>, reply_to: Option<&ReplyTo>) -> Value {
    let mut wire = json!({
        "v": 1,
        "agentId": "agent-sse",
        "interfaceId": "web",
        "messageText": "hello",
        "messageId": "m-sse-1",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z"
    });
    if let Some(id) = outlet_id {
        wire["outletId"] = json!(id);
    }
    if let Some(rt) = reply_to {
        wire["replyTo"] = json!({"url": rt.url, "secret": rt.secret});
    }
    wire
}

fn validate(wire: &Value) -> Result<Envelope, String> {
    validate_envelope(wire, &[InferenceRoute::openrouter("a/b")])
}

fn streaming_config(
    callback_url: &str,
    attempts: u32,
    timeout_ms: u64,
    backoff_ms: u64,
) -> OutletConfig {
    OutletConfig {
        callback_url: callback_url.to_owned(),
        callback_secret: if callback_url.is_empty() {
            String::new()
        } else {
            CALLBACK_SECRET.to_owned()
        },
        attempts,
        attempt_timeout: Duration::from_millis(timeout_ms),
        backoff_base: Duration::from_millis(backoff_ms),
        report_plan_enabled: true,
    }
}

async fn wait_for_events(
    streams: &Streams,
    outlet_id: &str,
    expected: usize,
    within: Duration,
) -> Vec<tessera_transport::Event> {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        let events = streams.read(outlet_id, "0-0").await.unwrap();
        if events.len() >= expected {
            return events;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expected} stream events, got {}",
            events.len()
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

#[test]
fn envelope_outlet_id_is_optional_nonempty_and_bounded() {
    let absent = validate(&envelope_wire(None, None)).unwrap();
    assert_eq!(absent.outlet_id(), None);

    let present = validate(&envelope_wire(Some("outlet-123"), None)).unwrap();
    assert_eq!(present.outlet_id(), Some("outlet-123"));

    let max_id = "o".repeat(OUTLET_ID_MAX);
    let at_bound = validate(&envelope_wire(Some(&max_id), None)).unwrap();
    assert_eq!(at_bound.outlet_id(), Some(max_id.as_str()));

    let over_bound = "o".repeat(OUTLET_ID_MAX + 1);
    let err = validate(&envelope_wire(Some(&over_bound), None)).unwrap_err();
    assert!(err.contains("outletId"), "{err}");

    for invalid in ["", "   ", "\t\n"] {
        let err = validate(&envelope_wire(Some(invalid), None)).unwrap_err();
        assert!(err.contains("outletId"), "for {invalid:?}: {err}");
    }

    let mut non_string = envelope_wire(None, None);
    non_string["outletId"] = json!(42);
    let err = validate(&non_string).unwrap_err();
    assert!(err.contains("outletId"), "{err}");
}

#[tokio::test]
async fn streaming_outlet_sends_plans_and_reply_without_ever_calling_http_callback() {
    let receiver = OutletReceiver::start(CALLBACK_SECRET).await;
    let streams = Streams::memory();
    let outlet_id = streams
        .register("agent-sse", "user-1", "client-1")
        .await
        .unwrap();

    let reply_to = ReplyTo {
        url: receiver.url(),
        secret: CALLBACK_SECRET.to_owned(),
    };
    let env = validate(&envelope_wire(Some(&outlet_id), Some(&reply_to))).unwrap();
    let outlet = Outlet::streaming(
        streaming_config(&receiver.url(), 3, 1_000, 10),
        streams.clone(),
    );
    assert!(outlet.is_streaming());

    let reporter = PlanReporter::new(
        outlet.clone(),
        true,
        env.report_plan(),
        env.agent_id(),
        env.interface_id(),
        env.message_id(),
        "attempt-1",
        env.reply_to(),
    )
    .with_outlet_id(env.outlet_id());

    let args = json!({"description": "indexing workspace", "estimatedTurns": 4});
    let calls = [RoundCall {
        name: "register_task",
        arguments: Some(&args),
    }];
    reporter.on_tool_round(&ToolRound {
        iteration: 1,
        calls: &calls,
        blocked: false,
        registered: true,
        registered_now: true,
        mcp_only: false,
    });

    wait_for_events(&streams, &outlet_id, 1, Duration::from_secs(2)).await;

    let body = CallbackBody::delivered(&env, "final sse reply".into(), Map::new());
    let canonical = outlet
        .deliver(&body, env.outlet_id(), env.reply_to().as_ref())
        .await
        .unwrap();
    assert_eq!(canonical, body);

    let events = streams.read(&outlet_id, "0-0").await.unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].kind, "plan");
    assert_eq!(events[0].payload["text"], json!("indexing workspace"));
    assert_eq!(events[0].payload["messageId"], json!("m-sse-1"));
    assert_eq!(events[1].kind, "reply");
    assert_eq!(events[1].payload["outcome"], json!("delivered"));
    assert_eq!(events[1].payload["replyText"], json!("final sse reply"));

    let http_callbacks = receiver.settle_quietly(Duration::from_millis(150)).await;
    assert!(
        http_callbacks.is_empty(),
        "streaming outlet must never issue HTTP callbacks: {http_callbacks:?}"
    );
}

#[tokio::test]
async fn streaming_outlet_requires_outlet_id_for_replies_and_plans() {
    let receiver = OutletReceiver::start(CALLBACK_SECRET).await;
    let streams = Streams::memory();
    let outlet = Outlet::streaming(streaming_config(&receiver.url(), 2, 500, 10), streams);
    let reply_to = ReplyTo {
        url: receiver.url(),
        secret: CALLBACK_SECRET.to_owned(),
    };
    let env = validate(&envelope_wire(None, Some(&reply_to))).unwrap();
    let body = CallbackBody::delivered(&env, "no id".into(), Map::new());

    assert!(matches!(
        outlet.deliver(&body, None, Some(&reply_to)).await,
        Err(OutletError::MissingOutletId)
    ));
    assert!(matches!(
        outlet.deliver(&body, Some("   "), Some(&reply_to)).await,
        Err(OutletError::MissingOutletId)
    ));
    assert!(matches!(
        outlet.post(&body, Some(&reply_to)).await,
        Err(OutletError::MissingOutletId)
    ));

    let plan = PlanEvent::new(
        "agent-sse",
        "web",
        "m-sse-1",
        "attempt-1",
        1,
        "2026-11-20T00:00:00.000Z",
        "working on it".into(),
        vec![PlanSource::RegisterTask],
    )
    .unwrap();
    outlet.submit_plan(&plan, Some(&reply_to));
    outlet.submit_plan_to(&plan, None, Some(&reply_to));

    let http_callbacks = receiver.settle_quietly(Duration::from_millis(150)).await;
    assert!(http_callbacks.is_empty());
}

#[tokio::test]
async fn streaming_outlet_refuses_unknown_or_cross_agent_stream_without_retry() {
    let streams = Streams::memory();
    let other_agents_outlet = streams
        .register("agent-other", "user-1", "client-1")
        .await
        .unwrap();
    let outlet = Outlet::streaming(streaming_config("", 3, 1_000, 250), streams);
    let env = validate(&envelope_wire(Some(&other_agents_outlet), None)).unwrap();
    let body = CallbackBody::delivered(&env, "hi".into(), Map::new());

    let started = Instant::now();
    let err = outlet
        .deliver(&body, Some("does-not-exist"), None)
        .await
        .unwrap_err();
    assert!(
        matches!(err, OutletError::StreamRefused { attempts: 1, .. }),
        "{err:?}"
    );
    assert!(started.elapsed() < Duration::from_millis(200));

    let err = outlet
        .deliver(&body, Some(&other_agents_outlet), None)
        .await
        .unwrap_err();
    assert!(
        matches!(err, OutletError::StreamRefused { attempts: 1, .. }),
        "{err:?}"
    );
}

#[tokio::test]
async fn streaming_outlet_retried_deliver_converges_on_original_stored_reply() {
    let streams = Streams::memory();
    let outlet_id = streams
        .register("agent-sse", "user-1", "client-1")
        .await
        .unwrap();
    let outlet = Outlet::streaming(streaming_config("", 3, 1_000, 10), streams.clone());
    let env = validate(&envelope_wire(Some(&outlet_id), None)).unwrap();

    let mut original_extra = Map::new();
    original_extra.insert("toolTurns".into(), json!(2));
    let original = CallbackBody::delivered(&env, "first stored answer".into(), original_extra);
    let first = outlet
        .deliver(&original, Some(&outlet_id), None)
        .await
        .unwrap();
    assert_eq!(first, original);

    // Redelivery produces a divergent reply (and even a different extra/outcome).
    let mut divergent_extra = Map::new();
    divergent_extra.insert("toolTurns".into(), json!(7));
    let divergent =
        CallbackBody::delivered(&env, "second divergent answer".into(), divergent_extra);
    let second = outlet
        .deliver(&divergent, Some(&outlet_id), None)
        .await
        .unwrap();
    assert_eq!(second, original);
    assert_eq!(second.outcome, Outcome::Delivered);
    assert_eq!(second.reply_text.as_deref(), Some("first stored answer"));

    let events = streams.read(&outlet_id, "0-0").await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, "reply");
    assert_eq!(events[0].payload["replyText"], json!("first stored answer"));
}

#[tokio::test]
async fn streaming_outlet_recovers_original_reply_across_read_pages() {
    let streams = Streams::memory();
    let outlet_id = streams
        .register("agent-sse", "user-1", "client-1")
        .await
        .unwrap();
    let outlet = Outlet::streaming(streaming_config("", 2, 1_000, 10), streams.clone());
    let env = validate(&envelope_wire(Some(&outlet_id), None)).unwrap();

    for i in 1..=105 {
        streams
            .publish(
                &outlet_id,
                "agent-sse",
                "m-sse-1",
                "plan",
                &json!({"iteration": i, "text": format!("step {i}")}),
            )
            .await
            .unwrap();
    }

    let original = CallbackBody::delivered(&env, "answer past page 1".into(), Map::new());
    let first = outlet
        .deliver(&original, Some(&outlet_id), None)
        .await
        .unwrap();
    assert_eq!(first, original);

    let divergent = CallbackBody::delivered(&env, "divergent answer".into(), Map::new());
    let second = outlet
        .deliver(&divergent, Some(&outlet_id), None)
        .await
        .unwrap();
    assert_eq!(second, original);
}

#[tokio::test]
async fn streaming_outlet_enforces_attempt_timeout_and_retry_backoff() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept_task = tokio::spawn(async move {
        let mut sockets = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            // Keep accepted sockets open without answering so the attempt timeout fires.
            sockets.push(socket);
        }
    });

    let client = redis::Client::open(format!("redis://127.0.0.1:{}/0", addr.port())).unwrap();
    let manager = client
        .get_connection_manager_lazy(
            redis::aio::ConnectionManagerConfig::new()
                .set_number_of_retries(0)
                .set_connection_timeout(Some(Duration::from_secs(5))),
        )
        .unwrap();
    let streams = Streams::redis(manager, "test:");
    let outlet = Outlet::streaming(streaming_config("", 2, 120, 80), streams);
    let env = validate(&envelope_wire(Some("outlet-hang"), None)).unwrap();
    let body = CallbackBody::delivered(&env, "hello".into(), Map::new());

    let started = Instant::now();
    let err = outlet
        .deliver(&body, Some("outlet-hang"), None)
        .await
        .unwrap_err();
    let elapsed = started.elapsed();

    assert!(
        matches!(err, OutletError::Exhausted { attempts: 2, .. }),
        "{err:?}"
    );
    // Two 120ms timeouts plus 80ms backoff = 320ms minimum.
    assert!(elapsed >= Duration::from_millis(280), "{elapsed:?}");
    assert!(elapsed < Duration::from_secs(3), "{elapsed:?}");

    accept_task.abort();
}

#[tokio::test]
async fn callback_outlet_continues_working_for_callback_paths() {
    let receiver = OutletReceiver::start(CALLBACK_SECRET).await;
    let outlet = Outlet::new(streaming_config(&receiver.url(), 2, 1_000, 10));
    assert!(!outlet.is_streaming());

    let env = validate(&envelope_wire(Some("ignored-in-callback-mode"), None)).unwrap();
    let reporter = PlanReporter::new(
        outlet.clone(),
        true,
        env.report_plan(),
        env.agent_id(),
        env.interface_id(),
        env.message_id(),
        "attempt-1",
        env.reply_to(),
    )
    .with_outlet_id(env.outlet_id());

    let args = json!({"description": "local plan", "estimatedTurns": 4});
    let calls = [RoundCall {
        name: "register_task",
        arguments: Some(&args),
    }];
    reporter.on_tool_round(&ToolRound {
        iteration: 1,
        calls: &calls,
        blocked: false,
        registered: true,
        registered_now: true,
        mcp_only: false,
    });

    let body = CallbackBody::delivered(&env, "local reply".into(), Map::new());
    let canonical = outlet
        .deliver(&body, env.outlet_id(), env.reply_to().as_ref())
        .await
        .unwrap();
    assert_eq!(canonical, body);

    let got = receiver.wait_for(2, Duration::from_secs(2)).await;
    assert!(got.iter().all(|c| c.verified));
    assert!(
        got.iter()
            .any(|c| c.body["event"] == json!("working-lines"))
    );
    assert!(
        got.iter()
            .any(|c| c.body["replyText"] == json!("local reply"))
    );
}

#[cfg(feature = "it-sqs")]
#[path = "it_support/mod.rs"]
mod it_support;

#[cfg(feature = "it-sqs")]
mod it_sqs {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU32, Ordering};
    use tessera::context::ContextStore;
    use tessera::drain::{AttemptError, DrainKnobs, DrainParts, Reply, Responder};
    use tokio_util::sync::CancellationToken;

    struct DivergentResponder {
        calls: AtomicU32,
    }

    impl Responder for DivergentResponder {
        async fn respond(
            &self,
            _envelope: &Envelope,
            _delivery_count: Option<u32>,
            _cancel: CancellationToken,
        ) -> Result<Reply, AttemptError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(Reply::text(format!("generated attempt {n}")))
        }
    }

    #[tokio::test]
    async fn failed_sse_write_leaves_the_message_for_redelivery() {
        let infra = it_support::Infra::with_dlq(2).await;
        let streams = Streams::redis(infra.redis.clone(), &infra.prefix);
        let context = ContextStore::memory(infra.keys.clone(), 2_592_000);

        let missing_msg = format!("sse-fail-{}", it_support::run_suffix());
        let wire_fail = json!({
            "v": 1,
            "agentId": "agent-it",
            "interfaceId": "web",
            "messageText": "hello",
            "messageId": missing_msg,
            "outletId": "unregistered-outlet",
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        });
        infra.send_envelope(&wire_fail).await;

        let responder_fail = Arc::new(DivergentResponder {
            calls: AtomicU32::new(0),
        });
        let drain_fail = tessera::drain::start(
            DrainParts {
                context: context.clone(),
                redis: infra.redis.clone(),
                keys: infra.keys.clone(),
                fabric: infra.fabric(),
                outlet: Outlet::streaming(streaming_config("", 1, 1_000, 10), streams.clone()),
                responder: Arc::clone(&responder_fail),
                default_route: it_support::inference().default_route,
                store: None,
                usage: None,
                compactor: None,
            },
            it_support::loopback::fast_knobs(),
        );
        it_support::loopback::wait_until(
            Duration::from_secs(15),
            "at least 2 attempts via redelivery",
            || async { responder_fail.calls.load(Ordering::SeqCst) >= 2 },
        )
        .await;
        assert!(
            context
                .load("agent-it", "web")
                .await
                .unwrap()
                .messages
                .is_empty()
        );
        assert_ne!(
            infra.record_status(&missing_msg).await.as_deref(),
            Some("settled")
        );
        assert!(drain_fail.shutdown().await);
        infra.teardown().await;
    }

    #[tokio::test]
    async fn retried_settlement_uses_the_original_stored_reply() {
        let infra = it_support::Infra::with_dlq(2).await;
        let streams = Streams::redis(infra.redis.clone(), &infra.prefix);
        let context = ContextStore::memory(infra.keys.clone(), 2_592_000);
        let outlet_id = streams.register("agent-it", "sub-it", "it").await.unwrap();
        let retry_msg = format!("sse-retry-{}", it_support::run_suffix());
        let wire_retry = json!({
            "v": 1,
            "agentId": "agent-it",
            "interfaceId": "web",
            "messageText": "second push",
            "messageId": retry_msg,
            "outletId": outlet_id,
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
        });
        let env_retry = validate(&wire_retry).unwrap();
        let original =
            CallbackBody::delivered(&env_retry, "original stored reply".into(), Map::new());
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
                redis: infra.redis.clone(),
                keys: infra.keys.clone(),
                fabric: infra.fabric(),
                outlet: Outlet::streaming(streaming_config("", 2, 1_000, 10), streams.clone()),
                responder: DivergentResponder {
                    calls: AtomicU32::new(0),
                },
                default_route: it_support::inference().default_route,
                store: None,
                usage: None,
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
        let loaded = context.load("agent-it", "web").await.unwrap();
        assert_eq!(loaded.messages.len(), 2);
        assert_eq!(loaded.messages[1].text, "original stored reply");

        assert!(drain_retry.shutdown().await);
        infra.teardown().await;
    }
}
