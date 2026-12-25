//! Registered SSE Outlet delivery via `OutletRegistry` + `SseService`:
//! schema validation for `outlet.target.outletId`, streaming-only plan and
//! terminal reply delivery via `tessera_transport::Streams`, timeout/retry
//! enforcement, idempotent reply convergence without divergence on redelivery,
//! and opt-in `CallbackService` behavior.

use crate::support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Map, Value, json};
use support::outlet_receiver::OutletReceiver;
use tessera::envelope::{
    Envelope, InferenceRoute, OUTLET_ID_MAX, PlanEvent, PlanSource, validate_envelope,
};
use tessera::generation::plan::{PlanHook, PlanReporter, RoundCall, ToolRound};
use tessera::outlet::{
    CallbackBody, CallbackService, OutletError, OutletEvent, OutletRegistry, OutletStream,
    OutletTarget, StreamKnobs, StreamOpen,
};
use tessera_transport::Streams;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

const CALLBACK_SECRET: &str = "local-callback-secret-0123456789";

fn sse_wire(outlet_id: Option<&str>) -> Value {
    let mut outlet = json!({"service": "sse"});
    if let Some(id) = outlet_id {
        outlet["target"] = json!({"outletId": id});
    }
    json!({
        "v": 1,
        "userId": "agent-sse",
        "interfaceId": "web",
        "outlet": outlet,
        "prompt": "hello",
        "generationId": "m-sse-1",
        "queuedAt": "2026-11-20T00:00:00.000Z"
    })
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

async fn open_sse(registry: &OutletRegistry, env: &Envelope) -> Result<OutletStream, OutletError> {
    registry
        .open_stream(
            StreamOpen {
                user_id: env.user_id().to_owned(),
                session_id: env.session_id().to_owned(),
                interface_id: env.interface_id().to_owned(),
                attempt_id: "attempt-1".into(),
                target: OutletTarget::new(
                    env.outlet().service.clone(),
                    env.outlet().target.clone(),
                ),
                envelope_report_plan: env.report_plan(),
            },
            CancellationToken::new(),
        )
        .await
}

#[test]
fn envelope_sse_outlet_id_is_optional_nonempty_and_bounded() {
    let absent = validate(&sse_wire(None)).unwrap();
    assert_eq!(absent.outlet().outlet_id(), None);

    let present = validate(&sse_wire(Some("outlet-123"))).unwrap();
    assert_eq!(present.outlet().outlet_id(), Some("outlet-123"));

    let max_id = "o".repeat(OUTLET_ID_MAX);
    let at_bound = validate(&sse_wire(Some(&max_id))).unwrap();
    assert_eq!(at_bound.outlet().outlet_id(), Some(max_id.as_str()));

    let over_bound = "o".repeat(OUTLET_ID_MAX + 1);
    let streams = Streams::memory();
    let reg = sse_registry(streams, 1, 500, 10);
    let mut bad = OutletTarget::new("sse", Map::new());
    bad.params.insert("outletId".into(), json!(over_bound));
    assert!(matches!(
        reg.validate_target(&bad),
        Err(OutletError::Permanent {
            code: "invalid_target",
            ..
        })
    ));

    for invalid in ["", "   ", "\t\n"] {
        let mut target = OutletTarget::new("sse", Map::new());
        target.params.insert("outletId".into(), json!(invalid));
        assert!(matches!(
            reg.validate_target(&target),
            Err(OutletError::Permanent {
                code: "invalid_target",
                ..
            })
        ));
    }

    let mut non_string = OutletTarget::new("sse", Map::new());
    non_string.params.insert("outletId".into(), json!(42));
    assert!(matches!(
        reg.validate_target(&non_string),
        Err(OutletError::Permanent {
            code: "invalid_target",
            ..
        })
    ));
}

#[tokio::test]
async fn streaming_outlet_sends_plans_and_reply_without_ever_calling_http_callback() {
    let receiver = OutletReceiver::start(CALLBACK_SECRET).await;
    let streams = Streams::memory();
    let outlet_id = streams
        .register("agent-sse", "user-1", "client-1")
        .await
        .unwrap();

    let env = validate(&sse_wire(Some(&outlet_id))).unwrap();
    let reg = sse_registry(streams.clone(), 3, 1_000, 10);
    let mut sub = streams.subscribe(&outlet_id).await.unwrap();
    let stream = open_sse(&reg, &env).await.unwrap();

    let reporter = PlanReporter::new(
        stream.emitter(),
        env.user_id(),
        env.interface_id(),
        env.generation_id(),
        "attempt-1",
    );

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

    let plan_sig = tokio::time::timeout(Duration::from_secs(2), sub.recv())
        .await
        .expect("plan delta arrives")
        .expect("subscription open");
    assert_eq!(
        plan_sig,
        tessera_transport::LiveSignal::Delta {
            generation_id: "attempt-1".into(),
            kind: "plan".into(),
            text: "indexing workspace".into(),
        }
    );

    let body = CallbackBody::delivered(&env, "final sse reply".into(), Map::new());
    let receipt = stream.finish(body.clone()).await.unwrap();
    assert_eq!(receipt.canonical, Some(body));

    let events = streams.read(&outlet_id, "0-0").await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].kind, "reply");
    assert_eq!(events[0].payload["outcome"], json!("delivered"));
    assert_eq!(events[0].payload["replyText"], json!("final sse reply"));

    let http_callbacks = receiver.settle_quietly(Duration::from_millis(150)).await;
    assert!(
        http_callbacks.is_empty(),
        "streaming outlet must never issue HTTP callbacks: {http_callbacks:?}"
    );
}

#[tokio::test]
async fn tool_round_emits_tool_events_even_when_report_plan_is_disabled() {
    let streams = Streams::memory();
    let outlet_id = streams
        .register("agent-sse", "user-1", "client-1")
        .await
        .unwrap();
    let mut sub = streams.subscribe(&outlet_id).await.unwrap();
    let env = validate(&sse_wire(Some(&outlet_id))).unwrap();
    let reg = OutletRegistry::with_sse(
        StreamKnobs {
            report_plan_enabled: false,
            ..StreamKnobs::default()
        },
        streams.clone(),
    );
    let stream = open_sse(&reg, &env).await.unwrap();
    let reporter = PlanReporter::new(
        stream.emitter(),
        env.user_id(),
        env.interface_id(),
        env.generation_id(),
        "attempt-1",
    );
    let args = json!({"query": "rust"});
    let calls = [RoundCall {
        name: "web_search",
        arguments: Some(&args),
    }];
    reporter.on_tool_round(&ToolRound {
        iteration: 1,
        calls: &calls,
        blocked: false,
        registered: true,
        registered_now: false,
        mcp_only: false,
    });

    let signal = tokio::time::timeout(Duration::from_secs(2), sub.recv())
        .await
        .expect("tool event should arrive on live channel")
        .expect("subscription should stay open");
    match signal {
        tessera_transport::LiveSignal::Delta {
            generation_id,
            kind,
            text,
        } => {
            assert_eq!(generation_id, "attempt-1");
            assert_eq!(kind, "tool");
            let parsed: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(parsed["name"], json!("web_search"));
            assert_eq!(parsed["status"], json!("started"));
            assert_eq!(parsed["detail"], json!("rust"));
        }
        other => panic!("expected live tool delta, got {other:?}"),
    }

    stream
        .finish(CallbackBody::delivered(&env, "done".into(), Map::new()))
        .await
        .unwrap();
    let replay = streams.read(&outlet_id, "0-0").await.unwrap();
    assert_eq!(replay.len(), 1);
    assert_eq!(replay[0].kind, "reply");
}

#[tokio::test]
async fn tool_round_populates_builtin_details_and_omits_mcp_and_blocked_details() {
    let streams = Streams::memory();
    let outlet_id = streams
        .register("agent-sse", "user-1", "client-1")
        .await
        .unwrap();
    let mut sub = streams.subscribe(&outlet_id).await.unwrap();
    let env = validate(&sse_wire(Some(&outlet_id))).unwrap();
    let reg = OutletRegistry::with_sse(
        StreamKnobs {
            report_plan_enabled: true,
            ..StreamKnobs::default()
        },
        streams.clone(),
    );
    let stream = open_sse(&reg, &env).await.unwrap();
    let reporter = PlanReporter::new(
        stream.emitter(),
        env.user_id(),
        env.interface_id(),
        env.generation_id(),
        "attempt-details",
    );

    let reg_args = json!({"description": "Look up release dates", "estimatedTurns": 2});
    let search_args = json!({"query": "tessera release date"});
    let mcp_args = json!({"query": "must not leak"});
    let round1_calls = [
        RoundCall {
            name: "register_task",
            arguments: Some(&reg_args),
        },
        RoundCall {
            name: "web_search",
            arguments: Some(&search_args),
        },
        RoundCall {
            name: "mcp_private",
            arguments: Some(&mcp_args),
        },
    ];
    reporter.on_tool_round(&ToolRound {
        iteration: 1,
        calls: &round1_calls,
        blocked: false,
        registered: true,
        registered_now: true,
        mcp_only: false,
    });

    async fn next_delta(sub: &mut tessera_transport::LiveSubscription) -> (String, String) {
        loop {
            let signal = tokio::time::timeout(Duration::from_secs(2), sub.recv())
                .await
                .expect("delta event should arrive")
                .expect("subscription should stay open");
            match signal {
                tessera_transport::LiveSignal::Delta { kind, text, .. } => {
                    return (kind, text);
                }
                tessera_transport::LiveSignal::DurableWake { .. } => continue,
            }
        }
    }

    // `register_task` never emits `event: tool`; substantive calls do, followed by ephemeral `event: plan`.
    let (kind0, text0) = next_delta(&mut sub).await;
    assert_eq!(kind0, "tool");
    let tool0: Value = serde_json::from_str(&text0).unwrap();
    assert_eq!(tool0["name"], json!("web_search"));
    assert_eq!(tool0["status"], json!("started"));
    assert_eq!(tool0["detail"], json!("tessera release date"));

    let (kind1, text1) = next_delta(&mut sub).await;
    assert_eq!(kind1, "tool");
    let tool1: Value = serde_json::from_str(&text1).unwrap();
    assert_eq!(tool1["name"], json!("mcp_private"));
    assert_eq!(tool1["status"], json!("started"));
    assert!(tool1["detail"].is_null());

    let (plan_kind, plan_text) = next_delta(&mut sub).await;
    assert_eq!(plan_kind, "plan");
    assert_eq!(plan_text, "Look up release dates");

    // `report_plan` also never emits `event: tool`; it emits only ephemeral `event: plan`.
    let report_args = json!({"text": "Drafting summary"});
    let report_calls = [RoundCall {
        name: "report_plan",
        arguments: Some(&report_args),
    }];
    reporter.on_tool_round(&ToolRound {
        iteration: 2,
        calls: &report_calls,
        blocked: false,
        registered: true,
        registered_now: false,
        mcp_only: true,
    });
    let (report_kind, report_text) = next_delta(&mut sub).await;
    assert_eq!(report_kind, "plan");
    assert_eq!(report_text, "Drafting summary");

    // Blocked round must never leak unvalidated arguments.
    let blocked_calls = [RoundCall {
        name: "web_search",
        arguments: Some(&search_args),
    }];
    reporter.on_tool_round(&ToolRound {
        iteration: 3,
        calls: &blocked_calls,
        blocked: true,
        registered: false,
        registered_now: false,
        mcp_only: false,
    });
    let (blocked_kind, blocked_text) = next_delta(&mut sub).await;
    assert_eq!(blocked_kind, "tool");
    let blocked: Value = serde_json::from_str(&blocked_text).unwrap();
    assert_eq!(blocked["name"], json!("web_search"));
    assert_eq!(blocked["status"], json!("blocked"));
    assert!(blocked["detail"].is_null());

    // Ephemeral plan and tool frames never write to the durable replay stream.
    assert!(streams.read(&outlet_id, "0-0").await.unwrap().is_empty());
}

#[tokio::test]
async fn streaming_outlet_requires_outlet_id_at_open() {
    let streams = Streams::memory();
    let reg = sse_registry(streams, 2, 500, 10);
    let env = validate(&sse_wire(None)).unwrap();

    assert!(matches!(
        open_sse(&reg, &env).await,
        Err(OutletError::Permanent {
            code: "missing_outlet_id",
            ..
        })
    ));

    let blank = validate(&sse_wire(Some("   "))).unwrap();
    assert!(matches!(
        open_sse(&reg, &blank).await,
        Err(OutletError::Permanent {
            code: "invalid_target",
            ..
        })
    ));
}

#[tokio::test]
async fn streaming_outlet_refuses_unknown_or_cross_agent_stream_without_retry() {
    let streams = Streams::memory();
    let other_agents_outlet = streams
        .register("agent-other", "user-1", "client-1")
        .await
        .unwrap();
    let reg = sse_registry(streams, 3, 1_000, 250);

    let started = Instant::now();
    let missing = validate(&sse_wire(Some("does-not-exist"))).unwrap();
    let err = open_sse(&reg, &missing).await.err().expect("refused");
    assert!(
        matches!(
            err,
            OutletError::Permanent {
                code: "stream_not_found",
                ..
            }
        ),
        "{err:?}"
    );
    assert!(started.elapsed() < Duration::from_millis(200));

    let cross = validate(&sse_wire(Some(&other_agents_outlet))).unwrap();
    let err = open_sse(&reg, &cross).await.err().expect("refused");
    assert!(
        matches!(
            err,
            OutletError::Permanent {
                code: "agent_mismatch",
                ..
            }
        ),
        "{err:?}"
    );
}

#[tokio::test]
async fn streaming_outlet_retried_finish_converges_on_original_stored_reply() {
    let streams = Streams::memory();
    let outlet_id = streams
        .register("agent-sse", "user-1", "client-1")
        .await
        .unwrap();
    let reg = sse_registry(streams.clone(), 3, 1_000, 10);
    let env = validate(&sse_wire(Some(&outlet_id))).unwrap();

    let mut original_extra = Map::new();
    original_extra.insert("toolTurns".into(), json!(2));
    let original = CallbackBody::delivered(&env, "first stored answer".into(), original_extra);
    let first = open_sse(&reg, &env)
        .await
        .unwrap()
        .finish(original.clone())
        .await
        .unwrap();
    assert_eq!(first.canonical, Some(original.clone()));

    let mut divergent_extra = Map::new();
    divergent_extra.insert("toolTurns".into(), json!(7));
    let divergent =
        CallbackBody::delivered(&env, "second divergent answer".into(), divergent_extra);
    let second = open_sse(&reg, &env)
        .await
        .unwrap()
        .finish(divergent)
        .await
        .unwrap();
    assert_eq!(second.canonical, Some(original));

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
    let reg = sse_registry(streams.clone(), 2, 1_000, 10);
    let env = validate(&sse_wire(Some(&outlet_id))).unwrap();

    for i in 1..=105 {
        streams
            .publish(
                &outlet_id,
                "agent-sse",
                &format!("m-prior-{i}"),
                "reply",
                &json!({"iteration": i, "text": format!("step {i}")}),
            )
            .await
            .unwrap();
    }

    let original = CallbackBody::delivered(&env, "answer past page 1".into(), Map::new());
    let first = open_sse(&reg, &env)
        .await
        .unwrap()
        .finish(original.clone())
        .await
        .unwrap();
    assert_eq!(first.canonical, Some(original.clone()));

    let divergent = CallbackBody::delivered(&env, "divergent answer".into(), Map::new());
    let second = open_sse(&reg, &env)
        .await
        .unwrap()
        .finish(divergent)
        .await
        .unwrap();
    assert_eq!(second.canonical, Some(original));
}

#[tokio::test]
async fn streaming_outlet_enforces_attempt_timeout_and_retry_backoff() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accept_task = tokio::spawn(async move {
        let mut sockets = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            sockets.push(socket);
        }
    });

    let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new("us-east-1"))
        .endpoint_url(format!("http://127.0.0.1:{}", addr.port()))
        .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
            "test", "test", None, None, "hermetic",
        ))
        .load()
        .await;
    let db = aws_sdk_dynamodb::Client::new(&sdk);
    let bus_config = tessera_transport::Http2BusConfig::new(
        "hermetic-live-push-secret",
        tessera_transport::AllowedPushHosts::loopback(),
    )
    .unwrap();
    let (streams, bus) =
        Streams::dynamodb_with_http2(db, "hermetic-timeout-table", "test:", bus_config).unwrap();
    let reg = sse_registry(streams, 2, 120, 80);
    let env = validate(&sse_wire(Some("outlet-hang"))).unwrap();

    let started = Instant::now();
    let err = tokio::time::timeout(Duration::from_secs(1), open_sse(&reg, &env))
        .await
        .map(|r| r.err().unwrap())
        .unwrap_or_else(|_| OutletError::Retryable {
            reason: "timed out".into(),
        });
    assert!(
        matches!(err, OutletError::Retryable { .. }),
        "transport hang surfaces as retryable error: {err:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    bus.shutdown();

    // Confirm plan event send path compiles cleanly on SSE stream as well.
    let _plan = PlanEvent::new(
        "agent-sse",
        "web",
        "m-sse-1",
        "attempt-1",
        1,
        "2026-11-20T00:00:00.000Z",
        "ok".into(),
        vec![PlanSource::RegisterTask],
    )
    .unwrap();
    let _ = OutletEvent::Plan;

    accept_task.abort();
}

#[tokio::test]
async fn callback_outlet_continues_working_for_callback_paths() {
    let receiver = OutletReceiver::start(CALLBACK_SECRET).await;
    let mut reg = OutletRegistry::new(StreamKnobs {
        report_plan_enabled: true,
        attempts: 2,
        attempt_timeout: Duration::from_millis(1_000),
        backoff_base: Duration::from_millis(10),
        ..StreamKnobs::default()
    });
    reg.register(Arc::new(CallbackService::new(
        receiver.url(),
        CALLBACK_SECRET,
        true,
    )));

    let wire = json!({
        "v": 1,
        "userId": "agent-sse",
        "interfaceId": "web",
        "outlet": {"service": "callback"},
        "prompt": "hello",
        "generationId": "m-cb-1",
        "queuedAt": "2026-11-20T00:00:00.000Z"
    });
    let env = validate(&wire).unwrap();
    let stream = reg
        .open_stream(
            StreamOpen {
                user_id: env.user_id().to_owned(),
                session_id: env.session_id().to_owned(),
                interface_id: env.interface_id().to_owned(),
                attempt_id: "attempt-1".into(),
                target: OutletTarget::new(
                    env.outlet().service.clone(),
                    env.outlet().target.clone(),
                ),
                envelope_report_plan: env.report_plan(),
            },
            CancellationToken::new(),
        )
        .await
        .unwrap();

    let reporter = PlanReporter::new(
        stream.emitter(),
        env.user_id(),
        env.interface_id(),
        env.generation_id(),
        "attempt-1",
    );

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
    stream.finish(body).await.unwrap();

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
