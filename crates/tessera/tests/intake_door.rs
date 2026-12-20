//! The intake door over a recording fake inlet: auth, routing, byte caps, the
//! 400 table, actor permission, the queuedAt skew bound, and the mapping of
//! every inlet outcome onto a status. Nothing here touches Redis or SQS.

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::http::{HeaderMap, Request, StatusCode};
use chrono::{Duration, SecondsFormat, Utc};
use serde_json::{Value, json};
use tessera::claim_check::{CLAIM_CHECK_MAX_BODY_BYTES, SQS_INLINE_BYTES};
use tessera::config::{InferenceConfig, IntakeConfig};
use tessera::envelope::{InferenceRoute, parse_inference_policy, validate_envelope};
use tessera::intake::{Access, Door, Inlet, InletOutcome, Push};
use tower::ServiceExt;

fn producer_token() -> String {
    tessera_auth::test_token(
        "sub-producer",
        "producer",
        "envelopes:write tasks:read steering:write",
    )
}

fn actor_token() -> String {
    tessera_auth::test_token(
        "sub-actor",
        "actor-caller",
        "envelopes:write tasks:read steering:write actor",
    )
}

#[derive(Clone)]
struct FakeInlet {
    claim_check: bool,
    outcome: Arc<Mutex<InletOutcome>>,
    pushes: Arc<Mutex<Vec<Push>>>,
}

impl FakeInlet {
    fn new(claim_check: bool) -> Self {
        Self {
            claim_check,
            outcome: Arc::new(Mutex::new(InletOutcome::Accepted {
                promote_failed: false,
            })),
            pushes: Arc::default(),
        }
    }

    fn answer(&self, outcome: InletOutcome) {
        *self.outcome.lock().unwrap() = outcome;
    }

    fn pushes(&self) -> Vec<Push> {
        self.pushes.lock().unwrap().clone()
    }
}

impl Inlet for FakeInlet {
    fn claim_check_enabled(&self) -> bool {
        self.claim_check
    }

    async fn push(&self, push: Push) -> InletOutcome {
        self.pushes.lock().unwrap().push(push);
        self.outcome.lock().unwrap().clone()
    }
}

fn intake_config() -> IntakeConfig {
    IntakeConfig {
        port: 0,
        body_warn_bytes: 1_048_576,
        seen_ttl_seconds: 3600,
        max_backlog: 16,
    }
}

fn inference() -> InferenceConfig {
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

struct Harness {
    door: Door<FakeInlet>,
    inlet: FakeInlet,
}

impl Harness {
    fn new() -> Self {
        Self::with(intake_config(), inference(), false)
    }

    fn with(config: IntakeConfig, inference: InferenceConfig, claim_check: bool) -> Self {
        let inlet = FakeInlet::new(claim_check);
        Self {
            door: Door::new(
                config,
                inference,
                inlet.clone(),
                Access::harness(tessera_auth::test_auth()),
            ),
            inlet,
        }
    }

    fn router(&self) -> Router {
        self.door.router()
    }

    async fn send(&self, request: Request<Body>) -> (StatusCode, HeaderMap, Value) {
        let response = self.router().oneshot(request).await.unwrap();
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
        (status, headers, body)
    }

    async fn post(
        &self,
        token: Option<&str>,
        body: impl Into<Body>,
    ) -> (StatusCode, HeaderMap, Value) {
        let mut request = Request::post("/v1/envelopes").header("content-type", "application/json");
        if let Some(token) = token {
            request = request.header("authorization", format!("Bearer {token}"));
        }
        self.send(request.body(body.into()).unwrap()).await
    }

    async fn post_json(&self, envelope: &Value) -> (StatusCode, HeaderMap, Value) {
        self.post(
            Some(&producer_token()),
            serde_json::to_vec(envelope).unwrap(),
        )
        .await
    }
}

fn now_iso(offset: Duration) -> String {
    (Utc::now() + offset).to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn envelope() -> Value {
    json!({
        "v": 1,
        "agentId": "agent-7",
        "agentName": "Atlas",
        "interfaceId": "web",
        "messageText": "hello there",
        "messageId": "msg-door-1",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "retries": 0,
        "queuedAt": now_iso(Duration::zero())
    })
}

fn schema_400(detail: &str) -> Value {
    json!({"error": "schema", "detail": detail})
}

#[tokio::test]
async fn a_valid_envelope_is_pushed_once_as_normalized_json() {
    let h = Harness::new();
    let wire = envelope();
    let (status, headers, body) = h.post_json(&wire).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(
        body,
        json!({
            "duplicate": false,
            "messageId": "msg-door-1",
            "agentId": "agent-7",
            "outlet": {
                "service": "sse",
                "target": {}
            }
        })
    );
    assert_eq!(headers["content-type"], "application/json");
    let pushes = h.inlet.pushes();
    assert_eq!(pushes.len(), 1);
    let push = &pushes[0];
    assert_eq!(push.message_id, "msg-door-1");
    assert_eq!(push.agent_id, "agent-7");
    assert_eq!(push.interface_id, "web");
    let want = validate_envelope(&wire, &inference().default_route)
        .unwrap()
        .to_json();
    assert_eq!(push.envelope_json, want);
}

#[tokio::test]
async fn every_schema_failure_in_the_reference_table_is_a_400_with_nothing_pushed() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/envelope_cases.json")).unwrap();
    let route = parse_inference_policy(&fixture["defaultRoute"]).unwrap();
    let h = Harness::with(
        intake_config(),
        InferenceConfig {
            default_route: route,
            ..inference()
        },
        false,
    );
    let auth = producer_token();
    let mut rows = 0;
    for case in fixture["cases"].as_array().unwrap() {
        let Some(detail) = case["detail"].as_str() else {
            continue;
        };
        rows += 1;
        let body = case["body"].as_str().unwrap().to_owned();
        let (status, _, got) = h.post(Some(&auth), body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{}", case["name"]);
        assert_eq!(got, schema_400(detail), "{}", case["name"]);
    }
    assert!(rows > 100, "only {rows} rejection rows");
    assert!(
        h.inlet.pushes().is_empty(),
        "a rejected envelope reached the inlet"
    );
}

#[tokio::test]
async fn unparseable_json_is_a_400_with_the_parser_detail() {
    let h = Harness::new();
    let auth = producer_token();
    let (status, headers, body) = h.post(Some(&auth), "definitely not json").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], "schema");
    assert_eq!(body["detail"], "expected value at line 1 column 1");
    assert!(headers.get("connection").is_none());
    let (status, _, body) = h.post(Some(&auth), "").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["detail"],
        "EOF while parsing a value at line 1 column 0"
    );
    assert!(h.inlet.pushes().is_empty());
}

#[tokio::test]
async fn retired_context_keys_get_pointed_400s() {
    let h = Harness::new();
    let mut wire = envelope();
    wire["context"] = json!({"summary": "", "messages": []});
    let (status, _, body) = h.post_json(&wire).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        schema_400(
            "context: was removed; Tessera loads Agent context from its store by agentId + interfaceId"
        )
    );
    let mut wire = envelope();
    wire["conversationId"] = json!("17df775a-2d5b-4fb3-903b-6115b80ef526");
    let (_, _, body) = h.post_json(&wire).await;
    assert_eq!(
        body,
        schema_400("conversationId: was removed; Agent context is keyed by agentId + interfaceId")
    );
    assert!(h.inlet.pushes().is_empty());
}

#[tokio::test]
async fn missing_wrong_empty_or_repeated_keys_are_401_before_the_body_is_read() {
    let h = Harness::new();
    let valid = producer_token();
    let mut tampered = valid.clone();
    let last = tampered.pop().unwrap();
    tampered.push(if last == 'A' { 'B' } else { 'A' });
    for token in [
        None,
        Some(""),
        Some("not-a-jwt"),
        Some("a.b.c"),
        Some(tampered.as_str()),
    ] {
        let (status, headers, body) = h.post(token, "definitely not json").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "token {token:?}");
        assert_eq!(body, json!({"error": "unauthorized"}));
        assert_eq!(headers["connection"], "close");
    }
    for header_value in ["", "Bearer", "Basic producer-key-0001"] {
        let request = Request::post("/v1/envelopes")
            .header("authorization", header_value)
            .body(Body::from("definitely not json"))
            .unwrap();
        let (status, headers, body) = h.send(request).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "header {header_value:?}");
        assert_eq!(body, json!({"error": "unauthorized"}));
        assert_eq!(headers["connection"], "close");
    }
    let request = Request::post("/v1/envelopes")
        .header("authorization", format!("Bearer {valid}"))
        .header("authorization", format!("Bearer {valid}"))
        .body(Body::from(serde_json::to_vec(&envelope()).unwrap()))
        .unwrap();
    let (status, headers, body) = h.send(request).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    assert_eq!(body, json!({"error": "unauthorized"}));
    assert_eq!(headers["connection"], "close");
    let request = Request::post("/v1/envelopes")
        .header("x-api-key", "producer-key-0001")
        .body(Body::from(serde_json::to_vec(&envelope()).unwrap()))
        .unwrap();
    assert_eq!(h.send(request).await.0, StatusCode::UNAUTHORIZED);
    assert!(h.inlet.pushes().is_empty());
}

#[tokio::test]
async fn other_paths_and_methods_are_404_before_auth() {
    let h = Harness::new();
    for (method, uri) in [
        ("GET", "/v1/envelopes"),
        ("PUT", "/v1/envelopes"),
        ("POST", "/v1/envelopes/"),
        ("POST", "/v1/envelopes?x=1"),
        ("POST", "/v1/envelope"),
        ("POST", "/health"),
        ("GET", "/"),
    ] {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::from("{}"))
            .unwrap();
        let (status, headers, body) = h.send(request).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}");
        assert_eq!(body, json!({"error": "not found"}), "{method} {uri}");
        assert_eq!(headers["connection"], "close");
    }
}

#[tokio::test]
async fn a_draining_door_answers_503_before_routing() {
    let h = Harness::new();
    h.door.start_draining();
    let auth = producer_token();
    for uri in ["/v1/envelopes", "/nowhere"] {
        let request = Request::post(uri)
            .header("authorization", format!("Bearer {auth}"))
            .body(Body::from("{}"))
            .unwrap();
        let (status, headers, body) = h.send(request).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, json!({"error": "draining"}));
        assert_eq!(headers["connection"], "close");
        assert!(headers.get("retry-after").is_none());
    }
    assert!(h.inlet.pushes().is_empty());
}

fn inline_bound_413() -> Value {
    json!({
        "error": "payload too large",
        "detail": "envelope exceeds the SQS inline bound of 1048576 bytes — configure a claim-check store"
    })
}

#[tokio::test]
async fn a_declared_length_over_the_inline_bound_is_413_without_a_claim_check_store() {
    let h = Harness::new();
    let request = Request::post("/v1/envelopes")
        .header("authorization", format!("Bearer {}", producer_token()))
        .header("content-length", (SQS_INLINE_BYTES + 1).to_string())
        .body(Body::from(vec![b' '; SQS_INLINE_BYTES + 1]))
        .unwrap();
    let (status, headers, body) = h.send(request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(body, inline_bound_413());
    assert_eq!(headers["connection"], "close");
}

#[tokio::test]
async fn auth_is_checked_before_the_declared_length() {
    let h = Harness::new();
    let request = Request::post("/v1/envelopes")
        .header("content-length", (SQS_INLINE_BYTES + 1).to_string())
        .body(Body::from(vec![b' '; SQS_INLINE_BYTES + 1]))
        .unwrap();
    assert_eq!(h.send(request).await.0, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_streamed_body_over_the_cap_is_413_even_without_a_declared_length() {
    let h = Harness::new();
    let chunks =
        (0..17).map(|_| Ok::<_, std::io::Error>(bytes::Bytes::from(vec![b' '; 64 * 1024])));
    let request = Request::post("/v1/envelopes")
        .header("authorization", format!("Bearer {}", producer_token()))
        .body(Body::from_stream(futures::stream::iter(chunks)))
        .unwrap();
    let (status, headers, body) = h.send(request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(body, inline_bound_413());
    assert_eq!(headers["connection"], "close");
    assert!(h.inlet.pushes().is_empty());
}

#[tokio::test]
async fn with_a_claim_check_store_the_cap_is_sixteen_mebibytes() {
    let h = Harness::with(intake_config(), inference(), true);
    let request = Request::post("/v1/envelopes")
        .header("authorization", format!("Bearer {}", producer_token()))
        .header(
            "content-length",
            (CLAIM_CHECK_MAX_BODY_BYTES + 1).to_string(),
        )
        .body(Body::from(vec![b' '; CLAIM_CHECK_MAX_BODY_BYTES + 1]))
        .unwrap();
    let (status, _, body) = h.send(request).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        body,
        json!({"error": "payload too large", "detail": "request body exceeds maximum size of 16777216 bytes"})
    );

    let mut wire = envelope();
    wire["messageText"] = json!("x".repeat(SQS_INLINE_BYTES + 10));
    let (status, _, body) = h.post_json(&wire).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(h.inlet.pushes().len(), 1);
}

#[tokio::test]
async fn a_normalized_envelope_over_sixteen_mebibytes_is_413_before_the_inlet() {
    let h = Harness::with(intake_config(), inference(), true);
    let mut wire = envelope();
    wire["messageText"] = json!("");
    let skeleton = serde_json::to_vec(&wire).unwrap().len();
    // The raw body sits exactly at the cap; normalization adds the inference route.
    wire["messageText"] = json!("x".repeat(CLAIM_CHECK_MAX_BODY_BYTES - skeleton));
    let raw = serde_json::to_vec(&wire).unwrap();
    assert_eq!(raw.len(), CLAIM_CHECK_MAX_BODY_BYTES);
    let (status, _, body) = h.post(Some(&producer_token()), raw).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(
        body,
        json!({"error": "payload too large", "detail": "normalized envelope exceeds maximum size of 16777216 bytes"})
    );
    assert!(h.inlet.pushes().is_empty());
}

#[tokio::test]
async fn queued_at_more_than_sixty_seconds_ahead_is_400_and_the_past_is_accepted() {
    let h = Harness::new();
    let mut wire = envelope();
    wire["queuedAt"] = json!(now_iso(Duration::seconds(65)));
    let (status, _, body) = h.post_json(&wire).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        schema_400("queuedAt: queuedAt must be at most 60 seconds in the future")
    );
    assert!(h.inlet.pushes().is_empty());

    for offset in [Duration::seconds(55), Duration::days(-400)] {
        let mut wire = envelope();
        wire["queuedAt"] = json!(now_iso(offset));
        assert_eq!(h.post_json(&wire).await.0, StatusCode::ACCEPTED);
    }
    assert_eq!(h.inlet.pushes().len(), 2);
}

#[tokio::test]
async fn actor_fields_need_an_actor_enabled_caller() {
    let h = Harness::new();
    let mut wire = envelope();
    wire["actor"] = json!({"assertion": "h.p.s"});
    let (status, _, body) = h.post_json(&wire).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        schema_400("actor: caller 'producer' is not actor-enabled")
    );

    let mut inline = envelope();
    inline["mcp"] =
        json!({"servers": ["reference", {"url": "https://mcp.example/mcp", "actor": true}]});
    let (status, _, body) = h.post_json(&inline).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        schema_400("mcp.servers.1.actor: caller 'producer' is not actor-enabled")
    );
    assert!(h.inlet.pushes().is_empty());

    let actor = actor_token();
    for wire in [&wire, &inline] {
        let (status, _, _) = h
            .post(Some(&actor), serde_json::to_vec(wire).unwrap())
            .await;
        assert_eq!(status, StatusCode::ACCEPTED);
    }
    assert_eq!(h.inlet.pushes().len(), 2);
}

#[tokio::test]
async fn an_isoquant_route_without_its_key_is_a_400_before_the_inlet() {
    let h = Harness::new();
    let mut wire = envelope();
    wire["inference"] = json!([
        {"service": "isoquant", "model": "glm-5.3-flash"},
        {"service": "openrouter", "model": "mock/model"},
    ]);
    let (status, _, body) = h.post_json(&wire).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        schema_400("inference: ISOQUANT_API_KEY is required by the inference policy")
    );
    assert!(h.inlet.pushes().is_empty());
}

#[tokio::test]
async fn an_isoquant_route_with_its_key_passes_the_door() {
    let h = Harness::with(
        intake_config(),
        InferenceConfig {
            isoquant_api_key: Some("iq-test".into()),
            ..inference()
        },
        false,
    );
    let mut wire = envelope();
    wire["inference"] = json!([
        {"service": "isoquant", "model": "glm-5.3-flash"},
        {"service": "openrouter", "model": "mock/model"},
    ]);
    let (status, _, _) = h.post_json(&wire).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(h.inlet.pushes().len(), 1);
}

#[tokio::test]
async fn an_isoquant_route_with_an_unsupported_effort_is_a_400() {
    let h = Harness::with(
        intake_config(),
        InferenceConfig {
            isoquant_api_key: Some("iq-test".into()),
            ..inference()
        },
        false,
    );
    let mut wire = envelope();
    wire["effort"] = json!("minimal");
    wire["inference"] = json!([{"service": "isoquant", "model": "glm-5.3-flash"}]);
    let (status, _, body) = h.post_json(&wire).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        schema_400(
            "inference: effort: effective effort 'minimal' is not supported by the selected Isoquant model (use low, high, max)"
        )
    );
    assert!(h.inlet.pushes().is_empty());
}

#[tokio::test]
async fn a_missing_openrouter_credential_is_a_400_before_the_inlet() {
    let h = Harness::with(
        intake_config(),
        InferenceConfig {
            openrouter_api_key: Some("  ".into()),
            ..inference()
        },
        false,
    );
    let (status, _, body) = h.post_json(&envelope()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body,
        schema_400("inference: OPENROUTER_API_KEY is required by the inference policy")
    );
    assert!(h.inlet.pushes().is_empty());
}

#[tokio::test]
async fn inlet_outcomes_map_onto_statuses_and_retry_after() {
    let cases = [
        (
            InletOutcome::Accepted {
                promote_failed: true,
            },
            202,
            json!({
                "duplicate": false,
                "messageId": "msg-door-1",
                "agentId": "agent-7",
                "outlet": { "service": "sse", "target": {} }
            }),
            None,
        ),
        (
            InletOutcome::Duplicate,
            202,
            json!({
                "duplicate": true,
                "messageId": "msg-door-1",
                "agentId": "agent-7",
                "outlet": { "service": "sse", "target": {} }
            }),
            None,
        ),
        (
            InletOutcome::Inflight,
            503,
            json!({"error": "inlet unreachable"}),
            Some("1"),
        ),
        (
            InletOutcome::Saturated { depth: 16 },
            503,
            json!({"error": "backlog saturated"}),
            Some("5"),
        ),
        (InletOutcome::Oversize, 413, inline_bound_413(), None),
        (
            InletOutcome::Unreachable {
                rollback_failed_key: None,
            },
            503,
            json!({"error": "inlet unreachable"}),
            None,
        ),
        (
            InletOutcome::Unreachable {
                rollback_failed_key: Some("tessera-envelopes/x.json".into()),
            },
            503,
            json!({"error": "inlet unreachable"}),
            None,
        ),
    ];
    for (outcome, status, body, retry_after) in cases {
        let h = Harness::new();
        h.inlet.answer(outcome.clone());
        let (got_status, headers, got_body) = h.post_json(&envelope()).await;
        assert_eq!(got_status.as_u16(), status, "{outcome:?}");
        assert_eq!(got_body, body, "{outcome:?}");
        assert_eq!(
            headers.get("retry-after").map(|v| v.to_str().unwrap()),
            retry_after,
            "{outcome:?}"
        );
        assert!(headers.get("connection").is_none(), "{outcome:?}");
    }
}

#[tokio::test]
async fn a_wedged_push_answers_408_inside_the_request_cap() {
    use std::time::Duration as StdDuration;
    use tessera::intake::INTAKE_REQUEST_TIMEOUT;
    tokio::time::pause();
    struct Hang;
    impl Inlet for Hang {
        fn claim_check_enabled(&self) -> bool {
            false
        }
        async fn push(&self, _push: Push) -> InletOutcome {
            std::future::pending().await
        }
    }
    let door = Door::new(
        intake_config(),
        inference(),
        Hang,
        Access::harness(tessera_auth::test_auth()),
    );
    let wire = serde_json::to_vec(&envelope()).unwrap();
    let request = Request::post("/v1/envelopes")
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {}", producer_token()))
        .body(Body::from(wire))
        .unwrap();
    let answering = tokio::spawn(async move { door.router().oneshot(request).await });
    tokio::time::advance(INTAKE_REQUEST_TIMEOUT + StdDuration::from_secs(1)).await;
    let response = answering.await.unwrap().unwrap();
    assert_eq!(response.status(), StatusCode::REQUEST_TIMEOUT);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).unwrap(),
        json!({"error": "request timeout"})
    );
}

#[tokio::test]
async fn shutdown_abandons_a_wedged_request_at_the_cap() {
    use std::time::Duration as StdDuration;
    use tessera::intake::{INTAKE_SHUTDOWN_TIMEOUT, serve};
    tokio::time::pause();
    struct Hang;
    impl Inlet for Hang {
        fn claim_check_enabled(&self) -> bool {
            false
        }
        async fn push(&self, _push: Push) -> InletOutcome {
            std::future::pending().await
        }
    }
    let door = Door::new(
        intake_config(),
        inference(),
        Hang,
        Access::harness(tessera_auth::test_auth()),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let serving = tokio::spawn(async move {
        serve(listener, door, async {
            let _ = stopped.await;
        })
        .await
    });
    // One request wedges in the inlet; then shutdown starts the drain.
    let wedged = tokio::spawn(async move {
        reqwest::Client::new()
            .post(format!("{base}/v1/envelopes"))
            .bearer_auth(producer_token())
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&envelope()).unwrap())
            .send()
            .await
    });
    tokio::task::yield_now().await;
    let _ = stop.send(());
    tokio::time::advance(INTAKE_SHUTDOWN_TIMEOUT + StdDuration::from_secs(1)).await;
    serving
        .await
        .unwrap()
        .expect("the shutdown drain gives up at its cap");
    // The wedged request never answered: the connection died with the drain.
    assert!(wedged.await.unwrap().is_err());
}
