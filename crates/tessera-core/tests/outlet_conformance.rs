use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use serde_json::{Map, Value, json};
use tessera_core::digest_proof::{
    DIGEST_HEADER, TIMESTAMP_HEADER, now_seconds, verify_digest_proof,
};
use tessera_core::envelope::{OUTLET_ID_MAX, PlanEvent, PlanSource};
use tessera_core::outlet::{
    BoxFuture, CallbackBody, CallbackService, DEFAULT_COALESCE_MAX_BYTES, DEFAULT_OUTLET_SERVICE,
    OUTLET_ATTEMPT_TIMEOUT_MS_DEFAULT, OUTLET_ATTEMPTS_DEFAULT, OUTLET_BACKOFF_BASE_MS_DEFAULT,
    OUTLET_CHANNEL_CAPACITY_DEFAULT, OUTLET_FLUSH_TIMEOUT_MS_DEFAULT, Outcome, OutletCapabilities,
    OutletCatalog, OutletDescriptor, OutletError, OutletEvent, OutletRegistry, OutletService,
    OutletSink, OutletTarget, SseService, StreamKnobs, StreamOpen, TerminalReceipt, ToolEvent,
    is_valid_service_slug,
};
use tessera_transport::{LiveSignal, Streams};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

const TEST_SECRET: &str = "super-secret-callback-token-0123456789";

fn fast_knobs() -> StreamKnobs {
    StreamKnobs {
        report_plan_enabled: true,
        attempts: 3,
        attempt_timeout: Duration::from_millis(120),
        backoff_base: Duration::from_millis(20),
        flush_timeout: Duration::from_millis(80),
        channel_capacity: 16,
    }
}

fn make_body(agent_id: &str, generation_id: &str, reply_text: &str) -> CallbackBody {
    CallbackBody {
        v: 1,
        agent_id: agent_id.into(),
        interface_id: "web".into(),
        generation_id: generation_id.into(),
        outcome: Outcome::Delivered,
        reply_text: Some(reply_text.into()),
        error: None,
        extra: Map::new(),
    }
}

fn make_failed_body(agent_id: &str, generation_id: &str, err: &str) -> CallbackBody {
    CallbackBody {
        v: 1,
        agent_id: agent_id.into(),
        interface_id: "web".into(),
        generation_id: generation_id.into(),
        outcome: Outcome::FailedDeterministic,
        reply_text: None,
        error: Some(err.into()),
        extra: Map::new(),
    }
}

fn make_plan(agent_id: &str, generation_id: &str, attempt_id: &str, text: &str) -> PlanEvent {
    PlanEvent::new(
        agent_id,
        "web",
        generation_id,
        attempt_id,
        1,
        "2026-12-20T00:00:00.000Z",
        text.to_owned(),
        vec![PlanSource::ReportPlan],
    )
    .expect("valid plan")
}

#[derive(Clone)]
struct PushProbe {
    frame_delay: Duration,
    finish_delay: Duration,
    fail_intermediate_sends: Arc<AtomicBool>,
    transient_failures_left: Arc<AtomicU32>,
    permanent_reject: Arc<AtomicBool>,
    in_flight_cancelled: Arc<AtomicUsize>,
    completed_frames: Arc<Mutex<Vec<(String, String, String)>>>,
    received_terminals: Arc<Mutex<Vec<CallbackBody>>>,
    abort_count: Arc<AtomicUsize>,
    finish_calls: Arc<AtomicU32>,
    first_frame_started: Arc<Notify>,
}

impl PushProbe {
    fn new() -> Self {
        Self {
            frame_delay: Duration::ZERO,
            finish_delay: Duration::ZERO,
            fail_intermediate_sends: Arc::new(AtomicBool::new(false)),
            transient_failures_left: Arc::new(AtomicU32::new(0)),
            permanent_reject: Arc::new(AtomicBool::new(false)),
            in_flight_cancelled: Arc::new(AtomicUsize::new(0)),
            completed_frames: Arc::new(Mutex::new(Vec::new())),
            received_terminals: Arc::new(Mutex::new(Vec::new())),
            abort_count: Arc::new(AtomicUsize::new(0)),
            finish_calls: Arc::new(AtomicU32::new(0)),
            first_frame_started: Arc::new(Notify::new()),
        }
    }

    fn with_frame_delay(mut self, d: Duration) -> Self {
        self.frame_delay = d;
        self
    }

    fn with_finish_delay(mut self, d: Duration) -> Self {
        self.finish_delay = d;
        self
    }

    fn with_transient_failures(self, n: u32) -> Self {
        self.transient_failures_left.store(n, Ordering::SeqCst);
        self
    }

    fn with_permanent_reject(self) -> Self {
        self.permanent_reject.store(true, Ordering::SeqCst);
        self
    }

    fn with_intermediate_send_failures(self) -> Self {
        self.fail_intermediate_sends.store(true, Ordering::SeqCst);
        self
    }

    fn frame_kinds(&self) -> Vec<String> {
        self.completed_frames
            .lock()
            .unwrap()
            .iter()
            .map(|(_, kind, _)| kind.clone())
            .collect()
    }
}

struct DropGuard {
    armed: bool,
    counter: Arc<AtomicUsize>,
}

impl Drop for DropGuard {
    fn drop(&mut self) {
        if self.armed {
            self.counter.fetch_add(1, Ordering::SeqCst);
        }
    }
}

struct PushService {
    probe: PushProbe,
}

impl PushService {
    fn new(probe: PushProbe) -> Self {
        Self { probe }
    }
}

impl OutletService for PushService {
    fn name(&self) -> &str {
        "push"
    }

    fn validate_target(&self, target: &OutletTarget) -> Result<(), OutletError> {
        for (k, _) in &target.params {
            if k != "channel" {
                return Err(OutletError::Permanent {
                    code: "invalid_target",
                    reason: format!("outlet.target.{k}: unknown field"),
                });
            }
        }
        if target.str_param("channel").is_none() {
            return Err(OutletError::Permanent {
                code: "invalid_target",
                reason: "outlet.target.channel: must be a non-empty string".into(),
            });
        }
        Ok(())
    }

    fn open_sink<'a>(
        &'a self,
        open: &'a StreamOpen,
    ) -> BoxFuture<'a, Result<Box<dyn OutletSink>, OutletError>> {
        Box::pin(async move {
            Ok(Box::new(PushSink {
                probe: self.probe.clone(),
                attempt_id: open.attempt_id.clone(),
            }) as Box<dyn OutletSink>)
        })
    }
}

struct PushSink {
    probe: PushProbe,
    attempt_id: String,
}

impl OutletSink for PushSink {
    fn send<'a>(&'a mut self, event: OutletEvent) -> BoxFuture<'a, Result<(), OutletError>> {
        Box::pin(async move {
            self.probe.first_frame_started.notify_waiters();
            let mut guard = DropGuard {
                armed: true,
                counter: Arc::clone(&self.probe.in_flight_cancelled),
            };
            if !self.probe.frame_delay.is_zero() {
                tokio::time::sleep(self.probe.frame_delay).await;
            }
            guard.armed = false;
            if self.probe.fail_intermediate_sends.load(Ordering::SeqCst) {
                return Err(OutletError::Retryable {
                    reason: "transient intermediate frame error".into(),
                });
            }
            let detail = match &event {
                OutletEvent::Delta(s) => s.clone(),
                OutletEvent::Reasoning(s) => s.clone(),
                OutletEvent::Tool(t) => format!("{}:{}", t.name, t.status),
                OutletEvent::Plan(p) => p.text.clone(),
            };
            self.probe.completed_frames.lock().unwrap().push((
                self.attempt_id.clone(),
                event.kind_tag().to_owned(),
                detail,
            ));
            Ok(())
        })
    }

    fn finish<'a>(
        &'a mut self,
        body: &'a CallbackBody,
    ) -> BoxFuture<'a, Result<TerminalReceipt, OutletError>> {
        Box::pin(async move {
            let call_n = self.probe.finish_calls.fetch_add(1, Ordering::SeqCst) + 1;
            if !self.probe.finish_delay.is_zero() {
                tokio::time::sleep(self.probe.finish_delay).await;
            }
            if self.probe.permanent_reject.load(Ordering::SeqCst) {
                return Err(OutletError::Permanent {
                    code: "sink_rejected",
                    reason: "push sink rejected target".into(),
                });
            }
            let prev = self.probe.transient_failures_left.fetch_update(
                Ordering::SeqCst,
                Ordering::SeqCst,
                |v| {
                    if v > 0 { Some(v - 1) } else { None }
                },
            );
            if prev.is_ok() {
                return Err(OutletError::Retryable {
                    reason: format!("transient push 503 on call {call_n}"),
                });
            }
            self.probe
                .received_terminals
                .lock()
                .unwrap()
                .push(body.clone());
            Ok(TerminalReceipt {
                canonical: None,
                external_id: Some(format!("push-ack-{call_n}")),
                dropped_events: 0,
                terminal_attempts: 1,
            })
        })
    }

    fn abort(self: Box<Self>) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            self.probe.abort_count.fetch_add(1, Ordering::SeqCst);
        })
    }
}

#[derive(Clone)]
struct RecordedPost {
    body: Value,
    verified: bool,
}

#[derive(Clone)]
struct ServerState {
    posts: Arc<Mutex<Vec<RecordedPost>>>,
    statuses: Arc<Mutex<VecDeque<u16>>>,
    default_status: Arc<AtomicU32>,
    location: Arc<Mutex<Option<String>>>,
    delay: Arc<Mutex<Duration>>,
}

struct LoopbackServer {
    url: String,
    secret: String,
    posts: Arc<Mutex<Vec<RecordedPost>>>,
    statuses: Arc<Mutex<VecDeque<u16>>>,
    default_status: Arc<AtomicU32>,
    location: Arc<Mutex<Option<String>>>,
    delay: Arc<Mutex<Duration>>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl LoopbackServer {
    async fn start() -> Self {
        let posts = Arc::new(Mutex::new(Vec::new()));
        let statuses = Arc::new(Mutex::new(VecDeque::new()));
        let default_status = Arc::new(AtomicU32::new(200));
        let location = Arc::new(Mutex::new(None));
        let delay = Arc::new(Mutex::new(Duration::ZERO));
        let state = ServerState {
            posts: Arc::clone(&posts),
            statuses: Arc::clone(&statuses),
            default_status: Arc::clone(&default_status),
            location: Arc::clone(&location),
            delay: Arc::clone(&delay),
        };
        let app = Router::new()
            .route(
                "/callback",
                post(
                    |State(state): State<ServerState>, headers: HeaderMap, raw: Bytes| async move {
                        let verified = verify_digest_proof(
                            TEST_SECRET,
                            &raw,
                            headers.get(TIMESTAMP_HEADER).and_then(|v| v.to_str().ok()),
                            headers.get(DIGEST_HEADER).and_then(|v| v.to_str().ok()),
                            now_seconds(),
                        );
                        let d = *state.delay.lock().unwrap();
                        if !d.is_zero() {
                            tokio::time::sleep(d).await;
                        }
                        let status = state
                            .statuses
                            .lock()
                            .unwrap()
                            .pop_front()
                            .unwrap_or_else(|| state.default_status.load(Ordering::SeqCst) as u16);
                        let loc = state.location.lock().unwrap().clone();
                        let body = serde_json::from_slice(&raw).unwrap_or(Value::Null);
                        state
                            .posts
                            .lock()
                            .unwrap()
                            .push(RecordedPost { body, verified });
                        let code = if verified { status } else { 403 };
                        let mut resp: Response =
                            (StatusCode::from_u16(code).unwrap(), "ok").into_response();
                        if let Some(loc) = loc {
                            resp.headers_mut()
                                .insert(header::LOCATION, HeaderValue::from_str(&loc).unwrap());
                        }
                        resp
                    },
                ),
            )
            .with_state(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            url: format!("http://{addr}/callback"),
            secret: TEST_SECRET.to_owned(),
            posts,
            statuses,
            default_status,
            location,
            delay,
            task,
        }
    }

    fn script(&self, codes: &[u16]) {
        *self.statuses.lock().unwrap() = codes.iter().copied().collect();
    }

    fn set_default_status(&self, code: u16) {
        self.default_status.store(u32::from(code), Ordering::SeqCst);
    }

    fn set_location(&self, loc: &str) {
        *self.location.lock().unwrap() = Some(loc.to_owned());
    }

    fn set_delay(&self, d: Duration) {
        *self.delay.lock().unwrap() = d;
    }

    fn posts(&self) -> Vec<RecordedPost> {
        self.posts.lock().unwrap().clone()
    }
}

fn push_target(channel: &str) -> OutletTarget {
    let mut params = Map::new();
    params.insert("channel".into(), Value::String(channel.into()));
    OutletTarget::new("push", params)
}

#[derive(Clone, Copy)]
enum ConformanceBackend {
    Sse,
    Push,
    Callback,
}

const ALL_BACKENDS: [ConformanceBackend; 3] = [
    ConformanceBackend::Sse,
    ConformanceBackend::Push,
    ConformanceBackend::Callback,
];

struct BackendHarness {
    registry: OutletRegistry,
    target: OutletTarget,
    streams: Streams,
    outlet_id: String,
    push_probe: PushProbe,
    callback_server: LoopbackServer,
}

async fn setup_backend(backend: ConformanceBackend, knobs: StreamKnobs) -> BackendHarness {
    let streams = Streams::memory();
    let outlet_id = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let push_probe = PushProbe::new();
    let callback_server = LoopbackServer::start().await;

    let mut registry = OutletRegistry::with_sse(knobs, streams.clone());
    registry.register(Arc::new(PushService::new(push_probe.clone())));
    registry.register(Arc::new(CallbackService::new(
        callback_server.url.clone(),
        callback_server.secret.clone(),
        false,
    )));

    let target = match backend {
        ConformanceBackend::Sse => OutletTarget::sse(&outlet_id),
        ConformanceBackend::Push => push_target("chan-1"),
        ConformanceBackend::Callback => OutletTarget::callback(),
    };

    BackendHarness {
        registry,
        target,
        streams,
        outlet_id,
        push_probe,
        callback_server,
    }
}

fn open_for(
    target: OutletTarget,
    attempt_id: &str,
    envelope_report_plan: Option<bool>,
) -> StreamOpen {
    StreamOpen {
        agent_id: "agent-1".into(),
        session_id: "sess-1".into(),
        interface_id: "web".into(),
        attempt_id: attempt_id.into(),
        target,
        envelope_report_plan,
    }
}

#[tokio::test]
async fn conformance_1_strict_fifo_ordering_across_all_backends() {
    for backend in ALL_BACKENDS {
        let h = setup_backend(backend, fast_knobs()).await;
        let mut live = h.streams.subscribe(&h.outlet_id).await.unwrap();

        let stream = h
            .registry
            .open_stream(
                open_for(h.target.clone(), "att-fifo", None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let em = stream.emitter();
        em.emit(OutletEvent::Delta("chunk-1".into()));
        em.emit(OutletEvent::Reasoning("think-1".into()));
        em.emit(OutletEvent::Tool(ToolEvent {
            name: "web_search".into(),
            status: "ok".into(),
            detail: Some("2 hits".into()),
        }));
        em.emit(OutletEvent::Plan(make_plan(
            "agent-1",
            "msg-fifo",
            "att-fifo",
            "Searching web",
        )));

        let receipt = stream
            .finish(make_body("agent-1", "msg-fifo", "final reply"))
            .await
            .unwrap();
        assert_eq!(receipt.dropped_events, 0);
        assert_eq!(receipt.terminal_attempts, 1);

        match backend {
            ConformanceBackend::Sse => {
                assert_eq!(
                    receipt
                        .canonical
                        .as_ref()
                        .and_then(|b| b.reply_text.as_deref()),
                    Some("final reply")
                );
                assert!(receipt.external_id.is_some());

                let mut live_kinds = Vec::new();
                let mut delta_corr = Vec::new();
                while let Ok(Some(sig)) =
                    tokio::time::timeout(Duration::from_millis(20), live.recv()).await
                {
                    match sig {
                        LiveSignal::Delta {
                            generation_id,
                            kind,
                            ..
                        } => {
                            live_kinds.push(kind);
                            delta_corr.push(generation_id);
                        }
                        LiveSignal::DurableWake { kind, .. } => live_kinds.push(kind),
                    }
                }
                assert_eq!(
                    live_kinds,
                    vec!["delta", "reasoning", "tool", "plan", "reply"]
                );
                // Intermediate ephemeral deltas correlate by attempt_id (#37).
                assert_eq!(delta_corr, vec!["att-fifo", "att-fifo", "att-fifo"]);

                let stored = h.streams.read(&h.outlet_id, "0-0").await.unwrap();
                assert_eq!(stored.len(), 2);
                assert_eq!(stored[0].kind, "plan");
                assert_eq!(stored[1].kind, "reply");
                assert_eq!(stored[1].payload["generationId"], json!("msg-fifo"));
            }
            ConformanceBackend::Push => {
                assert_eq!(receipt.canonical, None);
                assert_eq!(
                    h.push_probe.frame_kinds(),
                    vec!["delta", "reasoning", "tool", "plan"]
                );
                let terminals = h.push_probe.received_terminals.lock().unwrap();
                assert_eq!(terminals.len(), 1);
                assert_eq!(terminals[0].reply_text.as_deref(), Some("final reply"));
            }
            ConformanceBackend::Callback => {
                assert_eq!(receipt.canonical, None);
                let posts = h.callback_server.posts();
                assert_eq!(posts.len(), 2);
                assert!(posts.iter().all(|p| p.verified));
                assert_eq!(posts[0].body["event"], json!("working-lines"));
                assert_eq!(posts[0].body["text"], json!("Searching web"));
                assert_eq!(posts[1].body["replyText"], json!("final reply"));
                assert_eq!(posts[1].body["generationId"], json!("msg-fifo"));
            }
        }
    }
}

#[tokio::test]
async fn conformance_2_slow_consumer_backpressure_and_inflight_flush_safety() {
    // Part A: Producer never blocks; excess frames drop cleanly and finish completes within flush_timeout.
    let probe = PushProbe::new().with_frame_delay(Duration::from_millis(50));
    let mut knobs = fast_knobs();
    knobs.channel_capacity = 8;
    knobs.flush_timeout = Duration::from_millis(60);
    let mut reg = OutletRegistry::new(knobs);
    reg.register(Arc::new(PushService::new(probe.clone())));

    let stream = reg
        .open_stream(
            open_for(push_target("slow"), "att-slow", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let em = stream.emitter();

    let produce_start = Instant::now();
    for i in 0..200 {
        em.emit(OutletEvent::Delta(format!("tok-{i}")));
    }
    let produce_elapsed = produce_start.elapsed();
    assert!(
        produce_elapsed < Duration::from_millis(20),
        "emit must never block: {produce_elapsed:?}"
    );
    assert!(em.dropped_events() >= 190);

    let finish_start = Instant::now();
    let receipt = stream
        .finish(make_body("agent-1", "msg-slow", "done"))
        .await
        .unwrap();
    let finish_elapsed = finish_start.elapsed();

    assert!(
        finish_elapsed < Duration::from_millis(180),
        "finish exceeded flush_timeout budget: {finish_elapsed:?}"
    );
    assert!(receipt.dropped_events >= 190);
    assert_eq!(probe.received_terminals.lock().unwrap().len(), 1);

    // Part B: An in-flight send that started before finish() completes without mid-frame
    // cancellation even when its write duration exceeds flush_timeout, while queued frames
    // behind it are shed once the deadline has passed.
    let inflight_probe = PushProbe::new().with_frame_delay(Duration::from_millis(80));
    let mut knobs_b = fast_knobs();
    knobs_b.flush_timeout = Duration::from_millis(20);
    let mut reg_b = OutletRegistry::new(knobs_b);
    reg_b.register(Arc::new(PushService::new(inflight_probe.clone())));

    let stream_b = reg_b
        .open_stream(
            open_for(push_target("inflight"), "att-in", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let notified = inflight_probe.first_frame_started.notified();
    stream_b
        .emitter()
        .emit(OutletEvent::Delta("frame-1".into()));
    stream_b
        .emitter()
        .emit(OutletEvent::Delta("frame-2".into()));
    notified.await;

    let receipt_b = stream_b
        .finish(make_body("agent-1", "msg-in", "ok"))
        .await
        .unwrap();
    assert_eq!(receipt_b.dropped_events, 1);
    assert_eq!(inflight_probe.in_flight_cancelled.load(Ordering::SeqCst), 0);
    assert_eq!(inflight_probe.frame_kinds(), vec!["delta"]);
}

#[tokio::test]
async fn conformance_3_cancellation_aborts_active_streaming_and_retry_backoff() {
    // Part A: Cancel during active streaming before finish().
    {
        let probe = PushProbe::new().with_frame_delay(Duration::from_millis(200));
        let mut reg = OutletRegistry::new(fast_knobs());
        reg.register(Arc::new(PushService::new(probe.clone())));

        let cancel = CancellationToken::new();
        let stream = reg
            .open_stream(open_for(push_target("ch"), "att-c1", None), cancel.clone())
            .await
            .unwrap();
        let notified = probe.first_frame_started.notified();
        stream.emitter().emit(OutletEvent::Delta("partial".into()));
        notified.await;

        cancel.cancel();
        let err = stream
            .finish(make_body("agent-1", "msg-c1", "never"))
            .await
            .unwrap_err();
        assert_eq!(err, OutletError::Cancelled);
        assert_eq!(probe.abort_count.load(Ordering::SeqCst), 1);
        assert!(probe.received_terminals.lock().unwrap().is_empty());
    }

    // Part B: Cancel during terminal retry backoff.
    {
        let probe = PushProbe::new()
            .with_finish_delay(Duration::from_millis(10))
            .with_transient_failures(10);
        let mut knobs = fast_knobs();
        knobs.backoff_base = Duration::from_millis(800);
        let mut reg = OutletRegistry::new(knobs);
        reg.register(Arc::new(PushService::new(probe.clone())));

        let cancel = CancellationToken::new();
        let c2 = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(35)).await;
            c2.cancel();
        });

        let start = Instant::now();
        let stream = reg
            .open_stream(open_for(push_target("ch"), "att-c2", None), cancel)
            .await
            .unwrap();
        let err = stream
            .finish(make_body("agent-1", "msg-c2", "never"))
            .await
            .unwrap_err();
        let elapsed = start.elapsed();

        assert_eq!(err, OutletError::Cancelled);
        assert!(elapsed < Duration::from_millis(250), "elapsed={elapsed:?}");
        assert_eq!(probe.abort_count.load(Ordering::SeqCst), 1);
        assert!(probe.received_terminals.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn conformance_4_report_plan_operator_kill_switch_across_all_backends() {
    for backend in ALL_BACKENDS {
        let mut knobs = fast_knobs();
        knobs.report_plan_enabled = false;
        let h = setup_backend(backend, knobs).await;

        let stream = h
            .registry
            .open_stream(
                open_for(h.target.clone(), "att-plan", Some(true)),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let em = stream.emitter();
        em.emit(OutletEvent::Delta("hello".into()));
        em.emit(OutletEvent::Plan(make_plan(
            "agent-1",
            "msg-plan",
            "att-plan",
            "must stay hidden",
        )));
        stream
            .finish(make_body("agent-1", "msg-plan", "final"))
            .await
            .unwrap();

        match backend {
            ConformanceBackend::Sse => {
                let events = h.streams.read(&h.outlet_id, "0-0").await.unwrap();
                assert_eq!(events.len(), 1);
                assert_eq!(events[0].kind, "reply");
            }
            ConformanceBackend::Push => {
                assert_eq!(h.push_probe.frame_kinds(), vec!["delta"]);
            }
            ConformanceBackend::Callback => {
                let posts = h.callback_server.posts();
                assert_eq!(posts.len(), 1);
                assert_eq!(posts[0].body["replyText"], json!("final"));
            }
        }
    }

    // Operator enabled + envelope report_plan=Some(false) suppresses plan too.
    let h = setup_backend(ConformanceBackend::Push, fast_knobs()).await;
    let stream = h
        .registry
        .open_stream(
            open_for(h.target.clone(), "att-plan-off", Some(false)),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    stream.emitter().emit(OutletEvent::Plan(make_plan(
        "agent-1",
        "m",
        "att-plan-off",
        "hidden",
    )));
    stream
        .finish(make_body("agent-1", "m", "final"))
        .await
        .unwrap();
    assert!(h.push_probe.frame_kinds().is_empty());
}

#[tokio::test]
async fn conformance_5_retryable_recovers_and_exhausts_across_push_and_callback() {
    // Push: transient failures recover on attempt 2 (terminal_attempts == 2).
    {
        let probe = PushProbe::new().with_transient_failures(1);
        let mut reg = OutletRegistry::new(fast_knobs());
        reg.register(Arc::new(PushService::new(probe.clone())));

        let stream = reg
            .open_stream(
                open_for(push_target("ch"), "att-r1", None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let receipt = stream
            .finish(make_body("agent-1", "msg-r1", "recovered"))
            .await
            .unwrap();
        assert_eq!(receipt.terminal_attempts, 2);
        assert_eq!(probe.finish_calls.load(Ordering::SeqCst), 2);
    }

    // Push: exceeding knobs.attempts returns OutletError::Exhausted.
    {
        let probe = PushProbe::new().with_transient_failures(5);
        let mut reg = OutletRegistry::new(fast_knobs());
        reg.register(Arc::new(PushService::new(probe.clone())));

        let stream = reg
            .open_stream(
                open_for(push_target("ch"), "att-r2", None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let err = stream
            .finish(make_body("agent-1", "msg-r2", "nope"))
            .await
            .unwrap_err();
        assert!(
            matches!(err, OutletError::Exhausted { attempts: 3, .. }),
            "{err:?}"
        );
        assert!(err.is_retryable());
        assert_eq!(probe.finish_calls.load(Ordering::SeqCst), 3);
    }

    // Callback: 500 -> 429 -> 200 recovers on attempt 3 with fresh valid Digest proof each attempt.
    {
        let srv = LoopbackServer::start().await;
        srv.script(&[500, 429, 200]);
        let mut reg = OutletRegistry::new(fast_knobs());
        reg.register(Arc::new(CallbackService::new(
            srv.url.clone(),
            srv.secret.clone(),
            false,
        )));

        let stream = reg
            .open_stream(
                open_for(OutletTarget::callback(), "att-cb1", None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let receipt = stream
            .finish(make_body("agent-1", "msg-cb1", "ok"))
            .await
            .unwrap();
        assert_eq!(receipt.terminal_attempts, 3);
        let posts = srv.posts();
        assert_eq!(posts.len(), 3);
        assert!(posts.iter().all(|p| p.verified));
    }

    // Callback: per-attempt timeout triggers retry and Exhausted.
    {
        let srv = LoopbackServer::start().await;
        srv.set_delay(Duration::from_millis(250));
        let mut knobs = fast_knobs();
        knobs.attempts = 2;
        knobs.attempt_timeout = Duration::from_millis(50);
        let mut reg = OutletRegistry::new(knobs);
        reg.register(Arc::new(CallbackService::new(
            srv.url.clone(),
            srv.secret.clone(),
            false,
        )));

        let stream = reg
            .open_stream(
                open_for(OutletTarget::callback(), "att-cb-to", None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let err = stream
            .finish(make_body("agent-1", "msg-cb-to", "timeout"))
            .await
            .unwrap_err();
        assert!(
            matches!(err, OutletError::Exhausted { attempts: 2, .. }),
            "{err:?}"
        );
    }
}

#[tokio::test]
async fn conformance_6_permanent_errors_stop_at_attempt_1_and_never_leak_secrets() {
    // Push permanent rejection stops on attempt 1.
    {
        let probe = PushProbe::new().with_permanent_reject();
        let mut reg = OutletRegistry::new(fast_knobs());
        reg.register(Arc::new(PushService::new(probe.clone())));

        let stream = reg
            .open_stream(
                open_for(push_target("ch"), "att-p1", None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let err = stream
            .finish(make_body("agent-1", "msg-p1", "nope"))
            .await
            .unwrap_err();
        assert!(err.is_permanent());
        assert_eq!(probe.finish_calls.load(Ordering::SeqCst), 1);
    }

    // SSE missing outletId fails at open_stream with Permanent; invalid target fails validate_target.
    {
        let streams = Streams::memory();
        let mut reg = OutletRegistry::new(fast_knobs());
        reg.register(Arc::new(SseService::new(streams)));
        assert!(reg.contains("sse"));

        let missing_id_err = reg
            .open_stream(
                open_for(OutletTarget::new("sse", Map::new()), "att-sse-noid", None),
                CancellationToken::new(),
            )
            .await
            .err()
            .unwrap();
        assert!(matches!(
            missing_id_err,
            OutletError::Permanent {
                code: "missing_outlet_id",
                ..
            }
        ));

        let mut bad_params = Map::new();
        bad_params.insert("extra".into(), json!("nope"));
        let bad_target_err = reg
            .validate_target(&OutletTarget::new("sse", bad_params))
            .unwrap_err();
        assert!(matches!(
            bad_target_err,
            OutletError::Permanent {
                code: "invalid_target",
                ..
            }
        ));
    }

    // SSE StreamNotFound & AgentMismatch fail fast at open_stream without retry.
    {
        let streams = Streams::memory();
        let other_id = streams
            .register("agent-other", "sub-1", "client-1")
            .await
            .unwrap();
        let reg = OutletRegistry::with_sse(fast_knobs(), streams);

        let err_missing = reg
            .open_stream(
                open_for(OutletTarget::sse("does-not-exist"), "att-sse-404", None),
                CancellationToken::new(),
            )
            .await
            .err()
            .expect("missing stream rejected at open");
        assert!(matches!(
            err_missing,
            OutletError::Permanent {
                code: "stream_not_found",
                ..
            }
        ));

        let err_mismatch = reg
            .open_stream(
                open_for(OutletTarget::sse(&other_id), "att-sse-403", None),
                CancellationToken::new(),
            )
            .await
            .err()
            .expect("cross-agent stream rejected at open");
        assert!(matches!(
            err_mismatch,
            OutletError::Permanent {
                code: "agent_mismatch",
                ..
            }
        ));
    }

    // Callback 401, 403, and 302 redirect are Permanent on attempt 1, never follow redirects,
    // and never leak callback secret in Debug or errors.
    {
        let redirect_target = LoopbackServer::start().await;
        for status in [401u16, 403, 302] {
            let srv = LoopbackServer::start().await;
            srv.set_default_status(status);
            srv.set_location(&format!("{}?token=secret-query", redirect_target.url));
            let svc = CallbackService::new(srv.url.clone(), srv.secret.clone(), true);
            assert!(!format!("{svc:?}").contains(TEST_SECRET));
            assert_eq!(
                svc.capabilities(),
                OutletCapabilities {
                    settle_on_exhausted: true
                }
            );

            let mut reg = OutletRegistry::new(fast_knobs());
            reg.register(Arc::new(svc));

            let stream = reg
                .open_stream(
                    open_for(OutletTarget::callback(), "att-cb-refuse", None),
                    CancellationToken::new(),
                )
                .await
                .unwrap();
            let err = stream
                .finish(make_body("agent-1", "msg-cb-refuse", "x"))
                .await
                .unwrap_err();
            assert!(matches!(
                err,
                OutletError::Permanent {
                    code: "callback_refused",
                    ..
                }
            ));
            let msg = err.to_string();
            assert!(!msg.contains(TEST_SECRET));
            assert!(!msg.contains("secret-query"));
            assert_eq!(srv.posts().len(), 1);
            assert!(redirect_target.posts().is_empty());
        }
    }
}

#[tokio::test]
async fn conformance_7_sse_canonical_readback_converges_on_duplicate_generation_id() {
    let streams = Streams::memory();
    let oid = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let reg = OutletRegistry::with_sse(fast_knobs(), streams.clone());

    let s1 = reg
        .open_stream(
            open_for(OutletTarget::sse(&oid), "att-1", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let r1 = s1
        .finish(make_body("agent-1", "msg-dup", "first canonical reply"))
        .await
        .unwrap();

    let s2 = reg
        .open_stream(
            open_for(OutletTarget::sse(&oid), "att-2", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let r2 = s2
        .finish(make_body("agent-1", "msg-dup", "second divergent reply"))
        .await
        .unwrap();

    assert_eq!(r1.canonical, r2.canonical);
    assert_eq!(r1.external_id, r2.external_id);
    assert_eq!(
        r2.canonical.as_ref().and_then(|b| b.reply_text.as_deref()),
        Some("first canonical reply")
    );
}

#[tokio::test]
async fn conformance_8_zero_frame_terminal_delivery_across_all_backends() {
    for backend in ALL_BACKENDS {
        let h = setup_backend(backend, fast_knobs()).await;

        let stream = h
            .registry
            .open_stream(
                open_for(h.target.clone(), "att-zero", None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let receipt = stream
            .finish(make_failed_body(
                "agent-1",
                "msg-zero",
                "stale-envelope-dropped",
            ))
            .await
            .unwrap();
        assert_eq!(receipt.dropped_events, 0);
        assert_eq!(receipt.terminal_attempts, 1);

        match backend {
            ConformanceBackend::Sse => {
                let stored = h.streams.read(&h.outlet_id, "0-0").await.unwrap();
                assert_eq!(stored.len(), 1);
                assert_eq!(stored[0].kind, "reply");
                assert_eq!(stored[0].payload["outcome"], json!("failed-deterministic"));
            }
            ConformanceBackend::Push => {
                assert!(h.push_probe.frame_kinds().is_empty());
                let terminals = h.push_probe.received_terminals.lock().unwrap();
                assert_eq!(terminals.len(), 1);
                assert_eq!(terminals[0].outcome, Outcome::FailedDeterministic);
            }
            ConformanceBackend::Callback => {
                let posts = h.callback_server.posts();
                assert_eq!(posts.len(), 1);
                assert_eq!(posts[0].body["outcome"], json!("failed-deterministic"));
            }
        }
    }
}

#[tokio::test]
async fn conformance_9_unknown_service_rejected_before_sink_open() {
    let reg = OutletRegistry::new(fast_knobs());
    let target = OutletTarget::new("grpc-v2", Map::new());

    let val_err = reg.validate_target(&target).unwrap_err();
    assert_eq!(
        val_err,
        OutletError::UnknownService {
            service: "grpc-v2".into()
        }
    );
    assert!(!val_err.is_permanent());
    assert!(!val_err.is_retryable());

    let open_err = reg
        .open_stream(open_for(target, "att-unk", None), CancellationToken::new())
        .await
        .err()
        .unwrap();
    assert_eq!(
        open_err,
        OutletError::UnknownService {
            service: "grpc-v2".into()
        }
    );
}

#[tokio::test]
async fn conformance_10_drop_without_finish_and_explicit_abort_invoke_sink_abort() {
    let probe = PushProbe::new();
    let mut reg = OutletRegistry::new(fast_knobs());
    reg.register(Arc::new(PushService::new(probe.clone())));

    // Implicit Drop without finish()
    {
        let stream = reg
            .open_stream(
                open_for(push_target("ch"), "att-drop", None),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        stream
            .emitter()
            .emit(OutletEvent::Delta("uncommitted".into()));
    }
    tokio::time::timeout(Duration::from_millis(200), async {
        while probe.abort_count.load(Ordering::SeqCst) < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("Drop must invoke sink.abort()");

    // Explicit abort()
    let stream = reg
        .open_stream(
            open_for(push_target("ch"), "att-abort", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let lingering_em = stream.emitter();
    lingering_em.emit(OutletEvent::Delta("uncommitted".into()));
    stream.abort().await;

    assert_eq!(probe.abort_count.load(Ordering::SeqCst), 2);
    assert!(probe.received_terminals.lock().unwrap().is_empty());

    // Scenario 11 (abort leg): late emit after abort() is silently ignored.
    lingering_em.emit(OutletEvent::Delta("after-abort".into()));
    assert_eq!(lingering_em.dropped_events(), 0);
}

#[tokio::test]
async fn conformance_11_late_emit_after_finish_is_ignored_and_send_errors_are_best_effort() {
    let probe = PushProbe::new().with_intermediate_send_failures();
    let mut reg = OutletRegistry::new(fast_knobs());
    reg.register(Arc::new(PushService::new(probe.clone())));

    let stream = reg
        .open_stream(
            open_for(push_target("ch"), "att-late", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let em = stream.emitter();
    em.emit(OutletEvent::Delta("failing-send-is-best-effort".into()));

    let receipt = stream
        .finish(make_body(
            "agent-1",
            "msg-late",
            "delivered despite send err",
        ))
        .await
        .unwrap();
    assert_eq!(receipt.dropped_events, 0);
    assert_eq!(probe.received_terminals.lock().unwrap().len(), 1);

    // Late emit on lingering clone after finish() is silently ignored.
    em.emit(OutletEvent::Delta("late-after-finish".into()));
    assert_eq!(em.dropped_events(), 0);
}

#[tokio::test]
async fn conformance_12_outlet_catalog_and_descriptor_validation() {
    // Slug validation
    assert!(is_valid_service_slug("sse"));
    assert!(is_valid_service_slug("push_v2-beta"));
    assert!(!is_valid_service_slug(""));
    assert!(!is_valid_service_slug("-bad"));
    assert!(!is_valid_service_slug("BadUpper"));
    assert!(!is_valid_service_slug(&"a".repeat(65)));

    // OutletDescriptor helpers
    let def = OutletDescriptor::default_sse();
    assert_eq!(def.service, DEFAULT_OUTLET_SERVICE);
    assert_eq!(def.outlet_id(), None);
    let with_id = OutletDescriptor::sse_with_id("out-1");
    assert_eq!(with_id.outlet_id(), Some("out-1"));
    assert_eq!(with_id.to_target().outlet_id(), Some("out-1"));

    // Default catalog includes sse only and validates outletId bounds.
    let default_cat = OutletCatalog::from_json(None).unwrap();
    assert!(default_cat.contains("sse"));
    assert!(!default_cat.contains("push"));
    assert!(
        default_cat
            .validate(&OutletDescriptor::default_sse())
            .is_ok()
    );
    assert!(
        default_cat
            .validate(&OutletDescriptor::sse_with_id("out-1"))
            .is_ok()
    );

    let too_long = "x".repeat(OUTLET_ID_MAX + 1);
    let err_long = default_cat
        .validate(&OutletDescriptor::sse_with_id(too_long))
        .unwrap_err();
    assert!(
        err_long.starts_with("outlet.target.outletId:"),
        "{err_long}"
    );

    let err_blank = default_cat
        .validate(&OutletDescriptor::sse_with_id("   "))
        .unwrap_err();
    assert!(
        err_blank.starts_with("outlet.target.outletId:"),
        "{err_blank}"
    );

    let mut bad_sse_target = Map::new();
    bad_sse_target.insert("url".into(), json!("https://evil.example"));
    let err_unknown_key = default_cat
        .validate(&OutletDescriptor {
            service: "sse".into(),
            target: bad_sse_target,
        })
        .unwrap_err();
    assert!(
        err_unknown_key.starts_with("outlet.target.url:"),
        "{err_unknown_key}"
    );

    let err_unknown_svc = default_cat
        .validate(&OutletDescriptor {
            service: "push".into(),
            target: Map::new(),
        })
        .unwrap_err();
    assert!(
        err_unknown_svc.starts_with("outlet.service:"),
        "{err_unknown_svc}"
    );

    // Explicit empty string OUTLET_CATALOG_JSON is rejected; [] is valid.
    assert!(OutletCatalog::from_json(Some("")).is_err());
    assert!(OutletCatalog::from_json(Some("[]")).is_ok());

    // Duplicate service or SSRF url target keys rejected in OUTLET_CATALOG_JSON.
    assert!(OutletCatalog::from_json(Some(r#"[{"service":"sse"}]"#)).is_err());
    assert!(
        OutletCatalog::from_json(Some(r#"[{"service":"push","requiredTargetKeys":["url"]}]"#))
            .is_err()
    );

    // Valid custom catalog entry from OUTLET_CATALOG_JSON
    let json_cat = OutletCatalog::from_json(Some(
        r#"[{"service":"push","requiredTargetKeys":["channel"],"optionalTargetKeys":["threadId"]}]"#,
    ))
    .unwrap();
    assert!(json_cat.contains("sse"));
    assert!(json_cat.contains("push"));

    let mut push_ok = Map::new();
    push_ok.insert("channel".into(), json!("ch-1"));
    assert!(
        json_cat
            .validate(&OutletDescriptor {
                service: "push".into(),
                target: push_ok,
            })
            .is_ok()
    );

    let err_missing_req = json_cat
        .validate(&OutletDescriptor {
            service: "push".into(),
            target: Map::new(),
        })
        .unwrap_err();
    assert!(
        err_missing_req.starts_with("outlet.target.channel:"),
        "{err_missing_req}"
    );

    // OutletCatalog::from_registry equivalence across SseService, CallbackService, PushService
    let mut reg = OutletRegistry::with_sse(StreamKnobs::default(), Streams::memory());
    reg.register(Arc::new(PushService::new(PushProbe::new())));
    reg.register(Arc::new(CallbackService::new(
        "http://127.0.0.1:1/cb",
        TEST_SECRET,
        false,
    )));
    let reg_cat = reg.catalog();
    assert!(reg_cat.contains("sse"));
    assert!(reg_cat.contains("push"));
    assert!(reg_cat.contains("callback"));

    assert!(reg_cat.validate(&OutletDescriptor::default_sse()).is_ok());
    assert!(
        reg_cat
            .validate(&OutletDescriptor {
                service: "callback".into(),
                target: Map::new(),
            })
            .is_ok()
    );
    let mut bad_cb = Map::new();
    bad_cb.insert("url".into(), json!("https://ssrf.example"));
    let err_cb = reg_cat
        .validate(&OutletDescriptor {
            service: "callback".into(),
            target: bad_cb,
        })
        .unwrap_err();
    assert!(err_cb.starts_with("outlet.target.url:"), "{err_cb}");

    // StreamKnobs defaults & worst_case
    let def_knobs = StreamKnobs::default();
    assert_eq!(def_knobs.attempts, OUTLET_ATTEMPTS_DEFAULT);
    assert_eq!(
        def_knobs.attempt_timeout,
        Duration::from_millis(OUTLET_ATTEMPT_TIMEOUT_MS_DEFAULT)
    );
    assert_eq!(
        def_knobs.backoff_base,
        Duration::from_millis(OUTLET_BACKOFF_BASE_MS_DEFAULT)
    );
    assert_eq!(
        def_knobs.flush_timeout,
        Duration::from_millis(OUTLET_FLUSH_TIMEOUT_MS_DEFAULT)
    );
    assert_eq!(def_knobs.channel_capacity, OUTLET_CHANNEL_CAPACITY_DEFAULT);
    assert!(def_knobs.report_plan_enabled);
    // 250ms flush + 3 * 5000ms + (1+2) * 200ms = 15850ms
    assert_eq!(def_knobs.worst_case(), Duration::from_millis(15_850));
}

#[tokio::test]
async fn conformance_13_sse_sink_uses_lean_delta_publisher_without_refreshing_ttl() {
    let streams = Streams::memory()
        .with_ttls(Duration::from_millis(120), Duration::from_secs(60))
        .unwrap();
    let other_id = streams
        .register("agent-other", "sub-1", "client-1")
        .await
        .unwrap();
    let oid = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let reg = OutletRegistry::with_sse(fast_knobs(), streams.clone());

    // Open-time validation rejects unknown and cross-agent outlets permanently.
    let err_missing = reg
        .open_stream(
            open_for(OutletTarget::sse("missing-outlet"), "att-13-404", None),
            CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
    assert!(matches!(
        err_missing,
        OutletError::Permanent {
            code: "stream_not_found",
            ..
        }
    ));
    let err_mismatch = reg
        .open_stream(
            open_for(OutletTarget::sse(&other_id), "att-13-403", None),
            CancellationToken::new(),
        )
        .await
        .err()
        .unwrap();
    assert!(matches!(
        err_mismatch,
        OutletError::Permanent {
            code: "agent_mismatch",
            ..
        }
    ));

    // Ephemeral chunks travel through the lean publisher without refreshing TTL.
    let mut live = streams.subscribe(&oid).await.unwrap();
    let stream = reg
        .open_stream(
            open_for(OutletTarget::sse(&oid), "att-13-lean", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let em = stream.emitter();
    tokio::time::sleep(Duration::from_millis(70)).await;
    em.emit(OutletEvent::Delta("chunk".into()));
    em.emit(OutletEvent::Reasoning("thought".into()));
    em.emit(OutletEvent::Tool(ToolEvent {
        name: "lookup".into(),
        status: "ok".into(),
        detail: None,
    }));

    let mut kinds = Vec::new();
    for _ in 0..3 {
        let sig = tokio::time::timeout(Duration::from_secs(1), live.recv())
            .await
            .unwrap()
            .unwrap();
        match sig {
            LiveSignal::Delta {
                generation_id,
                kind,
                ..
            } => {
                assert_eq!(generation_id, "att-13-lean");
                kinds.push(kind);
            }
            LiveSignal::DurableWake { .. } => panic!("ephemeral event emitted durable wake"),
        }
    }
    assert_eq!(kinds, vec!["delta", "reasoning", "tool"]);

    tokio::time::sleep(Duration::from_millis(70)).await;
    // Total elapsed >= 140ms > 120ms TTL: lean publisher did not refresh registration TTL.
    assert_eq!(
        streams.registered_agent(&oid).await.unwrap(),
        None,
        "SseSink ephemeral delta publishing must not refresh registration TTL"
    );
    stream.abort().await;

    // Fresh outlet still delivers ephemeral deltas, durable Plan, and terminal reply.
    let fresh = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let mut fresh_live = streams.subscribe(&fresh).await.unwrap();
    let fresh_stream = reg
        .open_stream(
            open_for(OutletTarget::sse(&fresh), "att-13-full", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let fresh_em = fresh_stream.emitter();
    fresh_em.emit(OutletEvent::Delta("hi".into()));
    fresh_em.emit(OutletEvent::Reasoning("think".into()));
    fresh_em.emit(OutletEvent::Tool(ToolEvent {
        name: "fetch".into(),
        status: "ok".into(),
        detail: None,
    }));
    fresh_em.emit(OutletEvent::Plan(make_plan(
        "agent-1",
        "msg-13",
        "att-13-full",
        "Working",
    )));
    let receipt = fresh_stream
        .finish(make_body("agent-1", "msg-13", "done"))
        .await
        .unwrap();
    assert!(receipt.external_id.is_some());

    let mut seen = Vec::new();
    while let Ok(Some(sig)) =
        tokio::time::timeout(Duration::from_millis(50), fresh_live.recv()).await
    {
        match sig {
            LiveSignal::Delta { kind, .. } | LiveSignal::DurableWake { kind, .. } => {
                seen.push(kind)
            }
        }
    }
    assert_eq!(seen, vec!["delta", "reasoning", "tool", "plan", "reply"]);
    let stored = streams.read(&fresh, "0-0").await.unwrap();
    assert_eq!(stored.len(), 2);
    assert_eq!(stored[0].kind, "plan");
    assert_eq!(stored[1].kind, "reply");
}

#[tokio::test]
async fn conformance_14_sse_coalesces_delta_and_reasoning_with_strict_ordering() {
    let streams = Streams::memory();
    let oid = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let mut live = streams.subscribe(&oid).await.unwrap();
    let mut knobs = fast_knobs();
    knobs.channel_capacity = 64;
    let reg = OutletRegistry::with_sse(knobs, streams.clone());

    let stream = reg
        .open_stream(
            open_for(OutletTarget::sse(&oid), "att-14-order", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let em = stream.emitter();

    let delta_burst: Vec<String> = (0..10).map(|i| format!("d{i}-")).collect();
    for chunk in &delta_burst {
        em.emit(OutletEvent::Delta(chunk.clone()));
    }
    let reasoning_burst: Vec<String> = (0..10).map(|i| format!("r{i}-")).collect();
    for chunk in &reasoning_burst {
        em.emit(OutletEvent::Reasoning(chunk.clone()));
    }
    em.emit(OutletEvent::Delta("before-tool".into()));
    em.emit(OutletEvent::Tool(ToolEvent {
        name: "search".into(),
        status: "ok".into(),
        detail: None,
    }));
    em.emit(OutletEvent::Delta("before-plan".into()));
    em.emit(OutletEvent::Plan(make_plan(
        "agent-1",
        "msg-14",
        "att-14-order",
        "Planning",
    )));
    em.emit(OutletEvent::Delta("before-finish".into()));

    let receipt = stream
        .finish(make_body("agent-1", "msg-14", "done"))
        .await
        .unwrap();
    assert_eq!(receipt.dropped_events, 0);

    let mut segments: Vec<(String, String, usize)> = Vec::new();
    while let Ok(Some(sig)) = tokio::time::timeout(Duration::from_millis(50), live.recv()).await {
        let (kind, text) = match sig {
            LiveSignal::Delta {
                generation_id,
                kind,
                text,
            } => {
                assert_eq!(generation_id, "att-14-order");
                (kind, text)
            }
            LiveSignal::DurableWake { kind, .. } => (kind, String::new()),
        };
        if let Some(last) = segments.last_mut()
            && last.0 == kind
        {
            last.1.push_str(&text);
            last.2 += 1;
        } else {
            segments.push((kind, text, 1));
        }
    }

    let kinds: Vec<&str> = segments.iter().map(|(k, _, _)| k.as_str()).collect();
    assert_eq!(
        kinds,
        vec![
            "delta",
            "reasoning",
            "delta",
            "tool",
            "delta",
            "plan",
            "delta",
            "reply"
        ]
    );
    assert_eq!(segments[0].1, delta_burst.concat());
    assert!(
        segments[0].2 < delta_burst.len(),
        "expected delta burst to coalesce into fewer than {} frames, got {}",
        delta_burst.len(),
        segments[0].2
    );
    assert_eq!(segments[1].1, reasoning_burst.concat());
    assert!(
        segments[1].2 < reasoning_burst.len(),
        "expected reasoning burst to coalesce into fewer than {} frames, got {}",
        reasoning_burst.len(),
        segments[1].2
    );
    assert_eq!(segments[2].1, "before-tool");
    assert_eq!(segments[4].1, "before-plan");
    assert_eq!(segments[6].1, "before-finish");
}

#[tokio::test]
async fn conformance_15_sse_coalesce_timer_and_abort_drop() {
    let streams = Streams::memory();
    let oid = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let mut live = streams.subscribe(&oid).await.unwrap();
    let reg = OutletRegistry::with_sse(fast_knobs(), streams.clone());

    // Lone/trailing chunk is buffered briefly, then flushes once the coalescing window elapses.
    let stream = reg
        .open_stream(
            open_for(OutletTarget::sse(&oid), "att-15-timer", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let em = stream.emitter();
    em.emit(OutletEvent::Delta("trailing-only".into()));
    assert!(
        tokio::time::timeout(Duration::from_millis(15), live.recv())
            .await
            .is_err(),
        "lone chunk should wait for the coalescing window before publishing"
    );
    let sig = tokio::time::timeout(Duration::from_millis(500), live.recv())
        .await
        .expect("lone chunk must flush when the coalescing window elapses")
        .expect("live channel stayed open");
    assert!(matches!(
        sig,
        LiveSignal::Delta {
            ref generation_id,
            ref kind,
            ref text,
        } if generation_id == "att-15-timer" && kind == "delta" && text == "trailing-only"
    ));

    // Explicit abort drops buffered text without publishing or delaying shutdown.
    em.emit(OutletEvent::Delta("dropped-on-abort".into()));
    tokio::time::sleep(Duration::from_millis(5)).await;
    let abort_start = Instant::now();
    stream.abort().await;
    assert!(
        abort_start.elapsed() < Duration::from_millis(50),
        "abort should not block waiting for coalescing window"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), live.recv())
            .await
            .is_err(),
        "aborted stream must drop buffered ephemeral text without publishing"
    );

    // Token cancellation drops buffered text without publishing or delaying shutdown.
    let cancel = CancellationToken::new();
    let stream2 = reg
        .open_stream(
            open_for(OutletTarget::sse(&oid), "att-15-cancel", None),
            cancel.clone(),
        )
        .await
        .unwrap();
    stream2
        .emitter()
        .emit(OutletEvent::Delta("dropped-on-cancel".into()));
    tokio::time::sleep(Duration::from_millis(5)).await;
    let cancel_start = Instant::now();
    cancel.cancel();
    let err = stream2
        .finish(make_body("agent-1", "msg-15-cancel", "never"))
        .await
        .unwrap_err();
    assert_eq!(err, OutletError::Cancelled);
    assert!(
        cancel_start.elapsed() < Duration::from_millis(50),
        "cancel should not block waiting for coalescing window"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), live.recv())
            .await
            .is_err(),
        "cancelled stream must drop buffered ephemeral text without publishing"
    );
}

#[tokio::test]
async fn conformance_16_sse_coalesce_max_bytes_and_zero_window() {
    // Part A: A chunk exceeding coalesce_max_bytes flushes immediately without waiting for the timer.
    let streams = Streams::memory();
    let oid = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let mut live = streams.subscribe(&oid).await.unwrap();
    let mut reg_long = OutletRegistry::new(fast_knobs());
    reg_long.register(Arc::new(
        SseService::new(streams.clone()).with_coalesce_window(Duration::from_secs(5)),
    ));

    let stream = reg_long
        .open_stream(
            open_for(OutletTarget::sse(&oid), "att-16-cap", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let big = "x".repeat(DEFAULT_COALESCE_MAX_BYTES + 1);
    stream.emitter().emit(OutletEvent::Delta(big.clone()));

    let sig = tokio::time::timeout(Duration::from_millis(250), live.recv())
        .await
        .expect("chunk exceeding coalesce_max_bytes must flush immediately")
        .expect("live channel stayed open");
    assert!(matches!(
        sig,
        LiveSignal::Delta {
            ref generation_id,
            ref kind,
            ref text,
        } if generation_id == "att-16-cap" && kind == "delta" && text == &big
    ));
    stream.abort().await;

    // Exact-boundary DEFAULT_COALESCE_MAX_BYTES also flushes immediately without waiting for the timer.
    let stream_exact = reg_long
        .open_stream(
            open_for(OutletTarget::sse(&oid), "att-16-exact", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let exact = "y".repeat(DEFAULT_COALESCE_MAX_BYTES);
    stream_exact
        .emitter()
        .emit(OutletEvent::Delta(exact.clone()));

    let sig_exact = tokio::time::timeout(Duration::from_millis(250), live.recv())
        .await
        .expect("chunk at exact DEFAULT_COALESCE_MAX_BYTES must flush immediately")
        .expect("live channel stayed open");
    assert!(matches!(
        sig_exact,
        LiveSignal::Delta {
            ref generation_id,
            ref kind,
            ref text,
        } if generation_id == "att-16-exact" && kind == "delta" && text == &exact
    ));
    stream_exact.abort().await;

    // Part B: Duration::ZERO disables coalescing so each chunk publishes as its own frame.
    let oid_zero = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let mut live_zero = streams.subscribe(&oid_zero).await.unwrap();
    let mut reg_zero = OutletRegistry::new(fast_knobs());
    reg_zero.register(Arc::new(
        SseService::new(streams.clone()).with_coalesce_window(Duration::ZERO),
    ));

    let stream_zero = reg_zero
        .open_stream(
            open_for(OutletTarget::sse(&oid_zero), "att-16-zero", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let em = stream_zero.emitter();
    let expected: Vec<(&str, String)> = vec![
        ("delta", "a".into()),
        ("delta", "b".into()),
        ("delta", "c".into()),
        ("reasoning", "r1".into()),
        ("reasoning", "r2".into()),
        ("delta", "d".into()),
    ];
    for (kind, text) in &expected {
        if *kind == "delta" {
            em.emit(OutletEvent::Delta(text.clone()));
        } else {
            em.emit(OutletEvent::Reasoning(text.clone()));
        }
    }

    let mut got = Vec::new();
    for _ in 0..expected.len() {
        let sig = tokio::time::timeout(Duration::from_millis(250), live_zero.recv())
            .await
            .expect("zero-window chunk must publish immediately")
            .expect("live channel stayed open");
        match sig {
            LiveSignal::Delta {
                generation_id,
                kind,
                text,
            } => {
                assert_eq!(generation_id, "att-16-zero");
                got.push((kind, text));
            }
            LiveSignal::DurableWake { .. } => panic!("unexpected durable wake"),
        }
    }
    let expected_owned: Vec<(String, String)> = expected
        .into_iter()
        .map(|(k, t)| (k.to_owned(), t))
        .collect();
    assert_eq!(got, expected_owned);
    stream_zero.abort().await;
}

#[tokio::test]
async fn conformance_17_sse_emitter_drop_flushes_trailing_delta_and_ignores_empty_chunks() {
    let streams = Streams::memory();

    // Part A: Dropping OutletEmitter while a trailing delta is buffered still flushes it
    // once the coalescing window elapses.
    let oid_drop = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let mut live_drop = streams.subscribe(&oid_drop).await.unwrap();
    let reg = OutletRegistry::with_sse(fast_knobs(), streams.clone());

    let stream = reg
        .open_stream(
            open_for(OutletTarget::sse(&oid_drop), "att-17-drop", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    {
        let em = stream.emitter();
        em.emit(OutletEvent::Delta("buffered-before-drop".into()));
    }
    let sig = tokio::time::timeout(Duration::from_millis(500), live_drop.recv())
        .await
        .expect("trailing delta must flush after emitter drop when coalesce window elapses")
        .expect("live channel stayed open");
    assert!(matches!(
        sig,
        LiveSignal::Delta {
            ref generation_id,
            ref kind,
            ref text,
        } if generation_id == "att-17-drop" && kind == "delta" && text == "buffered-before-drop"
    ));
    stream.abort().await;

    // Part B: Empty Delta("") / Reasoning("") while another kind is buffered must neither
    // flush the pending chunk early nor arm a timer / emit an extra empty frame.
    let oid_empty = streams
        .register("agent-1", "sub-1", "client-1")
        .await
        .unwrap();
    let mut live_empty = streams.subscribe(&oid_empty).await.unwrap();
    let mut reg_long = OutletRegistry::new(fast_knobs());
    reg_long.register(Arc::new(
        SseService::new(streams.clone()).with_coalesce_window(Duration::from_secs(5)),
    ));

    let stream_empty = reg_long
        .open_stream(
            open_for(OutletTarget::sse(&oid_empty), "att-17-empty", None),
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let em = stream_empty.emitter();
    em.emit(OutletEvent::Delta("keep-buffered".into()));
    em.emit(OutletEvent::Reasoning(String::new()));
    em.emit(OutletEvent::Delta(String::new()));
    assert!(
        tokio::time::timeout(Duration::from_millis(80), live_empty.recv())
            .await
            .is_err(),
        "empty chunk of another kind must not flush buffered delta early"
    );
    stream_empty
        .finish(make_body("agent-1", "msg-17-empty", "done"))
        .await
        .unwrap();

    let mut seen = Vec::new();
    while let Ok(Some(sig)) =
        tokio::time::timeout(Duration::from_millis(50), live_empty.recv()).await
    {
        match sig {
            LiveSignal::Delta { kind, text, .. } => seen.push((kind, text)),
            LiveSignal::DurableWake { kind, .. } => seen.push((kind, String::new())),
        }
    }
    assert_eq!(
        seen,
        vec![
            ("delta".to_owned(), "keep-buffered".to_owned()),
            ("reply".to_owned(), String::new()),
        ]
    );
}
