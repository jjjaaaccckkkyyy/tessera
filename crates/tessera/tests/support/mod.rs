pub mod log_capture;
pub mod mock_langfuse;
pub mod mock_openai;
pub mod outlet_receiver;

/// Enables `env_logger` with its test writer when `RUST_LOG` is set.
#[allow(dead_code)]
pub fn init_test_logging() {
    let _ = tessera_observability::init_test_logging();
}

#[allow(dead_code)]
struct DiscardSink;

impl tessera::outlet::OutletSink for DiscardSink {
    fn send(
        &mut self,
        _event: tessera::outlet::OutletEvent,
    ) -> tessera::outlet::BoxFuture<'_, Result<(), tessera::outlet::OutletError>> {
        Box::pin(async { Ok(()) })
    }

    fn finish(
        &mut self,
        body: &tessera::outlet::CallbackBody,
    ) -> tessera::outlet::BoxFuture<
        '_,
        Result<tessera::outlet::TerminalReceipt, tessera::outlet::OutletError>,
    > {
        let canonical = body.clone();
        Box::pin(async move {
            Ok(tessera::outlet::TerminalReceipt {
                canonical: Some(canonical),
                external_id: None,
                dropped_events: 0,
                terminal_attempts: 1,
            })
        })
    }

    fn abort(self: Box<Self>) -> tessera::outlet::BoxFuture<'static, ()> {
        Box::pin(async {})
    }
}

#[allow(dead_code)]
struct DiscardService;

impl tessera::outlet::OutletService for DiscardService {
    fn name(&self) -> &str {
        "discard"
    }

    fn validate_target(
        &self,
        _target: &tessera::outlet::OutletTarget,
    ) -> Result<(), tessera::outlet::OutletError> {
        Ok(())
    }

    fn open_sink<'a>(
        &'a self,
        _open: &'a tessera::outlet::StreamOpen,
    ) -> tessera::outlet::BoxFuture<
        'a,
        Result<Box<dyn tessera::outlet::OutletSink>, tessera::outlet::OutletError>,
    > {
        Box::pin(async { Ok(Box::new(DiscardSink) as Box<dyn tessera::outlet::OutletSink>) })
    }
}

/// Opens a discard-backed `OutletStream` for unit tests calling `Responder::respond`.
#[allow(dead_code)]
pub async fn test_stream(report_plan: bool) -> tessera::outlet::OutletStream {
    let mut registry = tessera::outlet::OutletRegistry::new(tessera::outlet::StreamKnobs {
        report_plan_enabled: report_plan,
        ..tessera::outlet::StreamKnobs::default()
    });
    registry.register(std::sync::Arc::new(DiscardService));
    registry
        .open_stream(
            tessera::outlet::StreamOpen {
                agent_id: "test-agent".into(),
                session_id: "test-session".into(),
                interface_id: "test".into(),
                attempt_id: "test-attempt".into(),
                target: tessera::outlet::OutletTarget::new("discard", serde_json::Map::new()),
                envelope_report_plan: Some(report_plan),
            },
            tokio_util::sync::CancellationToken::new(),
        )
        .await
        .expect("discard stream opens")
}

#[allow(dead_code)]
pub fn generation_config() -> tessera::generation::GenerationConfig {
    tessera::generation::GenerationConfig {
        effort_default: tessera::generation::Effort::High,
        effort_max: tessera::generation::Effort::Max,
        max_output_tokens: 3500,
        temperature: 0.9,
        timeout_ms: 60_000,
        idle_timeout_ms: 35_000,
        total_ceiling_ms: 115_000,
        recursion_limit: Some(17),
        compaction_enabled: false,
        compaction_token_threshold: tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
        compaction_keep_messages: tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
        compaction_summary_target_tokens:
            tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
        compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
        compaction_inference_routing: None,
        has_openrouter_key: true,
        has_isoquant_key: true,
    }
}

#[allow(dead_code)]
pub fn envelope_wire(agent_id: &str, prompt: &str, generation_id: &str) -> serde_json::Value {
    serde_json::json!({
        "v": 1,
        "agentId": agent_id,
        "agentName": "Atlas",
        "interfaceId": "web",
        "prompt": prompt,
        "generationId": generation_id,
        "queuedAt": "2026-11-20T00:00:00.000Z",
    })
}

#[allow(dead_code)]
pub fn envelope_from_wire(wire: serde_json::Value) -> tessera::envelope::Envelope {
    envelope_with_route(
        wire,
        &[tessera::envelope::InferenceRoute::openrouter(
            "operator/default",
        )],
    )
}

#[allow(dead_code)]
pub fn envelope_with_route(
    wire: serde_json::Value,
    route: &[tessera::envelope::InferenceRoute],
) -> tessera::envelope::Envelope {
    tessera::envelope::validate_envelope(&wire, route).expect("test envelope validates")
}

#[allow(dead_code)]
pub fn with_field(
    mut wire: serde_json::Value,
    key: &str,
    value: serde_json::Value,
) -> serde_json::Value {
    wire[key] = value;
    wire
}
