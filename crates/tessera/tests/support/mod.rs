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
