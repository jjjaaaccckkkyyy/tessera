//! `tessera simulate`: wires the local loopback [`Door`] + [`GenerationResponder`]
//! + [`Outlet`] around the simulator core in [`tessera_sim`].

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Map, Value};
use tokio::net::TcpListener;

use crate::config::{InferenceConfig, IntakeConfig};
use crate::drain::{AttemptError, GenerationResponder, Reply, Responder};
use crate::envelope::{InferenceRoute, validate_envelope};
use crate::generation::{Effort, GenerationConfig, Generator, OpenRouterConfig};
use crate::intake::{Access, Door, Inlet, InletOutcome, Push, serve};
use crate::outlet::{CallbackBody, Outlet, OutletConfig};
use crate::usage::UsageLedger;

pub use tessera_sim::*;

/// The loopback inlet: validates the queued bytes back into an Envelope,
/// generates through the responder, and settles through the real outlet to
/// the loopback receiver. No queue, so the first attempt settles whatever it
/// answers — retryable failures post `failed-deterministic` instead of
/// riding visibility expiry.
#[derive(Clone)]
struct LoopbackInlet {
    responder: GenerationResponder,
    outlet: Outlet,
    default_route: Vec<InferenceRoute>,
    /// The hermetic billed-step ledger behind delivered `usage`: the loopback
    /// responder records every executed leg on it, and the inlet merges the
    /// settled total into the outcome first — mirroring the drain.
    usage: UsageLedger,
}

impl LoopbackInlet {
    /// Replays the session's delivered turns through the responder: the
    /// memory's exchanges ride oldest first, bypassing the envelope door
    /// (ADR-0001). The session loop shares the handle and records every
    /// delivered turn into it.
    fn with_memory(mut self, memory: Arc<std::sync::Mutex<SessionMemory>>) -> Self {
        self.responder = self.responder.with_memory(memory);
        self
    }

    /// The delivered body with the settled usage total merged first, so the
    /// wire order matches the drain (`usage` right after `replyText`). The
    /// responder never puts `usage` in `extra`, so a settled total always
    /// lands first; without a total the responder's fields ride alone.
    async fn delivered_body(
        &self,
        envelope: &crate::envelope::Envelope,
        reply: Reply,
    ) -> CallbackBody {
        let mut extra = Map::new();
        if reply.extra.get("usage").is_none()
            && let Some(total) = self.usage.read_total(envelope.message_id()).await
        {
            extra.insert(
                "usage".into(),
                serde_json::to_value(total).expect("a usage total serializes"),
            );
        }
        for (key, value) in reply.extra {
            if !extra.contains_key(&key) {
                extra.insert(key, value);
            }
        }
        CallbackBody::delivered(envelope, reply.reply_text, extra)
    }

    async fn outcome_for(&self, envelope: &crate::envelope::Envelope) -> InletOutcome {
        let cancel = tokio_util::sync::CancellationToken::new();
        // The session's exchanges ride the responder's memory seam, oldest
        // first, bypassing the envelope door (ADR-0001).
        let body = match self.responder.respond(envelope, None, cancel).await {
            Ok(reply) => self.delivered_body(envelope, reply).await,
            Err(
                AttemptError::Retryable(error) | AttemptError::Permanent { message: error, .. },
            ) => CallbackBody::failed(envelope, error),
        };
        match self.outlet.post(&body, envelope.reply_to().as_ref()).await {
            Ok(()) => InletOutcome::Accepted {
                promote_failed: false,
            },
            Err(error) => {
                tracing::warn!(%error, "loopback outlet post failed");
                InletOutcome::Unreachable {
                    rollback_failed_key: None,
                }
            }
        }
    }
}

impl Inlet for LoopbackInlet {
    fn claim_check_enabled(&self) -> bool {
        false
    }

    async fn push(&self, push: Push) -> InletOutcome {
        let wire: Value = match serde_json::from_str(&push.envelope_json) {
            Ok(wire) => wire,
            Err(_) => {
                return InletOutcome::Unreachable {
                    rollback_failed_key: None,
                };
            }
        };
        let envelope = match validate_envelope(&wire, &self.default_route) {
            Ok(envelope) => envelope,
            Err(detail) => {
                tracing::warn!(detail, "loopback inlet refused its own normalized envelope");
                return InletOutcome::Unreachable {
                    rollback_failed_key: None,
                };
            }
        };
        self.outcome_for(&envelope).await
    }
}

/// One-shot or interactive runs. Backend-free local mode runs through a local
/// loopback [`Door`] with a fresh per-session bearer token and a private local
/// [`Outlet`]; external mode (`--intake-url`) registers an HTTP SSE outlet and
/// streams events with `Authorization: Bearer`.
pub async fn run(args: SimulateArgs) -> anyhow::Result<()> {
    crate::daemon::init_tracing();
    let prepared = tessera_sim::prepare_run(&args)?;
    if let Some(external) = prepared.external {
        return tessera_sim::run_external_session(args, external, prepared.launch_inline_compact)
            .await;
    }

    let api_key = args
        .api_key
        .clone()
        .filter(|key| !key.trim().is_empty())
        .ok_or_else(|| {
            anyhow::anyhow!("OPENROUTER_API_KEY is required by the inference policy (or --api-key)")
        })?;
    let mut openrouter = OpenRouterConfig::new(api_key.clone());
    if let Some(base_url) = &args.base_url {
        openrouter = openrouter.with_base_url(base_url.clone());
    }
    let generator = Generator::openrouter(openrouter);
    let usage = UsageLedger::memory();
    let responder = GenerationResponder::new(
        generator,
        GenerationConfig {
            effort_default: args.effort.unwrap_or(Effort::Low),
            effort_max: Effort::Max,
            max_output_tokens: args.max_output_tokens.unwrap_or(4096),
            temperature: args.temperature.unwrap_or(0.9),
            timeout_ms: args.timeout_ms,
            idle_timeout_ms: args.idle_ms,
            total_ceiling_ms: args.timeout_ms.saturating_add(30_000),
            recursion_limit: Some(17),
            compaction_enabled: false,
            compaction_token_threshold: crate::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
            compaction_keep_messages: crate::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
            compaction_summary_target_tokens:
                crate::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
            compaction_timeout_ms: crate::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
            compaction_inference_routing: None,
            has_openrouter_key: true,
            has_isoquant_key: true,
        },
    )
    .with_usage(usage.clone());

    let (receiver, outlet_base, outlet_task) = tessera_sim::start_local_receiver().await?;

    let default_route = vec![InferenceRoute::openrouter(args.model.clone())];
    let memory = Arc::new(std::sync::Mutex::new(SessionMemory::default()));
    let loopback_outlet = Outlet::new(OutletConfig {
        callback_url: format!("{outlet_base}/cb"),
        callback_secret: tessera_sim::SIMULATE_CALLBACK_SECRET.to_owned(),
        attempts: 3,
        attempt_timeout: Duration::from_secs(10),
        backoff_base: Duration::from_millis(200),
        report_plan_enabled: true,
    });
    let responder = responder.with_plans(loopback_outlet.clone(), true);
    let inlet = LoopbackInlet {
        responder,
        outlet: loopback_outlet,
        default_route: default_route.clone(),
        usage,
    }
    .with_memory(Arc::clone(&memory));
    let local_token = uuid::Uuid::new_v4().to_string();
    let access = Access::loopback(local_token.clone());
    let door = Door::new(
        IntakeConfig {
            port: 0,
            body_warn_bytes: 1_048_576,
            seen_ttl_seconds: 3600,
            max_backlog: 16,
        },
        InferenceConfig {
            openrouter_api_key: Some(api_key),
            openrouter_base_url: args.base_url.clone(),
            isoquant_api_key: None,
            isoquant_base_url: crate::config::DEFAULT_ISOQUANT_BASE_URL.to_owned(),
            isoquant_pricing: crate::config::default_isoquant_pricing(),
            default_route,
            effort_default: args.effort.unwrap_or(Effort::Low),
            effort_max: Effort::Max,
            max_output_tokens: args.max_output_tokens.unwrap_or(4096),
            temperature: args.temperature.unwrap_or(0.9),
            timeout_ms: args.timeout_ms,
            idle_timeout_ms: args.idle_ms,
            recursion_limit: Some(17),
            inline_compact_enabled: false,
            inline_compact_token_threshold:
                crate::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
            inline_compact_keep_messages: crate::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
            inline_compact_summary_target_tokens:
                crate::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
            inline_compact_timeout_ms: crate::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
            inline_compact_inference_routing: None,
        },
        inlet,
        access,
    );
    let door_listener = TcpListener::bind("127.0.0.1:0").await?;
    let door_url = format!("http://{}", door_listener.local_addr()?);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let serve_task = tokio::spawn(serve(door_listener, door, async move {
        let _ = shutdown_rx.await;
    }));
    let outcome = tessera_sim::run_local_session(
        door_url,
        local_token,
        receiver,
        args,
        prepared.launch_inline_compact,
        memory,
    )
    .await;

    let _ = shutdown_tx.send(());
    serve_task.abort();
    outlet_task.abort();
    outcome
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn loopback_outcome_merges_the_ledger_total_first() {
        use crate::usage::{UsageFrame, UsageLedger};

        let ledger = UsageLedger::memory();
        ledger
            .record_step(
                "m-ledger",
                Some(UsageFrame {
                    input_tokens: 42,
                    output_tokens: 7,
                    total_tokens: 49,
                    cost_usd: Some(0.5),
                    cached_input_tokens: None,
                    cost_estimated: false,
                }),
            )
            .await;
        let inlet = LoopbackInlet {
            responder: GenerationResponder::new(
                crate::generation::Generator::openrouter(crate::generation::OpenRouterConfig::new(
                    "sk-or-test",
                )),
                crate::generation::GenerationConfig {
                    effort_default: Effort::High,
                    effort_max: Effort::Max,
                    max_output_tokens: 3500,
                    temperature: 0.9,
                    timeout_ms: 1000,
                    idle_timeout_ms: 500,
                    total_ceiling_ms: 31_000,
                    recursion_limit: Some(17),
                    compaction_enabled: false,
                    compaction_token_threshold:
                        crate::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        crate::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        crate::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: crate::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_inference_routing: None,
                    has_openrouter_key: true,
                    has_isoquant_key: true,
                },
            ),
            outlet: Outlet::new(OutletConfig {
                callback_url: "http://127.0.0.1:1/cb".into(),
                callback_secret: "secret-0123456789".into(),
                attempts: 1,
                attempt_timeout: Duration::from_millis(100),
                backoff_base: Duration::from_millis(1),
                report_plan_enabled: true,
            }),
            default_route: vec![],
            usage: ledger,
        };
        let envelope = crate::envelope::validate_envelope(
            &serde_json::json!({
                "v": 1, "agentId": "a", "interfaceId": "web",
                "messageText": "hi", "messageId": "m-ledger",
                "triage": {"confidence": 1, "gate": 0.5, "questions": []},
                "queuedAt": "2026-11-20T00:00:00.000Z",
            }),
            &[],
        )
        .expect("the envelope validates");
        let body = inlet
            .delivered_body(&envelope, crate::drain::Reply::text("hello"))
            .await;
        let keys: Vec<&str> = body.extra.keys().map(String::as_str).collect();
        assert_eq!(
            body.extra.get("usage"),
            Some(&serde_json::json!({"inputTokens": 42, "outputTokens": 7,
                "totalTokens": 49, "costUsd": 0.5})),
            "the ledger total merges into the outcome: {keys:?}"
        );
        assert_eq!(
            keys.first(),
            Some(&"usage"),
            "usage rides first, right after replyText: {keys:?}"
        );
    }

    #[test]
    fn pending_warn_defaults_to_sixty_seconds() {
        use crate::cli::{Cli, Command};
        use clap::Parser as _;

        let cli = Cli::try_parse_from(["tessera", "simulate", "--message", "hi"])
            .expect("simulate parses");
        let Command::Simulate(args) = cli.command else {
            panic!("not simulate");
        };
        assert_eq!(args.pending_warn_ms, 60_000);
    }
}
