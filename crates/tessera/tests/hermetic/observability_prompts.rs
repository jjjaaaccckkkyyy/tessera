//! T10: prompt serving. Failing first: `tessera::generation::prompt_source`
//! does not exist yet.
//!
//! The resolution chain: envelope selection, then the environment default,
//! then the bundled template — at the `production` label with a shared fetch
//! budget. The outcome echoes the served version, and a miss never fails a
//! reply.

use crate::support;

use std::time::Duration;

use serde_json::{Value, json};
use support::{mock_langfuse, mock_openai};
use tessera::drain::{GenerationResponder, Responder};
use tessera::envelope::{InferenceRoute, PromptSelection, validate_envelope};
use tessera::generation::{Effort, GenerationConfig, PromptServingConfig, PromptSource};
use tokio_util::sync::CancellationToken;

fn serving_config(base_url: String) -> PromptServingConfig {
    PromptServingConfig {
        base_url,
        public_key: "pk-test".into(),
        secret_key: "sk-test".into(),
        core_name: "tessera-core".into(),
        identity_name: "tessera-identity".into(),
        persona_name: "tessera-persona".into(),
        tools_guide_name: "tessera-tools-guide".into(),
        label: "production".into(),
        budget: Duration::from_millis(5_000),
    }
}

fn generation_config() -> GenerationConfig {
    GenerationConfig {
        effort_default: Effort::High,
        effort_max: Effort::Max,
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

fn envelope(wire: Value) -> tessera::envelope::Envelope {
    validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap()
}

fn base(generation_id: &str) -> Value {
    json!({
        "v": 1, "agentId": "agent-t10", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "hello there", "generationId": generation_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
    })
}

fn with(wire: Value, key: &str, value: Value) -> Value {
    let mut wire = wire;
    wire[key] = value;
    wire
}

#[tokio::test]
async fn serving_off_serves_the_bundled_levels() {
    let source = PromptSource::bundled();
    let resolved = source.resolve(Some("Atlas"), None, None).await;
    assert_eq!(
        resolved.core.body,
        tessera::generation::prompts::BUNDLED_CORE_TEMPLATE
    );
    assert_eq!(
        resolved.core.source,
        tessera::generation::PromptSourceKind::Bundled
    );
    assert_eq!(resolved.core.version, 0);
    assert_eq!(
        resolved.persona.body,
        tessera::generation::prompts::BUNDLED_PERSONA_TEMPLATE
    );
    assert_eq!(
        resolved.tools_guide.body,
        tessera::generation::prompts::BUNDLED_TOOLS_GUIDE_TEMPLATE
    );
    assert_eq!(
        resolved.identity.body,
        "You are Atlas, an agent working for the person messaging you."
    );
}

#[tokio::test]
async fn serving_off_omits_a_dynamic_level_behind_a_warn() {
    let source = PromptSource::bundled();
    let resolved = source.resolve(Some("Atlas"), None, Some("ghost-dyn")).await;
    assert!(
        resolved.dynamic.is_none(),
        "a miss omits the level, never an error"
    );
}

#[tokio::test]
async fn envelope_selection_serves_at_its_label_verbatim() {
    let langfuse = mock_langfuse::start().await;
    langfuse
        .set(
            "materialized-x",
            mock_langfuse::ServedPrompt::text(5, "Served core five."),
        )
        .await;
    let source = PromptSource::new(serving_config(langfuse.base_url.clone()));
    let selection = PromptSelection {
        name: "materialized-x".into(),
        label: Some("v2".into()),
    };
    let resolved = source.resolve(Some("Atlas"), Some(&selection), None).await;
    assert_eq!(resolved.core.body, "Served core five.");
    assert_eq!(resolved.core.name, "materialized-x");
    assert_eq!(resolved.core.version, 5);
    assert_eq!(
        resolved.core.source,
        tessera::generation::PromptSourceKind::Envelope
    );
    let calls = langfuse.recorded.calls().await;
    let core_call = calls
        .iter()
        .find(|(name, _, _)| name == "materialized-x")
        .expect("the envelope hop fetches the selection");
    assert_eq!(
        core_call.1, "v2",
        "the envelope label rides the core hop only"
    );
    let auth = core_call
        .2
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        auth.starts_with("Basic "),
        "prompt fetches carry the key pair"
    );
}

#[tokio::test]
async fn a_missed_envelope_hop_falls_to_the_env_default() {
    let langfuse = mock_langfuse::start().await;
    langfuse
        .set(
            "tessera-core",
            mock_langfuse::ServedPrompt::text(3, "Served core body."),
        )
        .await;
    let source = PromptSource::new(serving_config(langfuse.base_url.clone()));
    let selection = PromptSelection {
        name: "materialized-mind".into(),
        label: Some("v2".into()),
    };
    let resolved = source.resolve(Some("Atlas"), Some(&selection), None).await;
    assert_eq!(resolved.core.body, "Served core body.");
    assert_eq!(resolved.core.name, "tessera-core");
    assert_eq!(resolved.core.version, 3);
    assert_eq!(
        resolved.core.source,
        tessera::generation::PromptSourceKind::Env
    );
}

#[tokio::test]
async fn both_hops_missing_serves_the_bundled_template() {
    let langfuse = mock_langfuse::start().await;
    let source = PromptSource::new(serving_config(langfuse.base_url.clone()));
    let selection = PromptSelection {
        name: "materialized-mind".into(),
        label: None,
    };
    let resolved = source.resolve(Some("Atlas"), Some(&selection), None).await;
    assert_eq!(
        resolved.core.body,
        tessera::generation::prompts::BUNDLED_CORE_TEMPLATE
    );
    assert_eq!(
        resolved.core.source,
        tessera::generation::PromptSourceKind::Bundled
    );
    assert_eq!(resolved.core.version, 0);
}

#[tokio::test]
async fn identity_renders_the_served_body_and_persona_serves_verbatim() {
    let langfuse = mock_langfuse::start().await;
    langfuse
        .set(
            "tessera-identity",
            mock_langfuse::ServedPrompt::text(2, "Identity keeps {{agentName}}."),
        )
        .await;
    langfuse
        .set(
            "tessera-persona",
            mock_langfuse::ServedPrompt::text(6, "Persona body with {{placeholders}} literal."),
        )
        .await;
    let source = PromptSource::new(serving_config(langfuse.base_url.clone()));
    let resolved = source.resolve(Some("Atlas"), None, None).await;
    assert_eq!(resolved.identity.body, "Identity keeps Atlas.");
    assert_eq!(resolved.identity.version, 2);
    assert_eq!(
        resolved.persona.body,
        "Persona body with {{placeholders}} literal."
    );
    assert_eq!(resolved.persona.version, 6);
}

#[tokio::test]
async fn tools_guide_serves_verbatim_and_an_empty_body_stays_inert() {
    let langfuse = mock_langfuse::start().await;
    langfuse
        .set(
            "tessera-tools-guide",
            mock_langfuse::ServedPrompt::text(3, "Guide body with {{placeholders}} literal."),
        )
        .await;
    let source = PromptSource::new(serving_config(langfuse.base_url.clone()));
    let resolved = source.resolve(Some("Atlas"), None, None).await;
    assert_eq!(
        resolved.tools_guide.body,
        "Guide body with {{placeholders}} literal."
    );
    assert_eq!(resolved.tools_guide.version, 3);
    assert_eq!(
        resolved.tools_guide.source,
        tessera::generation::PromptSourceKind::Env
    );

    // An empty served body is the level's inert state, not a drift to fix.
    langfuse
        .set(
            "tessera-tools-guide",
            mock_langfuse::ServedPrompt::text(4, "   "),
        )
        .await;
    let source = PromptSource::new(serving_config(langfuse.base_url.clone()));
    let resolved = source.resolve(Some("Atlas"), None, None).await;
    assert!(resolved.tools_guide.body.trim().is_empty());
}

#[tokio::test]
async fn an_expired_budget_serves_bundled_and_never_stalls_a_reply() {
    let langfuse = mock_langfuse::start_hanging().await;
    let openai = mock_openai::start().await;
    let mut config = serving_config(langfuse.base_url.clone());
    config.budget = Duration::from_millis(100);
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(openai.base_url.clone()),
        ),
        generation_config(),
    )
    .with_prompts(PromptSource::new(config));
    let reply = responder
        .respond(
            &envelope(base("m-budget")),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("an expired budget still delivers");
    assert_eq!(reply.reply_text, "Hello world");
    assert!(
        reply.extra.get("prompt").is_none(),
        "no envelope selection, no prompt echo"
    );
}

#[tokio::test]
async fn the_outcome_echoes_the_served_version_for_an_envelope_selection() {
    let langfuse = mock_langfuse::start().await;
    langfuse
        .set(
            "materialized-x",
            mock_langfuse::ServedPrompt::text(5, "Served core five."),
        )
        .await;
    let openai = mock_openai::start().await;
    let responder = GenerationResponder::new(
        tessera::generation::Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test")
                .with_base_url(openai.base_url.clone()),
        ),
        generation_config(),
    )
    .with_prompts(PromptSource::new(serving_config(langfuse.base_url.clone())));
    let wire = with(
        base("m-served"),
        "systemPromptTemplate",
        json!({"name": "materialized-x"}),
    );
    let reply = responder
        .respond(
            &envelope(wire),
            tessera::context::LoadedContext::default(),
            support::test_stream(false).await.emitter(),
            None,
            CancellationToken::new(),
        )
        .await
        .expect("generation succeeds");
    assert_eq!(reply.reply_text, "Hello world");
    assert_eq!(
        reply.extra["prompt"],
        json!({"name": "materialized-x", "version": 5}),
        "the outcome echoes the served version, not the T4 placeholder"
    );
    let (_, body) = openai.recorded.last().await;
    let core = body["messages"].as_array().unwrap()[0]["content"]
        .as_array()
        .unwrap()[0]["text"]
        .as_str()
        .unwrap();
    assert_eq!(
        core, "Served core five.",
        "the served body reaches the model"
    );
}
