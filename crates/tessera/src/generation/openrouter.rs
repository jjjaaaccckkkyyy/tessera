//! OpenRouter over rig's OpenAI-compatible chat driver.

use std::time::Duration;

use rig_core::completion::{CompletionRequest, Message};
use rig_core::driver::Model;
use rig_core::error::ProviderError;
use rig_core::providers::openai::wire::{Chat, OPENROUTER};
use rig_core::providers::openai::{OpenAI, OpenAIConfig};
use rig_core::providers::openrouter::extension::{
    OpenRouterExt, OpenRouterOptions, ProviderPreferences,
};

use serde_json::json;

use super::{Delta, GenError, GenOutcome, GenSpec, Role, Usage, watchdog};

/// rig's own stall timer. SSE keepalive comments reset it, so it is only a
/// last-resort backstop; [`GenSpec::idle`] is the real watchdog.
const DEFAULT_STALL_BACKSTOP: Duration = Duration::from_secs(300);

#[derive(Clone, Debug)]
pub struct OpenRouterConfig {
    pub api_key: String,
    /// Defaults to `https://openrouter.ai/api/v1`. Tests point it at a local
    /// mock (`http://127.0.0.1:PORT`, no `/v1`).
    pub base_url: Option<String>,
    pub stall_backstop: Duration,
}

impl OpenRouterConfig {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: None,
            stall_backstop: DEFAULT_STALL_BACKSTOP,
        }
    }

    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = Some(base_url.into());
        self
    }

    pub fn with_stall_backstop(mut self, backstop: Duration) -> Self {
        self.stall_backstop = backstop;
        self
    }
}

#[derive(Clone)]
pub(super) struct Client {
    openai: OpenAI,
    stall_backstop: Duration,
}

impl Client {
    pub(super) fn new(config: OpenRouterConfig) -> Self {
        let mut cfg = OpenAIConfig::with_key(&OPENROUTER, config.api_key);
        if let Some(url) = config.base_url {
            cfg = cfg.with_base_url(url);
        }
        Self {
            openai: cfg.client(),
            stall_backstop: config.stall_backstop,
        }
    }

    fn model(&self, spec: &GenSpec) -> Model<Chat> {
        self.openai
            .chat(spec.model.clone())
            .with_idle_timeout(Some(self.stall_backstop.max(spec.idle)))
    }

    pub(super) async fn generate(
        &self,
        spec: &GenSpec,
        mut on_delta: impl FnMut(Delta<'_>),
    ) -> Result<GenOutcome, GenError> {
        let mut stream = self.model(spec).stream(request(spec))?;
        let (text, reasoning) = watchdog::drain(&mut stream, spec.idle, &mut on_delta).await?;
        let response = stream.finish().await?;
        let usage = &response.usage;
        Ok(GenOutcome {
            text,
            reasoning,
            usage: Usage {
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                reasoning_tokens: usage.reasoning_tokens,
                cost_usd: usage.cost.as_ref().map(|c| c.total),
            },
            upstream_provider: response.extras_lossy::<OpenRouterExt>().provider,
        })
    }
}

fn request(spec: &GenSpec) -> CompletionRequest {
    // The assembled stack keeps its source order as distinct messages:
    // system levels, replayed exchanges, then ambient, ahead of the prompt.
    let messages = spec.messages.iter().map(|turn| match turn.role {
        Role::System => Message::system(turn.text.clone()),
        Role::User => Message::user(turn.text.clone()),
        Role::Assistant => Message::assistant(turn.text.clone()),
    });
    let mut req = CompletionRequest::new(Message::user(spec.prompt.clone()))
        .messages(messages)
        .temperature(spec.temperature)
        .max_tokens(spec.max_output_tokens);
    // rig's typed `.reasoning()` checks effort against its own model catalog
    // and refuses levels it believes a model lacks (e.g. `max` on Claude).
    // Effort rides verbatim instead and OpenRouter decides; ceilings are
    // Tessera policy, applied before the spec gets here.
    if let Some(effort) = spec.effort {
        req = req.additional_params(json!({ "reasoning": { "effort": effort.as_str() } }));
    }
    if !spec.routing.is_empty() {
        let mut prefs = ProviderPreferences::new();
        if !spec.routing.order.is_empty() {
            prefs = prefs.order(spec.routing.order.clone());
        }
        if let Some(allow) = spec.routing.allow_fallbacks {
            prefs = prefs.allow_fallbacks(allow);
        }
        req = req.provider_option(OpenRouterOptions::new().provider(prefs));
    }
    req
}

impl From<ProviderError> for GenError {
    fn from(err: ProviderError) -> Self {
        match err {
            ProviderError::Stalled(d) => GenError::Idle(d),
            other => GenError::Provider {
                retryable: other.is_retryable(),
                message: other.to_string(),
            },
        }
    }
}
