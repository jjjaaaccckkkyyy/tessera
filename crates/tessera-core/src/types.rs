//! Shared value types crossing generation, observability, store, and config seams.

use std::fmt;
use std::time::Duration;

use crate::tools::{FetchCallStats, ToolShrinkTelemetry};

/// How long a committed generationId absorbs retries, and the generation
/// record TTL: every record write refreshes it.
pub const DEFAULT_SEEN_TTL_SECONDS: u64 = 3600;

/// Default OpenRouter model route when `OPENROUTER_MODEL` is unset.
pub const DEFAULT_OPENROUTER_MODEL: &str = "deepseek/deepseek-v4.1-flash-1017";

/// The Langfuse cloud default base URL.
pub const DEFAULT_LANGFUSE_BASE_URL: &str = "https://cloud.langfuse.com";
/// Default Langfuse prompt names owned by Tessera.
pub const DEFAULT_CORE_PROMPT_NAME: &str = "tessera-core";
pub const DEFAULT_IDENTITY_PROMPT_NAME: &str = "tessera-identity";
pub const DEFAULT_PERSONA_PROMPT_NAME: &str = "tessera-persona";
pub const DEFAULT_TOOLS_GUIDE_PROMPT_NAME: &str = "tessera-tools-guide";
pub const DEFAULT_PROMPT_LABEL: &str = "production";
pub const DEFAULT_FETCH_BUDGET_MS: u64 = 5_000;

/// The Langfuse key pair gating tracing and prompt serving.
#[derive(Clone, PartialEq, Eq)]
pub struct LangfuseCredentials {
    pub public_key: String,
    pub secret_key: String,
}

impl fmt::Debug for LangfuseCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LangfuseCredentials")
            .field("public_key", &"<redacted>")
            .field("secret_key", &"<redacted>")
            .finish()
    }
}

/// Operator knobs for attempt traces and prompt serving.
#[derive(Clone)]
pub struct LangfuseConfig {
    pub credentials: Option<LangfuseCredentials>,
    pub base_url: String,
    pub environment: Option<String>,
    pub mask_ambient: bool,
    pub core_name: String,
    pub identity_name: String,
    pub persona_name: String,
    pub tools_guide_name: String,
    pub prompt_label: String,
    pub fetch_budget: Duration,
}

impl fmt::Debug for LangfuseConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LangfuseConfig")
            .field(
                "credentials",
                &self.credentials.as_ref().map(|_| "<redacted>"),
            )
            .field("base_url", &self.base_url)
            .field("environment", &self.environment)
            .field("mask_ambient", &self.mask_ambient)
            .field("core_name", &self.core_name)
            .field("identity_name", &self.identity_name)
            .field("persona_name", &self.persona_name)
            .field("tools_guide_name", &self.tools_guide_name)
            .field("prompt_label", &self.prompt_label)
            .field("fetch_budget", &self.fetch_budget)
            .finish()
    }
}

impl LangfuseConfig {
    pub fn tracing_enabled(&self) -> bool {
        self.credentials.is_some()
    }

    pub fn empty() -> Self {
        Self {
            credentials: None,
            base_url: DEFAULT_LANGFUSE_BASE_URL.into(),
            environment: None,
            mask_ambient: true,
            core_name: DEFAULT_CORE_PROMPT_NAME.into(),
            identity_name: DEFAULT_IDENTITY_PROMPT_NAME.into(),
            persona_name: DEFAULT_PERSONA_PROMPT_NAME.into(),
            tools_guide_name: DEFAULT_TOOLS_GUIDE_PROMPT_NAME.into(),
            prompt_label: DEFAULT_PROMPT_LABEL.into(),
            fetch_budget: Duration::from_millis(DEFAULT_FETCH_BUDGET_MS),
        }
    }
}

/// Where one prompt body served from: the envelope's own selection, the
/// operator's environment default, or the bundled in-repo template.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromptSourceKind {
    Envelope,
    Env,
    Bundled,
}

impl PromptSourceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Envelope => "envelope",
            Self::Env => "env",
            Self::Bundled => "bundled",
        }
    }
}

/// What served one prompt level: the resolved name, version, and source.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromptProvenance {
    pub name: String,
    pub version: u64,
    pub source: PromptSourceKind,
}

/// The dynamic level's provenance, plus whether the served body was
/// trimmed-empty (in which case the message never emitted).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DynamicProvenance {
    pub name: String,
    pub version: u64,
    pub empty: bool,
}

/// The priced cost breakdown behind `Usage::cost_usd`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CostDetails {
    pub total: Option<f64>,
    pub input: Option<f64>,
    pub output: Option<f64>,
    pub input_cache_read: Option<f64>,
}

impl CostDetails {
    pub fn to_json(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut members = serde_json::Map::new();
        for (name, value) in [
            ("total", self.total),
            ("input", self.input),
            ("output", self.output),
            ("input_cache_read", self.input_cache_read),
        ] {
            if let Some(value) = value {
                members.insert(name.into(), serde_json::Value::from(value));
            }
        }
        members
    }

    pub fn measured(total: f64) -> Option<Self> {
        if total.is_finite() && total >= 0.0 {
            Some(Self {
                total: Some(total),
                ..Self::default()
            })
        } else {
            None
        }
    }
}

/// Per-turn or settled model token and cost accounting.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Usage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
    pub cached_input_tokens: Option<u64>,
    pub cost_estimated: bool,
    pub router_metadata: Option<serde_json::Value>,
    pub cost_details: Option<CostDetails>,
}

/// One executed tool call's report for the delivered outcome and trace span.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolCallReport {
    pub tool: String,
    pub ok: bool,
    pub error: Option<String>,
    pub latency_ms: u64,
    pub result_count: usize,
    pub provider: Option<String>,
    pub tier: Option<Vec<String>>,
    pub served_mode: Option<String>,
    pub fetch: Option<FetchCallStats>,
    pub input: Option<String>,
    pub shrink: Option<ToolShrinkTelemetry>,
    pub ask: Option<Vec<String>>,
    pub output: String,
    pub round_index: u64,
}
