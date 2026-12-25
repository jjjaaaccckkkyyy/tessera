//! Shared value types crossing generation, observability, store, and config seams.

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::tools::{FetchCallStats, ToolShrinkTelemetry};

/// Current wall-clock timestamp in Unix epoch milliseconds.
pub fn now_epoch_ms() -> u64 {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX)
}

/// How long a committed generationId absorbs retries, and the generation
/// record TTL: every record write refreshes it.
pub const DEFAULT_SEEN_TTL_SECONDS: u64 = 3600;

/// Default OpenRouter model route when `OPENROUTER_MODEL` is unset.
pub const DEFAULT_OPENROUTER_MODEL: &str = "deepseek/deepseek-v4.1-flash-1017";

/// The Langfuse cloud default base URL.
pub const DEFAULT_LANGFUSE_BASE_URL: &str = "https://cloud.langfuse.com";

/// Maximum UTF-8 byte length for a per-Bot Agent prompt body (16 KiB).
pub const AGENT_PROMPT_MAX_BYTES: usize = 16 * 1024;

/// Maximum UTF-8 byte length for optional user steering guidance on prompt generation (4 KiB).
pub const PROMPT_GUIDANCE_MAX_BYTES: usize = 4 * 1024;

/// How long an active background prompt generation may run before another request can take it over.
pub const PROMPT_GENERATION_STALE_MS: u64 = 5 * 60 * 1000;

/// Reserved `interfaceId` for internal background system tasks.
pub const SYSTEM_INTERFACE_ID: &str = "system";

/// Deterministic session identifier for background Bot prompt generation runs.
pub fn prompt_generation_session_id(agent_id: &str) -> String {
    format!("sys:prompt-gen:{agent_id}")
}

/// Active background prompt-generation claim persisted on an Agent prompt record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PromptGenerationState {
    pub generation_id: String,
    pub started_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guidance: Option<String>,
}

impl PromptGenerationState {
    pub fn is_stale(&self, now_ms: u64, stale_after_ms: u64) -> bool {
        now_ms.saturating_sub(self.started_at_ms) >= stale_after_ms
    }
}

/// Internal system task carried on a v1 Envelope.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SystemTask {
    GenerateAgentPrompt,
}

impl SystemTask {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::GenerateAgentPrompt => "generate_agent_prompt",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "generate_agent_prompt" => Some(Self::GenerateAgentPrompt),
            _ => None,
        }
    }
}

/// Lifecycle state of a durable per-Bot Agent prompt.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentPromptStatus {
    Uninitialized,
    Set,
}

impl AgentPromptStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Uninitialized => "uninitialized",
            Self::Set => "set",
        }
    }
}

/// Who wrote the active per-Bot Agent prompt body.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AgentPromptOrigin {
    Agent,
    User,
}

impl AgentPromptOrigin {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Agent => "agent",
            Self::User => "user",
        }
    }
}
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

/// Provenance for an injected per-Bot durable Agent prompt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AgentPromptProvenance {
    pub origin: AgentPromptOrigin,
    pub revision: u64,
    /// First 16 lowercase hex characters of the SHA-256 digest of the UTF-8 body.
    pub sha256: String,
}

impl AgentPromptProvenance {
    pub fn from_body(origin: AgentPromptOrigin, revision: u64, body: &str) -> Self {
        use sha2::{Digest, Sha256};
        let digest = hex::encode(Sha256::digest(body.as_bytes()));
        Self {
            origin,
            revision,
            sha256: digest[..16].to_owned(),
        }
    }
}

/// The priced cost breakdown behind `Usage::cost_usd`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CostDetails {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_cache_read: Option<f64>,
}

fn add_opt_f64(a: Option<f64>, b: Option<f64>) -> Option<f64> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x + y),
        (Some(x), None) => Some(x),
        (None, Some(y)) => Some(y),
        (None, None) => None,
    }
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

    pub fn from_parts(
        total: f64,
        input: Option<f64>,
        output: Option<f64>,
        input_cache_read: Option<f64>,
    ) -> Option<Self> {
        if !(total.is_finite() && total >= 0.0) {
            return None;
        }
        let sanitize = |v: Option<f64>| v.filter(|x| x.is_finite() && *x >= 0.0);
        Some(Self {
            total: Some(total),
            input: sanitize(input),
            output: sanitize(output),
            input_cache_read: sanitize(input_cache_read),
        })
    }

    pub fn measured(total: f64) -> Option<Self> {
        Self::from_parts(total, None, None, None)
    }

    pub fn add(&self, other: &Self) -> Self {
        let self_itemized = self.input.is_some() || self.output.is_some();
        let other_itemized = other.input.is_some() || other.output.is_some();
        let both_itemized = self_itemized && other_itemized;
        Self {
            total: add_opt_f64(self.total, other.total),
            input: self.input.zip(other.input).map(|(x, y)| x + y),
            output: self.output.zip(other.output).map(|(x, y)| x + y),
            input_cache_read: if both_itemized {
                add_opt_f64(self.input_cache_read, other.input_cache_read)
            } else {
                None
            },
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

impl Usage {
    /// Sum token counts, USD cost, and cost breakdowns across model steps.
    pub fn sum_steps(steps: &[Self]) -> Self {
        let mut out = Self::default();
        for step in steps {
            if let Some(v) = step.input_tokens {
                let acc = out.input_tokens.get_or_insert(0);
                *acc = acc.saturating_add(v);
            }
            if let Some(v) = step.output_tokens {
                let acc = out.output_tokens.get_or_insert(0);
                *acc = acc.saturating_add(v);
            }
            if let Some(v) = step.reasoning_tokens {
                let acc = out.reasoning_tokens.get_or_insert(0);
                *acc = acc.saturating_add(v);
            }
            if let Some(v) = step.cached_input_tokens {
                let acc = out.cached_input_tokens.get_or_insert(0);
                *acc = acc.saturating_add(v);
            }
            if let Some(v) = step.cost_usd.filter(|c| c.is_finite() && *c >= 0.0) {
                *out.cost_usd.get_or_insert(0.0) += v;
            }
            if let Some(d) = &step.cost_details {
                out.cost_details = Some(match &out.cost_details {
                    Some(acc) => acc.add(d),
                    None => d.clone(),
                });
            }
            out.cost_estimated |= step.cost_estimated;
            if let Some(meta) = &step.router_metadata {
                out.router_metadata = Some(meta.clone());
            }
        }
        out
    }
}

/// One executed tool call's report for the delivered outcome and trace span.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolCallReport {
    pub tool: String,
    pub call_id: Option<String>,
    pub ok: bool,
    pub error: Option<String>,
    pub latency_ms: u64,
    pub started_at_ms: Option<u64>,
    pub ended_at_ms: Option<u64>,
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

/// One structured tool call emitted by an assistant turn for trace output.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnToolCall {
    pub id: String,
    pub name: String,
    pub arguments: String,
}

/// One executed LLM inference turn's timing, routing, and usage report.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct InferenceTurnReport {
    pub turn_index: u64,
    pub started_at_ms: u64,
    pub ended_at_ms: u64,
    pub ttft_ms: Option<u64>,
    pub requested_service: String,
    pub requested_model: String,
    pub served_model: Option<String>,
    pub served_provider: Option<String>,
    pub request_id: Option<String>,
    pub provider_generation_id: Option<String>,
    pub usage: Usage,
    pub input_json: Option<String>,
    pub reasoning: String,
    pub output_text: String,
    pub available_tools: Vec<crate::tools::ToolSpec>,
    pub tool_calls: Vec<String>,
    pub tool_call_details: Vec<TurnToolCall>,
}

/// Which billable operation produced a durable [`UsageRecord`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UsageRecordKind {
    Generation,
    Compaction,
}

impl UsageRecordKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Generation => "generation",
            Self::Compaction => "compaction",
        }
    }
}

/// Durable per-generation or per-compaction token and USD cost record.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UsageRecord {
    pub user_id: String,
    pub session_id: String,
    pub generation_id: String,
    pub kind: UsageRecordKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    pub cached_input_tokens: u64,
    pub reasoning_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_nano_usd: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    pub cost_estimated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_details: Option<CostDetails>,
    pub steps: u64,
    pub recorded_at_ms: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cost_details_add_drops_partial_breakdown_when_mixing_total_only() {
        let itemized_a = CostDetails {
            total: Some(0.10),
            input: Some(0.06),
            output: Some(0.03),
            input_cache_read: Some(0.01),
        };
        let itemized_b = CostDetails {
            total: Some(0.05),
            input: Some(0.02),
            output: Some(0.03),
            input_cache_read: None,
        };
        let both = itemized_a.add(&itemized_b);
        assert!((both.total.unwrap() - 0.15).abs() < 1e-12);
        assert!((both.input.unwrap() - 0.08).abs() < 1e-12);
        assert!((both.output.unwrap() - 0.06).abs() < 1e-12);
        assert!((both.input_cache_read.unwrap() - 0.01).abs() < 1e-12);

        let total_only = CostDetails::measured(0.04).unwrap();
        let mixed = itemized_a.add(&total_only);
        assert!((mixed.total.unwrap() - 0.14).abs() < 1e-12);
        assert_eq!(mixed.input, None);
        assert_eq!(mixed.output, None);
        assert_eq!(mixed.input_cache_read, None);
    }

    #[test]
    fn agent_prompt_provenance_takes_16_char_lowercase_sha256_prefix() {
        use sha2::{Digest, Sha256};
        let body = "Be crisp and direct.";
        let expected = hex::encode(Sha256::digest(body.as_bytes()))[..16].to_owned();
        let prov = AgentPromptProvenance::from_body(AgentPromptOrigin::User, 7, body);
        assert_eq!(prov.origin, AgentPromptOrigin::User);
        assert_eq!(prov.revision, 7);
        assert_eq!(prov.sha256.len(), 16);
        assert_eq!(prov.sha256, expected);
        assert_eq!(prov.sha256, prov.sha256.to_ascii_lowercase());
    }

    #[test]
    fn prompt_generation_state_is_stale_at_and_after_threshold() {
        let state = PromptGenerationState {
            generation_id: "gen-1".into(),
            started_at_ms: 1_000,
            guidance: Some("keep it brief".into()),
        };
        assert!(!state.is_stale(1_000, 500));
        assert!(!state.is_stale(1_499, 500));
        assert!(state.is_stale(1_500, 500));
        assert!(state.is_stale(2_000, 500));
        assert!(!state.is_stale(500, 500));
    }

    #[test]
    fn system_task_round_trips_snake_case_and_session_id_is_deterministic() {
        assert_eq!(
            SystemTask::GenerateAgentPrompt.as_str(),
            "generate_agent_prompt"
        );
        assert_eq!(
            SystemTask::parse("generate_agent_prompt"),
            Some(SystemTask::GenerateAgentPrompt)
        );
        assert_eq!(SystemTask::parse("generateAgentPrompt"), None);
        assert_eq!(SystemTask::parse("unknown"), None);
        assert_eq!(
            serde_json::to_string(&SystemTask::GenerateAgentPrompt).unwrap(),
            "\"generate_agent_prompt\""
        );
        assert_eq!(
            serde_json::from_str::<SystemTask>("\"generate_agent_prompt\"").unwrap(),
            SystemTask::GenerateAgentPrompt
        );
        assert_eq!(
            prompt_generation_session_id("bot-42"),
            "sys:prompt-gen:bot-42"
        );
    }
}
