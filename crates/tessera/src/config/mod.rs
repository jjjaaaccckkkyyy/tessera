//! Operator configuration. Every knob is a clap flag with an env twin, so the
//! precedence is flag > env > default; `RunConfig::from_args` then applies the
//! boot validations clap cannot express and reports the env name that failed.

mod args;
mod migrations;
mod rings;

use std::fmt;

use crate::envelope::{
    InferencePolicy, https_or_loopback_http, missing_route_credential, openrouter_only,
};
use crate::generation::IsoquantPricing;
use crate::outlet::StreamKnobs;
use crate::steering::SteeringKnobs;
use crate::task::task_entry_ttl_floor;

pub use crate::generation::{DEFAULT_ISOQUANT_BASE_URL, IsoquantConfig, default_isoquant_pricing};
pub use args::RunArgs;
use migrations::{
    reject_renamed_environment, reject_renamed_flags, reject_retired_flags, reject_retired_settings,
};
pub use rings::{
    DEFAULT_BRAVE_BASE_URL, DEFAULT_EXA_BASE_URL, DEFAULT_FIRECRAWL_BASE_URL,
    DEFAULT_OCTEN_BASE_URL, parse_isoquant_pricing,
};
use rings::{
    parse_fetch_config, parse_inference_routing, parse_langfuse, parse_mcp, parse_outlet,
    parse_search_config,
};

/// Db 24 on the shared dev server; dbs 0..=23 belong to other projects.
pub const DEV_REDIS_URI: &str = "redis://:password@localhost:6382/24";
pub use tessera_core::types::DEFAULT_OPENROUTER_MODEL;

pub const DEFAULT_INTAKE_PORT: u16 = 8090;
pub use tessera_core::types::DEFAULT_SEEN_TTL_SECONDS;
pub use tessera_store::context::DEFAULT_CONTEXT_TABLE_NAME;
/// The SQS visibility timeout plus the reclaim margin; a stale budget at or
/// under it would expire envelopes that are still being worked.
pub const STALE_ENVELOPE_FLOOR_MS: u64 = 35_000;
/// Slack between the heartbeat hold's stop and a redelivery's reclaim.
pub const RECLAIM_SAFETY_MARGIN_MS: u64 = 5_000;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("missing required configuration: {0}")]
    Missing(String),
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

pub(super) fn invalid(message: impl Into<String>) -> ConfigError {
    ConfigError::Invalid(message.into())
}

pub use tessera_mcp_server::config::{InferenceAdmission, IntakeConfig};

#[derive(Clone)]
pub struct InferenceConfig {
    pub openrouter_api_key: Option<String>,
    /// Endpoint override for the OpenRouter-compatible chat API.
    pub openrouter_base_url: Option<String>,
    pub isoquant_api_key: Option<String>,
    pub isoquant_base_url: String,
    /// Per-model Isoquant rates, built-in defaults overlaid with the
    /// operator's explicit entries.
    pub isoquant_pricing: IsoquantPricing,
    pub default_route: InferencePolicy,
    pub effort_default: crate::generation::Effort,
    pub effort_max: crate::generation::Effort,
    pub max_output_tokens: u64,
    pub temperature: f64,
    pub timeout_ms: u64,
    pub idle_timeout_ms: u64,
    pub recursion_limit: Option<u64>,
    pub inline_compact_enabled: bool,
    pub inline_compact_token_threshold: u64,
    pub inline_compact_keep_messages: usize,
    pub inline_compact_summary_target_tokens: u64,
    pub inline_compact_timeout_ms: u64,
    pub inline_compact_inference_routing: Option<InferencePolicy>,
}

impl From<InferenceConfig> for InferenceAdmission {
    fn from(config: InferenceConfig) -> Self {
        Self {
            default_route: config.default_route,
            openrouter_enabled: config
                .openrouter_api_key
                .as_deref()
                .is_some_and(|key| !key.trim().is_empty()),
            isoquant_enabled: config
                .isoquant_api_key
                .as_deref()
                .is_some_and(|key| !key.trim().is_empty()),
            effort_default: config.effort_default,
            effort_max: config.effort_max,
            max_output_tokens: config.max_output_tokens,
            temperature: config.temperature,
        }
    }
}

impl InferenceConfig {
    /// The per-envelope resolution ceilings for the generation responder.
    pub fn generation_config(&self, total_ceiling_ms: u64) -> crate::generation::GenerationConfig {
        crate::generation::GenerationConfig {
            effort_default: self.effort_default,
            effort_max: self.effort_max,
            max_output_tokens: self.max_output_tokens,
            temperature: self.temperature,
            timeout_ms: self.timeout_ms,
            idle_timeout_ms: self.idle_timeout_ms,
            recursion_limit: self.recursion_limit,
            total_ceiling_ms,
            compaction_enabled: self.inline_compact_enabled,
            compaction_token_threshold: self.inline_compact_token_threshold,
            compaction_keep_messages: self.inline_compact_keep_messages,
            compaction_summary_target_tokens: self.inline_compact_summary_target_tokens,
            compaction_timeout_ms: self.inline_compact_timeout_ms,
            compaction_inference_routing: self.inline_compact_inference_routing.clone(),
            has_openrouter_key: self
                .openrouter_api_key
                .as_deref()
                .is_some_and(|key| !key.trim().is_empty()),
            has_isoquant_key: self
                .isoquant_api_key
                .as_deref()
                .is_some_and(|key| !key.trim().is_empty()),
        }
    }
}

impl fmt::Debug for InferenceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InferenceConfig")
            .field(
                "openrouter_api_key",
                &self.openrouter_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("openrouter_base_url", &self.openrouter_base_url)
            .field(
                "isoquant_api_key",
                &self.isoquant_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("isoquant_base_url", &self.isoquant_base_url)
            .field("default_route", &self.default_route)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct RedisConfig {
    pub uri: String,
    pub key_prefix: String,
}

#[derive(Clone, Debug)]
pub struct SqsConfig {
    pub queue_url: String,
    pub claim_bucket: Option<String>,
    pub endpoint_url: Option<String>,
}

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub concurrency: u64,
    pub stale_envelope_ms: u64,
    pub record_ttl_seconds: u64,
    pub generation_total_ceiling_ms: u64,
    /// How long a heartbeat hold keeps beating: the generation ceiling, the
    /// worst outlet ladder, and the reclaim margin.
    pub hold_deadline_ms: u64,
    pub shutdown_grace_ms: u64,
    pub context_idle_ttl_seconds: u64,
    pub task_register_min_turns: u64,
    pub task_description_max_bytes: usize,
    pub task_entry_ttl_seconds: u64,
    pub task_list_max: usize,
}

pub use tessera_core::types::{
    DEFAULT_CORE_PROMPT_NAME, DEFAULT_FETCH_BUDGET_MS, DEFAULT_IDENTITY_PROMPT_NAME,
    DEFAULT_LANGFUSE_BASE_URL, DEFAULT_PERSONA_PROMPT_NAME, DEFAULT_PROMPT_LABEL,
    DEFAULT_TOOLS_GUIDE_PROMPT_NAME, LangfuseConfig, LangfuseCredentials,
};

#[derive(Clone, Debug)]
pub struct RunConfig {
    pub intake: IntakeConfig,
    pub auth_config_file: String,
    pub context_table: String,
    pub redis: RedisConfig,
    pub sqs: SqsConfig,
    pub inference: InferenceConfig,
    pub search: crate::generation::SearchConfig,
    pub fetch: crate::generation::FetchConfig,
    pub outlet: StreamKnobs,
    pub worker: WorkerConfig,
    pub langfuse: LangfuseConfig,
    pub mcp: crate::generation::mcp::McpConfig,
    pub steering: SteeringKnobs,
}

pub(super) fn present(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|v| !v.trim().is_empty())
}

impl RunConfig {
    pub fn from_args(args: &RunArgs) -> Result<Self, ConfigError> {
        reject_renamed_environment()?;
        reject_retired_settings()?;
        reject_renamed_flags(args)?;
        reject_retired_flags(args)?;
        let auth_config_file = present(&args.auth_config_file)
            .ok_or_else(|| ConfigError::Missing("AUTH_CONFIG_FILE".into()))?
            .trim()
            .to_owned();
        let context_table = args.context_table.trim().to_owned();
        if context_table.is_empty() {
            return Err(invalid("CONTEXT_TABLE must not be empty"));
        }
        let queue_url = present(&args.envelope_queue_url)
            .ok_or_else(|| ConfigError::Missing("ENVELOPE_QUEUE_URL".into()))?
            .to_owned();
        if !https_or_loopback_http(&queue_url) {
            return Err(invalid(
                "ENVELOPE_QUEUE_URL must be https (loopback http allowed)",
            ));
        }
        let claim_bucket = present(&args.s3_claim_check_bucket).map(str::to_owned);
        if let Some(bucket) = &claim_bucket
            && !is_bucket_name(bucket)
        {
            return Err(invalid(
                "S3_CLAIM_CHECK_BUCKET must be a bucket name, not a URL or path",
            ));
        }
        let endpoint_url = present(&args.run_sqs_s3_endpoint_url).map(str::to_owned);
        if let Some(endpoint) = &endpoint_url
            && url::Url::parse(endpoint).is_err()
        {
            return Err(invalid("RUN_SQS_S3_ENDPOINT_URL must be a URL"));
        }
        if args.message_state_ttl_seconds < 1 {
            return Err(invalid("MESSAGE_STATE_TTL_SECONDS must be at least 1"));
        }
        if args.generation_concurrency < 1 {
            return Err(invalid("GENERATION_CONCURRENCY must be at least 1"));
        }
        if args.envelope_max_age_ms <= STALE_ENVELOPE_FLOOR_MS {
            return Err(invalid(format!(
                "ENVELOPE_MAX_AGE_MS must be greater than {STALE_ENVELOPE_FLOOR_MS}"
            )));
        }
        let outlet = parse_outlet(args)?;
        if args.steering_settled_window_seconds < 1 {
            return Err(invalid(
                "STEERING_SETTLED_WINDOW_SECONDS must be at least 1",
            ));
        }
        if args.steering_max_text_bytes < 1 {
            return Err(invalid("STEERING_MAX_TEXT_BYTES must be at least 1"));
        }
        if args.generation_total_timeout_ceiling_ms < 100 {
            return Err(invalid(
                "GENERATION_TOTAL_TIMEOUT_CEILING_MS must be at least 100",
            ));
        }
        if args.context_idle_ttl_seconds < 1 {
            return Err(invalid("CONTEXT_IDLE_TTL_SECONDS must be at least 1"));
        }
        if args.task_persist_estimated_turns_threshold < 1 {
            return Err(invalid(
                "TASK_PERSIST_ESTIMATED_TURNS_THRESHOLD must be at least 1",
            ));
        }
        if args.task_description_max_bytes < 1 {
            return Err(invalid("TASK_DESCRIPTION_MAX_BYTES must be at least 1"));
        }
        if args.task_list_max < 1 {
            return Err(invalid("TASK_LIST_MAX must be at least 1"));
        }
        if args.task_entry_ttl_seconds.is_some_and(|ttl| ttl < 1) {
            return Err(invalid("TASK_ENTRY_TTL_SECONDS must be at least 1"));
        }
        // Legacy `--openrouter-*` inputs feed the canonical knobs when the
        // canonical flag/env is unset, and name themselves in errors — like
        // the source, the canonical spelling wins when both are set.
        let effort_default_opt = args
            .generation_effort_default
            .or(args.openrouter_effort_default)
            .unwrap_or(crate::generation::Effort::Low);
        let effort_max_opt = args
            .generation_effort_max
            .or(args.openrouter_effort_max)
            .unwrap_or(crate::generation::Effort::Max);
        let (max_output_tokens_opt, max_output_tokens_source) = match (
            args.generation_max_output_tokens,
            args.openrouter_max_output_tokens,
        ) {
            (Some(v), _) => (v, "GENERATION_MAX_OUTPUT_TOKENS"),
            (None, Some(v)) => (v, "OPENROUTER_MAX_OUTPUT_TOKENS"),
            (None, None) => (4096, "GENERATION_MAX_OUTPUT_TOKENS"),
        };
        let (temperature_opt, temperature_source) =
            match (args.generation_temperature, args.openrouter_temperature) {
                (Some(v), _) => (v, "GENERATION_TEMPERATURE"),
                (None, Some(v)) => (v, "OPENROUTER_TEMPERATURE"),
                (None, None) => (0.9, "GENERATION_TEMPERATURE"),
            };
        let generation_total_timeout_default_ms = args.generation_total_timeout_default_ms;
        if generation_total_timeout_default_ms < 100 {
            return Err(invalid(
                "GENERATION_TOTAL_TIMEOUT_DEFAULT_MS must be at least 100",
            ));
        }
        if generation_total_timeout_default_ms >= args.generation_total_timeout_ceiling_ms {
            return Err(invalid(format!(
                "GENERATION_TOTAL_TIMEOUT_DEFAULT_MS ({generation_total_timeout_default_ms}) must be below GENERATION_TOTAL_TIMEOUT_CEILING_MS ({}) so a silent push settles inside its ceiling",
                args.generation_total_timeout_ceiling_ms
            )));
        }
        if args.generation_stream_idle_timeout_ms < 100 {
            return Err(invalid(
                "GENERATION_STREAM_IDLE_TIMEOUT_MS must be at least 100",
            ));
        }
        if let Some(ceiling) = args.generation_graph_step_ceiling
            && ceiling < crate::generation::RECURSION_FLOOR
        {
            return Err(invalid(format!(
                "GENERATION_GRAPH_STEP_CEILING ({ceiling}) must cover the fixed graph recursion floor ({})",
                crate::generation::RECURSION_FLOOR
            )));
        }
        if max_output_tokens_opt < 1 {
            return Err(invalid(format!(
                "{max_output_tokens_source} must be at least 1"
            )));
        }
        if !temperature_opt.is_finite() || !(0.0..=2.0).contains(&temperature_opt) {
            return Err(invalid(format!(
                "{temperature_source} must be between 0 and 2"
            )));
        }

        let search = parse_search_config(args)?;
        let fetch = parse_fetch_config(args, search.tool_timeout_ms)?;
        let hold_deadline_ms =
            heartbeat_stop_bound_ms(args.generation_total_timeout_ceiling_ms, &outlet);
        let shutdown_grace_ms = args.shutdown_grace_ms.unwrap_or(hold_deadline_ms);
        if shutdown_grace_ms < hold_deadline_ms {
            return Err(invalid(format!(
                "SHUTDOWN_GRACE_MS ({shutdown_grace_ms}) must be at least the heartbeat hold's stop bound ({hold_deadline_ms} = GENERATION_TOTAL_TIMEOUT_CEILING_MS + the worst outlet ladder + {RECLAIM_SAFETY_MARGIN_MS}); a shorter grace cancels attempts that could still settle"
            )));
        }
        let max_backlog = match args.intake_queue_depth_limit {
            Some(0) => return Err(invalid("INTAKE_QUEUE_DEPTH_LIMIT must be at least 1")),
            Some(explicit) => explicit,
            None => {
                intake_max_backlog_default(args.generation_concurrency, args.envelope_max_age_ms)
            }
        };
        let openrouter_base_url = match present(&args.openrouter_base_url) {
            Some(url) => {
                if url::Url::parse(url).is_err() {
                    return Err(invalid("OPENROUTER_BASE_URL must be a URL"));
                }
                Some(url.to_owned())
            }
            None => None,
        };
        let default_route = match present(&args.generation_inference_routing) {
            Some(raw) => parse_inference_routing(raw)?,
            None => {
                if args.openrouter_model.trim().is_empty() {
                    return Err(invalid("OPENROUTER_MODEL must not be empty"));
                }
                openrouter_only(args.openrouter_model.trim())
            }
        };
        if url::Url::parse(&args.isoquant_base_url).is_err() {
            return Err(invalid("ISOQUANT_BASE_URL must be a URL"));
        }
        let isoquant_pricing = parse_isoquant_pricing(args.isoquant_pricing.as_deref())?;
        // Every default-policy leg needs its key up front: boot without one
        // would only fail per push. Refuse here instead, before serving
        // anything. Per-push policies re-check at intake.
        let openrouter_api_key = present(&args.openrouter_api_key).map(str::to_owned);
        let isoquant_api_key = present(&args.isoquant_api_key).map(str::to_owned);
        if let Some(missing) = missing_route_credential(
            &default_route,
            openrouter_api_key.as_deref(),
            isoquant_api_key.as_deref(),
        ) {
            let flag = if missing.starts_with("ISOQUANT") {
                "isoquantApiKey"
            } else {
                "openrouterApiKey"
            };
            return Err(ConfigError::Missing(format!(
                "missing required configuration: {flag} ({missing})"
            )));
        }
        let reply_defaults = crate::envelope::InferenceSettingsDefaults {
            effort_default: effort_default_opt,
            effort_max: effort_max_opt,
            max_output_tokens: max_output_tokens_opt,
            temperature: temperature_opt,
        };
        if let Some(issue) = crate::envelope::incompatible_effort_for(&default_route, |route| {
            crate::envelope::resolve_route_settings(route, None, None, None, reply_defaults).effort
        }) {
            return Err(invalid(issue));
        }
        let inline_compact_enabled =
            on_off("INLINE_COMPACT_ENABLED", &args.inline_compact_enabled)?;
        if args.inline_compact_keep_messages < 1 {
            return Err(invalid("INLINE_COMPACT_KEEP_MESSAGES must be at least 1"));
        }
        if args.inline_compact_summary_target_tokens < 1 {
            return Err(invalid(
                "INLINE_COMPACT_SUMMARY_TARGET_TOKENS must be at least 1",
            ));
        }
        if args.inline_compact_summary_target_tokens > u64::MAX / crate::generation::BYTES_PER_TOKEN
        {
            return Err(invalid(
                "INLINE_COMPACT_SUMMARY_TARGET_TOKENS exceeds the summary byte ceiling",
            ));
        }
        if args.inline_compact_timeout_ms < 100 {
            return Err(invalid("INLINE_COMPACT_TIMEOUT_MS must be at least 100"));
        }
        let inline_compact_inference_routing = match present(&args.inline_compact_inference_routing)
        {
            Some(raw) => {
                let value: serde_json::Value = serde_json::from_str(raw).map_err(|_| {
                    invalid(
                        "INLINE_COMPACT_INFERENCE_ROUTING must be a non-empty JSON array of inference routes",
                    )
                })?;
                let policy = crate::envelope::parse_inference_policy(&value).map_err(|_| {
                    invalid(
                        "INLINE_COMPACT_INFERENCE_ROUTING must be a non-empty JSON array of inference routes",
                    )
                })?;
                if let Some(missing) = missing_route_credential(
                    &policy,
                    openrouter_api_key.as_deref(),
                    isoquant_api_key.as_deref(),
                ) {
                    let flag = if missing.starts_with("ISOQUANT") {
                        "isoquantApiKey"
                    } else {
                        "openrouterApiKey"
                    };
                    return Err(ConfigError::Missing(format!(
                        "missing required configuration: {flag} ({missing})"
                    )));
                }
                if let Some(issue) = crate::envelope::incompatible_effort_for(&policy, |route| {
                    crate::envelope::resolve_compaction_route_settings(route).effort
                }) {
                    return Err(invalid(issue));
                }
                if let Some(issue) = crate::envelope::compaction_output_budget_issue(
                    "INLINE_COMPACT_INFERENCE_ROUTING",
                    &policy,
                    args.inline_compact_summary_target_tokens,
                    "INLINE_COMPACT_SUMMARY_TARGET_TOKENS",
                ) {
                    return Err(invalid(issue));
                }
                Some(policy)
            }
            None => None,
        };
        Ok(Self {
            intake: IntakeConfig {
                port: args.port,
                body_warn_bytes: args.body_warn_bytes,
                seen_ttl_seconds: args.message_state_ttl_seconds,
                max_backlog,
            },
            auth_config_file,
            context_table,
            redis: RedisConfig {
                uri: args.redis_uri.clone(),
                key_prefix: args.redis_key_prefix.clone(),
            },
            sqs: SqsConfig {
                queue_url,
                claim_bucket,
                endpoint_url,
            },
            inference: InferenceConfig {
                openrouter_api_key,
                openrouter_base_url,
                isoquant_api_key,
                isoquant_base_url: args.isoquant_base_url.clone(),
                isoquant_pricing,
                default_route,
                effort_default: effort_default_opt,
                effort_max: effort_max_opt,
                max_output_tokens: max_output_tokens_opt,
                temperature: temperature_opt,
                timeout_ms: generation_total_timeout_default_ms,
                idle_timeout_ms: args.generation_stream_idle_timeout_ms,
                recursion_limit: args.generation_graph_step_ceiling,
                inline_compact_enabled,
                inline_compact_token_threshold: args.inline_compact_token_threshold,
                inline_compact_keep_messages: args.inline_compact_keep_messages,
                inline_compact_summary_target_tokens: args.inline_compact_summary_target_tokens,
                inline_compact_timeout_ms: args.inline_compact_timeout_ms,
                inline_compact_inference_routing,
            },
            search,
            fetch,
            outlet,
            langfuse: parse_langfuse(args)?,
            steering: SteeringKnobs {
                settled_window_seconds: args.steering_settled_window_seconds,
                record_ttl_seconds: args.message_state_ttl_seconds,
                max_text_bytes: args.steering_max_text_bytes,
            },
            worker: WorkerConfig {
                concurrency: args.generation_concurrency,
                stale_envelope_ms: args.envelope_max_age_ms,
                record_ttl_seconds: args.message_state_ttl_seconds,
                generation_total_ceiling_ms: args.generation_total_timeout_ceiling_ms,
                hold_deadline_ms,
                shutdown_grace_ms,
                context_idle_ttl_seconds: args.context_idle_ttl_seconds,
                task_register_min_turns: args.task_persist_estimated_turns_threshold,
                task_description_max_bytes: args.task_description_max_bytes,
                task_entry_ttl_seconds: task_entry_ttl(args),
                task_list_max: args.task_list_max,
            },
            mcp: parse_mcp(args)?,
        })
    }
}

pub(super) fn on_off(option: &str, raw: &str) -> Result<bool, ConfigError> {
    match raw.trim() {
        "on" => Ok(true),
        "off" => Ok(false),
        _ => Err(invalid(format!("{option} must be `on` or `off`"))),
    }
}

/// The task entry TTL: the explicit knob wins when it covers the
/// generation-ceiling floor, else the floor applies so a push never outlives
/// its entry.
fn task_entry_ttl(args: &RunArgs) -> u64 {
    let floor = task_entry_ttl_floor(args.generation_total_timeout_ceiling_ms);
    args.task_entry_ttl_seconds
        .map(|explicit| explicit.max(floor))
        .unwrap_or(floor)
}

/// The heartbeat hold's stop bound: the generation ceiling, then the worst
/// outlet ladder, then the reclaim margin.
pub fn heartbeat_stop_bound_ms(generation_total_ceiling_ms: u64, outlet: &StreamKnobs) -> u64 {
    let ladder = u64::try_from(outlet.worst_case().as_millis()).unwrap_or(u64::MAX);
    generation_total_ceiling_ms
        .saturating_add(ladder)
        .saturating_add(RECLAIM_SAFETY_MARGIN_MS)
}

/// Half of what the drain tier can work through inside the stale budget at
/// one envelope per 15 s per worker, and never below 1.
pub fn intake_max_backlog_default(worker_concurrency: u64, stale_envelope_ms: u64) -> u64 {
    (worker_concurrency.saturating_mul(stale_envelope_ms) / 15_000 / 2).max(1)
}

/// S3 general-purpose bucket naming: 3..=63 of `a-z0-9.-`, alphanumeric at
/// both ends.
fn is_bucket_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (3..=63).contains(&bytes.len())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'.' || *b == b'-')
        && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
}
