//! `tessera postprocess`: the queued compaction consumer (queue_and_sink).
//!
//! The drain's settle fast path compacts inline when the store crosses the
//! message cap; this consumer owns the queued path: it drains the
//! postprocess queue (one job per settled attempt, minted by the settle
//! hookup), admits inline versus claim-check bodies, applies the
//! [`crate::postprocess::compaction_gate`] against the store, runs the
//! shared [`crate::compaction::compact_loaded`] inference for Compact
//! verdicts, and POSTs the v2 delivery through the
//! [`crate::postprocess::SummarySink`].
//!
//! Per-job lifecycle mirrors the source `postprocess-run.ts`: the deadline
//! derives from the visibility timeout minus the fixed 30 s margin (a window
//! at or under it cuts the job immediately), and the delete gate deletes
//! only when no summary is owed or the owed summary delivered — anything
//! else stays for redelivery until the queue redrive parks it on the DLQ.
//!
//! Source parity: `postprocess.ts` (the 29 consumer flags, carried here
//! under the canonical `POSTPROCESS_*` / `COMPACTION_*` / `COMPACTION_SINK_*`
//! env names) and `postprocess-run.ts` (admit, deadline, delete gate, sink
//! POST, worker loops, shutdown grace). Tessera adaptations: no conversation
//! id (agent + interface), no Langfuse prompt fetch (the bundled template
//! serves under the configured prompt name), no tracing spans.

use std::time::Duration;

use crate::claim_check::{CLAIM_CHECK_FETCH_TIMEOUT, ClaimCheckFetchError, ClaimCheckStore};
use crate::compaction::{
    BUNDLED_COMPACTION_TEMPLATE, COMPACTION_PROMPT_NAME, LoadedCompaction, compact_loaded,
};
use crate::config::{
    DEFAULT_ISOQUANT_BASE_URL, DEFAULT_LANGFUSE_BASE_URL, DEV_REDIS_URI, parse_isoquant_pricing,
};
use crate::context::{AgentContext, ContextStore, ContextStorePort};
use crate::envelope::{InferencePolicy, missing_route_credential};
use crate::generation::{Effort, GenerationConfig, Generator, IsoquantConfig, OpenRouterConfig};
use crate::keys::{DEFAULT_KEY_PREFIX, Keys};
use crate::postprocess::{
    CompactionGateConfig, CompactionGateDecision, DEFAULT_COMPACTION_KEEP_MESSAGES,
    DEFAULT_COMPACTION_MESSAGE_THRESHOLD, DEFAULT_COMPACTION_SUMMARY_TARGET_TOKENS,
    DEFAULT_COMPACTION_TOKEN_THRESHOLD, JOB_DEADLINE_MARGIN_SECONDS,
    POSTPROCESS_CLAIM_CHECK_MAX_BODY_BYTES, PostprocessJob, SummarySink, build_summary_delivery,
    compaction_gate, delete_gate, job_deadline_at, parse_claim_pointer, parse_postprocess_job,
    postprocess_claim_check_key,
};
use crate::sqs::SqsFabric;

/// Long-poll window per receive, like the source 20 s poll.
const POLL_WAIT_SECONDS: i32 = 20;
/// SIGTERM/SIGINT drain grace default: in-flight jobs run to their deadline
/// under this bound, then the process exits and visibility redrives them.
const DEFAULT_SHUTDOWN_GRACE_MS: u64 = 30_000;
/// Inference backstops for one compaction leg (the daemon's silent-push and
/// idle defaults); the per-job deadline still cuts first.
const COMPACTION_TOTAL_TIMEOUT_MS: u64 = 60_000;
const COMPACTION_STREAM_IDLE_TIMEOUT_MS: u64 = 35_000;
const COMPACTION_TOTAL_CEILING_MS: u64 = 115_000;

/// `tessera postprocess` flags: the source's 29 consumer flags under the
/// canonical env names, plus the Tessera SQS/Redis seams the consumer needs
/// (`RUN_SQS_S3_ENDPOINT_URL`, `REDIS_URI`, `REDIS_KEY_PREFIX`).
#[derive(Clone, clap::Args)]
pub struct PostprocessArgs {
    /// SQS queue URL the consumer drains — one postprocess job per settled
    /// attempt (standard queue; dead-lettering is the queue's redrive
    /// policy). Full HTTPS URL (a plain-http loopback URL is admitted for
    /// the LocalStack dev profile). Required.
    #[arg(long, env = "POSTPROCESS_QUEUE_URL")]
    pub postprocess_queue_url: Option<String>,
    /// AWS region of the postprocess queue (unset = the standard AWS chain
    /// resolves region and credentials).
    #[arg(long, env = "AWS_REGION")]
    pub aws_region: Option<String>,
    /// The claim-check S3 bucket postprocess jobs past the SQS inline bound
    /// lift their bytes into (a bucket name, never a URL or ARN; job objects
    /// live under `gordon-postprocess/`); absent means each pointer receive
    /// logs one ERROR and leaves the message for redelivery until the queue
    /// redrive parks it on the DLQ.
    #[arg(long, env = "S3_CLAIM_CHECK_BUCKET")]
    pub s3_claim_check_bucket: Option<String>,
    /// Endpoint override for SQS and S3 (LocalStack).
    #[arg(long, env = "RUN_SQS_S3_ENDPOINT_URL")]
    pub run_sqs_s3_endpoint_url: Option<String>,
    /// Redis URI backing the context store the consumer compacts.
    #[arg(long, env = "REDIS_URI", default_value = DEV_REDIS_URI, hide_env_values = true)]
    pub redis_uri: String,
    /// Redis key prefix scoping the context store.
    #[arg(long, env = "REDIS_KEY_PREFIX", default_value = DEFAULT_KEY_PREFIX)]
    pub redis_key_prefix: String,
    /// Worker loops against the queue — one message per receive per worker,
    /// N-replica-safe against one queue (>= 1).
    #[arg(long, env = "POSTPROCESS_WORKERS", default_value_t = 1)]
    pub postprocess_workers: u64,
    /// Per-receive invisibility window (s, must exceed the derived
    /// deadline's fixed 30 s margin — the per-job deadline derives from
    /// it). Job invisibility tracks job duration without touching
    /// queue-side config.
    #[arg(
        long,
        env = "POSTPROCESS_VISIBILITY_TIMEOUT_SECONDS",
        default_value_t = 300
    )]
    pub postprocess_visibility_timeout_seconds: u64,
    /// SIGTERM/SIGINT drain grace before forced exit (ms, >= 1000) — the
    /// stop halts new receives, drains in-flight jobs under this bound, then
    /// exits (an unfinished job is cut UNDELETED and redelivers via
    /// visibility).
    #[arg(long, env = "SHUTDOWN_GRACE_MS", default_value_t = DEFAULT_SHUTDOWN_GRACE_MS)]
    pub shutdown_grace_ms: u64,
    /// Postprocess compaction inference routes as a non-empty JSON array in
    /// fallback order (required).
    #[arg(long, env = "POSTPROCESS_COMPACT_INFERENCE_ROUTING")]
    pub postprocess_compact_inference_routing: Option<String>,
    /// Compaction prompt name recorded on compaction runs; the bundled
    /// template serves (no upstream lookup).
    #[arg(long, env = "POSTPROCESS_COMPACT_PROMPT_NAME", default_value = COMPACTION_PROMPT_NAME)]
    pub postprocess_compact_prompt_name: String,
    /// Minimum number of recent messages kept unsummarized verbatim from
    /// the anchor message onward (>= 1).
    #[arg(long, env = "POSTPROCESS_COMPACT_KEEP_MESSAGES", default_value_t = DEFAULT_COMPACTION_KEEP_MESSAGES)]
    pub postprocess_compact_keep_messages: usize,
    /// Estimated token threshold above which postprocess compaction
    /// triggers (> n, >= 0).
    #[arg(long, env = "POSTPROCESS_COMPACT_TOKEN_THRESHOLD", default_value_t = DEFAULT_COMPACTION_TOKEN_THRESHOLD)]
    pub postprocess_compact_token_threshold: usize,
    /// Message count threshold above which postprocess compaction triggers
    /// (> n, >= 0).
    #[arg(long, env = "POSTPROCESS_COMPACT_MESSAGE_THRESHOLD", default_value_t = DEFAULT_COMPACTION_MESSAGE_THRESHOLD)]
    pub postprocess_compact_message_threshold: usize,
    /// Target summary token budget; sets `{{targetWords}}` (0.75x) and
    /// `{{targetTokens}}` in the compaction system prompt (>= 1, default 8000);
    /// output token cap is configured per route in
    /// `--postprocess-compact-inference-routing` (8000 when omitted).
    #[arg(long, env = "POSTPROCESS_COMPACT_SUMMARY_TARGET_TOKENS", default_value_t = DEFAULT_COMPACTION_SUMMARY_TARGET_TOKENS)]
    pub postprocess_compact_summary_target_tokens: u64,
    /// Isoquant.
    #[arg(long, env = "ISOQUANT_API_KEY", hide_env_values = true)]
    pub isoquant_api_key: Option<String>,
    /// Isoquant Chat Completions base URL.
    #[arg(long, env = "ISOQUANT_BASE_URL", default_value = DEFAULT_ISOQUANT_BASE_URL)]
    pub isoquant_base_url: String,
    /// Isoquant per-model USD rates per million tokens as a strict JSON
    /// object; explicit entries override the built-in defaults per model.
    #[arg(long, env = "ISOQUANT_PRICING")]
    pub isoquant_pricing: Option<String>,
    /// OpenRouter API key, required when postprocess inference selects
    /// OpenRouter.
    #[arg(long, env = "OPENROUTER_API_KEY", hide_env_values = true)]
    pub openrouter_api_key: Option<String>,
    /// OpenRouter OpenAI-compatible base URL.
    #[arg(long, env = "OPENROUTER_BASE_URL")]
    pub openrouter_base_url: Option<String>,
    /// Reserved OpenRouter attribution URL (accepted for source parity; the
    /// inference client sends no attribution headers yet).
    #[arg(long, env = "OPENROUTER_SITE_URL")]
    pub openrouter_site_url: Option<String>,
    /// Reserved OpenRouter attribution name (accepted for source parity; the
    /// inference client sends no attribution headers yet).
    #[arg(long, env = "OPENROUTER_SITE_NAME")]
    pub openrouter_site_name: Option<String>,
    /// Reserved OpenRouter attribution categories (accepted for source
    /// parity; the inference client sends no attribution headers yet).
    #[arg(long, env = "OPENROUTER_APP_CATEGORIES")]
    pub openrouter_app_categories: Option<String>,
    /// Reserved Langfuse public key (accepted for source parity; the
    /// consumer runs untraced on the bundled template).
    #[arg(long, env = "LANGFUSE_PUBLIC_KEY", hide_env_values = true)]
    pub langfuse_public_key: Option<String>,
    /// Reserved Langfuse secret key (accepted for source parity; the
    /// consumer runs untraced on the bundled template).
    #[arg(long, env = "LANGFUSE_SECRET_KEY", hide_env_values = true)]
    pub langfuse_secret_key: Option<String>,
    /// Reserved Langfuse base URL (accepted for source parity).
    #[arg(long, env = "LANGFUSE_BASE_URL", default_value = DEFAULT_LANGFUSE_BASE_URL)]
    pub langfuse_base_url: String,
    /// Reserved Langfuse environment label (accepted for source parity).
    #[arg(long, env = "LANGFUSE_ENVIRONMENT")]
    pub langfuse_environment: Option<String>,
    /// Reserved ambient-facts mask posture (accepted for source parity;
    /// must be `on` or `off`).
    #[arg(long, env = "LANGFUSE_MASK_AMBIENT", default_value = "on")]
    pub langfuse_mask_ambient: String,
    /// Reserved prompt-resolution budget in ms (accepted for source parity;
    /// >= 100).
    #[arg(
        long,
        env = "LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS",
        default_value_t = 5_000
    )]
    pub langfuse_prompt_resolution_budget_ms: u64,
    /// Compaction sink URL the fresh summary POSTs to — digest-proved
    /// egress (the outlet proof scheme reused verbatim); required with
    /// `--postprocess-compact-sink-secret`.
    #[arg(long, env = "POSTPROCESS_COMPACT_SINK_URL")]
    pub postprocess_compact_sink_url: Option<String>,
    /// Shared secret keying the sink POST's digest proof (HMAC-SHA3-512,
    /// `x-timestamp` + `x-digest`); required with `--postprocess-compact-sink-url`.
    #[arg(long, env = "POSTPROCESS_COMPACT_SINK_SECRET", hide_env_values = true)]
    pub postprocess_compact_sink_secret: Option<String>,
    #[arg(long = "postprocess-inference-routing", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_postprocess_inference_routing: Option<String>,
    #[arg(long = "postprocess-openrouter-model", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_postprocess_openrouter_model: Option<String>,
    #[arg(long = "compaction-prompt-name", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_compaction_prompt_name: Option<String>,
    #[arg(long = "compaction-keep-messages", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_compaction_keep_messages: Option<String>,
    #[arg(long = "compaction-token-threshold", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_compaction_token_threshold: Option<String>,
    #[arg(long = "compaction-message-threshold", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_compaction_message_threshold: Option<String>,
    #[arg(long = "compaction-summary-target-tokens", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_compaction_summary_target_tokens: Option<String>,
    #[arg(long = "compaction-sink-url", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_compaction_sink_url: Option<String>,
    #[arg(long = "compaction-sink-secret", hide = true, num_args = 0..=1, default_missing_value = "")]
    pub retired_compaction_sink_secret: Option<String>,
}
impl std::fmt::Debug for PostprocessArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostprocessArgs")
            .field("postprocess_queue_url", &self.postprocess_queue_url)
            .field("aws_region", &self.aws_region)
            .field("s3_claim_check_bucket", &self.s3_claim_check_bucket)
            .field("run_sqs_s3_endpoint_url", &self.run_sqs_s3_endpoint_url)
            .field("redis_uri", &"<redacted>")
            .field("redis_key_prefix", &self.redis_key_prefix)
            .field("postprocess_workers", &self.postprocess_workers)
            .field(
                "postprocess_visibility_timeout_seconds",
                &self.postprocess_visibility_timeout_seconds,
            )
            .field("shutdown_grace_ms", &self.shutdown_grace_ms)
            .field(
                "postprocess_compact_inference_routing",
                &self.postprocess_compact_inference_routing,
            )
            .field(
                "postprocess_compact_prompt_name",
                &self.postprocess_compact_prompt_name,
            )
            .field(
                "postprocess_compact_keep_messages",
                &self.postprocess_compact_keep_messages,
            )
            .field(
                "postprocess_compact_token_threshold",
                &self.postprocess_compact_token_threshold,
            )
            .field(
                "postprocess_compact_message_threshold",
                &self.postprocess_compact_message_threshold,
            )
            .field(
                "postprocess_compact_summary_target_tokens",
                &self.postprocess_compact_summary_target_tokens,
            )
            .field(
                "isoquant_api_key",
                &self.isoquant_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("isoquant_base_url", &self.isoquant_base_url)
            .field("isoquant_pricing", &self.isoquant_pricing)
            .field(
                "openrouter_api_key",
                &self.openrouter_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("openrouter_base_url", &self.openrouter_base_url)
            .field("openrouter_site_url", &self.openrouter_site_url)
            .field("openrouter_site_name", &self.openrouter_site_name)
            .field("openrouter_app_categories", &self.openrouter_app_categories)
            .field(
                "langfuse_public_key",
                &self.langfuse_public_key.as_ref().map(|_| "<redacted>"),
            )
            .field(
                "langfuse_secret_key",
                &self.langfuse_secret_key.as_ref().map(|_| "<redacted>"),
            )
            .field("langfuse_base_url", &self.langfuse_base_url)
            .field("langfuse_environment", &self.langfuse_environment)
            .field("langfuse_mask_ambient", &self.langfuse_mask_ambient)
            .field(
                "langfuse_prompt_resolution_budget_ms",
                &self.langfuse_prompt_resolution_budget_ms,
            )
            .field(
                "postprocess_compact_sink_url",
                &self.postprocess_compact_sink_url,
            )
            .field(
                "postprocess_compact_sink_secret",
                &self
                    .postprocess_compact_sink_secret
                    .as_ref()
                    .map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// The resolved consumer configuration: every boot validation clap cannot
/// express, with the env name that failed.
#[derive(Clone, Debug)]
pub struct PostprocessConfig {
    pub queue_url: String,
    pub region: Option<String>,
    pub claim_bucket: Option<String>,
    pub endpoint_url: Option<String>,
    pub redis_uri: String,
    pub redis_key_prefix: String,
    pub workers: usize,
    pub visibility_seconds: u64,
    pub shutdown_grace: Duration,
    pub default_route: InferencePolicy,
    pub openrouter_api_key: Option<String>,
    pub openrouter_base_url: Option<String>,
    pub isoquant_api_key: Option<String>,
    pub isoquant_base_url: String,
    pub isoquant_pricing: crate::generation::IsoquantPricing,
    pub prompt_name: String,
    pub gate: CompactionGateConfig,
    pub summary_target_tokens: u64,
    pub generation: GenerationConfig,
    pub sink_url: String,
    pub sink_secret: String,
    pub context_idle_ttl_seconds: u64,
}

fn non_empty(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|value| !value.trim().is_empty())
}

fn is_bucket_name(name: &str) -> bool {
    !name.is_empty()
        && !name.contains("://")
        && !name.contains('/')
        && !name.starts_with('.')
        && !name.ends_with('.')
}

impl PostprocessConfig {
    pub fn from_args(args: &PostprocessArgs) -> Result<Self, String> {
        reject_retired_postprocess(args)?;
        let queue_url = non_empty(&args.postprocess_queue_url)
            .ok_or_else(|| "missing required configuration: POSTPROCESS_QUEUE_URL".to_owned())?
            .to_owned();
        if !crate::envelope::https_or_loopback_http(&queue_url) {
            return Err(
                "invalid configuration: POSTPROCESS_QUEUE_URL must be https (loopback http allowed)"
                    .into(),
            );
        }
        if args.postprocess_visibility_timeout_seconds <= JOB_DEADLINE_MARGIN_SECONDS {
            return Err(format!(
                "invalid configuration: POSTPROCESS_VISIBILITY_TIMEOUT_SECONDS must exceed the derived deadline's fixed margin ({JOB_DEADLINE_MARGIN_SECONDS} s) — a window at or below it derives a zero deadline (every job instantly cut, redelivering to the DLQ)"
            ));
        }
        if args.postprocess_workers < 1 {
            return Err("invalid configuration: POSTPROCESS_WORKERS must be at least 1".into());
        }
        if args.shutdown_grace_ms < 1_000 {
            return Err("invalid configuration: SHUTDOWN_GRACE_MS must be at least 1000".into());
        }
        if args.postprocess_compact_keep_messages < 1 {
            return Err(
                "invalid configuration: POSTPROCESS_COMPACT_KEEP_MESSAGES must be at least 1"
                    .into(),
            );
        }
        if args.postprocess_compact_summary_target_tokens < 1 {
            return Err(
                "invalid configuration: POSTPROCESS_COMPACT_SUMMARY_TARGET_TOKENS must be at least 1"
                    .into(),
            );
        }
        if args.langfuse_prompt_resolution_budget_ms < 100 {
            return Err(
                "invalid configuration: LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS must be at least 100"
                    .into(),
            );
        }
        match args.langfuse_mask_ambient.trim() {
            "on" | "off" => {}
            _ => {
                return Err(
                    "invalid configuration: LANGFUSE_MASK_AMBIENT must be `on` or `off`".into(),
                );
            }
        }
        if let Some(url) = non_empty(&args.openrouter_site_url)
            && url::Url::parse(url).is_err()
        {
            return Err("invalid configuration: OPENROUTER_SITE_URL must be a URL".into());
        }
        if url::Url::parse(&args.isoquant_base_url).is_err() {
            return Err("invalid configuration: ISOQUANT_BASE_URL must be a URL".into());
        }
        if url::Url::parse(&args.langfuse_base_url).is_err() {
            return Err("invalid configuration: LANGFUSE_BASE_URL must be a URL".into());
        }
        let raw_routing = non_empty(&args.postprocess_compact_inference_routing).ok_or_else(|| {
            "missing required configuration: postprocessCompactInferenceRouting (POSTPROCESS_COMPACT_INFERENCE_ROUTING)".to_owned()
        })?;
        let value: serde_json::Value = serde_json::from_str(raw_routing).map_err(|error| {
            format!(
                "invalid configuration: POSTPROCESS_COMPACT_INFERENCE_ROUTING must be JSON: {error}"
            )
        })?;
        let default_route = crate::envelope::parse_inference_policy(&value).map_err(|detail| {
            format!("invalid configuration: POSTPROCESS_COMPACT_INFERENCE_ROUTING ({detail})")
        })?;
        let openrouter_api_key = non_empty(&args.openrouter_api_key).map(str::to_owned);
        let isoquant_api_key = non_empty(&args.isoquant_api_key).map(str::to_owned);
        if let Some(missing) = missing_route_credential(
            &default_route,
            openrouter_api_key.as_deref(),
            isoquant_api_key.as_deref(),
        ) {
            return Err(format!("missing required configuration: {missing}"));
        }
        if let Some(issue) = crate::envelope::incompatible_effort_for(&default_route, |route| {
            crate::envelope::resolve_compaction_route_settings(route).effort
        }) {
            return Err(format!("invalid configuration: {issue}"));
        }
        let summary_target_tokens = args.postprocess_compact_summary_target_tokens;
        if let Some(issue) = crate::envelope::compaction_output_budget_issue(
            "POSTPROCESS_COMPACT_INFERENCE_ROUTING",
            &default_route,
            summary_target_tokens,
            "POSTPROCESS_COMPACT_SUMMARY_TARGET_TOKENS",
        ) {
            return Err(format!("invalid configuration: {issue}"));
        }
        let claim_bucket = non_empty(&args.s3_claim_check_bucket).map(str::to_owned);
        if let Some(bucket) = &claim_bucket
            && !is_bucket_name(bucket)
        {
            return Err(
                "invalid configuration: S3_CLAIM_CHECK_BUCKET must be a bucket name, not a URL or path"
                    .into(),
            );
        }
        let endpoint_url = non_empty(&args.run_sqs_s3_endpoint_url).map(str::to_owned);
        if let Some(endpoint) = &endpoint_url
            && url::Url::parse(endpoint).is_err()
        {
            return Err("invalid configuration: RUN_SQS_S3_ENDPOINT_URL must be a URL".into());
        }
        if let Some(url) = non_empty(&args.openrouter_base_url)
            && url::Url::parse(url).is_err()
        {
            return Err("invalid configuration: OPENROUTER_BASE_URL must be a URL".into());
        }
        let sink_url = non_empty(&args.postprocess_compact_sink_url).unwrap_or_default();
        let sink_secret = non_empty(&args.postprocess_compact_sink_secret).unwrap_or_default();
        if sink_url.is_empty() && sink_secret.is_empty() {
            return Err("missing required configuration: POSTPROCESS_COMPACT_SINK_URL and POSTPROCESS_COMPACT_SINK_SECRET (the summary always delivers to the compaction sink)".into());
        }
        if sink_url.is_empty() || sink_secret.is_empty() {
            return Err(
                "invalid configuration: POSTPROCESS_COMPACT_SINK_URL and POSTPROCESS_COMPACT_SINK_SECRET must be set together"
                    .into(),
            );
        }
        if !crate::envelope::https_or_loopback_http(sink_url) {
            return Err(
                "invalid configuration: POSTPROCESS_COMPACT_SINK_URL must be https (loopback http allowed)"
                    .into(),
            );
        }
        let isoquant_pricing = parse_isoquant_pricing(args.isoquant_pricing.as_deref())
            .map_err(|error| error.to_string())?;
        Ok(Self {
            queue_url,
            region: non_empty(&args.aws_region).map(str::to_owned),
            claim_bucket,
            endpoint_url,
            redis_uri: args.redis_uri.clone(),
            redis_key_prefix: args.redis_key_prefix.clone(),
            workers: usize::try_from(args.postprocess_workers).unwrap_or(usize::MAX),
            visibility_seconds: args.postprocess_visibility_timeout_seconds,
            shutdown_grace: Duration::from_millis(args.shutdown_grace_ms),
            default_route: default_route.clone(),
            openrouter_api_key,
            openrouter_base_url: non_empty(&args.openrouter_base_url).map(str::to_owned),
            isoquant_api_key,
            isoquant_base_url: args.isoquant_base_url.clone(),
            isoquant_pricing,
            prompt_name: args.postprocess_compact_prompt_name.clone(),
            gate: CompactionGateConfig {
                keep_messages: args.postprocess_compact_keep_messages,
                token_threshold: args.postprocess_compact_token_threshold,
                message_threshold: args.postprocess_compact_message_threshold,
            },
            summary_target_tokens,
            generation: GenerationConfig {
                effort_default: Effort::Low,
                effort_max: Effort::Max,
                max_output_tokens: 4096,
                temperature: 0.9,
                timeout_ms: COMPACTION_TOTAL_TIMEOUT_MS,
                idle_timeout_ms: COMPACTION_STREAM_IDLE_TIMEOUT_MS,
                total_ceiling_ms: COMPACTION_TOTAL_CEILING_MS,
                recursion_limit: None,
                compaction_enabled: false,
                compaction_token_threshold:
                    crate::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                compaction_keep_messages: crate::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                compaction_summary_target_tokens: summary_target_tokens,
                compaction_timeout_ms: crate::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                compaction_inference_routing: Some(default_route),
                has_openrouter_key: non_empty(&args.openrouter_api_key).is_some(),
                has_isoquant_key: non_empty(&args.isoquant_api_key).is_some(),
            },
            sink_url: sink_url.to_owned(),
            sink_secret: sink_secret.to_owned(),
            context_idle_ttl_seconds: crate::context::CONTEXT_IDLE_TTL_SECONDS,
        })
    }
}

fn reject_retired_postprocess(args: &PostprocessArgs) -> Result<(), String> {
    for (set, old, new) in [
        (
            std::env::var_os("POSTPROCESS_INFERENCE_ROUTING").is_some(),
            "POSTPROCESS_INFERENCE_ROUTING",
            "POSTPROCESS_COMPACT_INFERENCE_ROUTING",
        ),
        (
            std::env::var_os("POSTPROCESS_OPENROUTER_MODEL").is_some(),
            "POSTPROCESS_OPENROUTER_MODEL",
            "POSTPROCESS_COMPACT_INFERENCE_ROUTING",
        ),
        (
            std::env::var_os("COMPACTION_PROMPT_NAME").is_some(),
            "COMPACTION_PROMPT_NAME",
            "POSTPROCESS_COMPACT_PROMPT_NAME",
        ),
        (
            std::env::var_os("COMPACTION_KEEP_MESSAGES").is_some(),
            "COMPACTION_KEEP_MESSAGES",
            "POSTPROCESS_COMPACT_KEEP_MESSAGES",
        ),
        (
            std::env::var_os("COMPACTION_TOKEN_THRESHOLD").is_some(),
            "COMPACTION_TOKEN_THRESHOLD",
            "POSTPROCESS_COMPACT_TOKEN_THRESHOLD",
        ),
        (
            std::env::var_os("COMPACTION_MESSAGE_THRESHOLD").is_some(),
            "COMPACTION_MESSAGE_THRESHOLD",
            "POSTPROCESS_COMPACT_MESSAGE_THRESHOLD",
        ),
        (
            std::env::var_os("COMPACTION_SUMMARY_TARGET_TOKENS").is_some(),
            "COMPACTION_SUMMARY_TARGET_TOKENS",
            "POSTPROCESS_COMPACT_SUMMARY_TARGET_TOKENS",
        ),
        (
            std::env::var_os("COMPACTION_SINK_URL").is_some(),
            "COMPACTION_SINK_URL",
            "POSTPROCESS_COMPACT_SINK_URL",
        ),
        (
            std::env::var_os("COMPACTION_SINK_SECRET").is_some(),
            "COMPACTION_SINK_SECRET",
            "POSTPROCESS_COMPACT_SINK_SECRET",
        ),
    ] {
        if set {
            return Err(format!(
                "invalid configuration: {old} was renamed; use {new} instead"
            ));
        }
    }
    for (set, old, new) in [
        (
            args.retired_postprocess_inference_routing.is_some(),
            "--postprocess-inference-routing",
            "--postprocess-compact-inference-routing",
        ),
        (
            args.retired_postprocess_openrouter_model.is_some(),
            "--postprocess-openrouter-model",
            "--postprocess-compact-inference-routing",
        ),
        (
            args.retired_compaction_prompt_name.is_some(),
            "--compaction-prompt-name",
            "--postprocess-compact-prompt-name",
        ),
        (
            args.retired_compaction_keep_messages.is_some(),
            "--compaction-keep-messages",
            "--postprocess-compact-keep-messages",
        ),
        (
            args.retired_compaction_token_threshold.is_some(),
            "--compaction-token-threshold",
            "--postprocess-compact-token-threshold",
        ),
        (
            args.retired_compaction_message_threshold.is_some(),
            "--compaction-message-threshold",
            "--postprocess-compact-message-threshold",
        ),
        (
            args.retired_compaction_summary_target_tokens.is_some(),
            "--compaction-summary-target-tokens",
            "--postprocess-compact-summary-target-tokens",
        ),
        (
            args.retired_compaction_sink_url.is_some(),
            "--compaction-sink-url",
            "--postprocess-compact-sink-url",
        ),
        (
            args.retired_compaction_sink_secret.is_some(),
            "--compaction-sink-secret",
            "--postprocess-compact-sink-secret",
        ),
    ] {
        if set {
            return Err(format!(
                "invalid configuration: {old} was renamed; use {new} instead"
            ));
        }
    }
    Ok(())
}

/// A hydrated claim-check object backing an admitted job: released (deleted)
/// only after the queue message deletes, like the source release-after-ack.
/// Anything else leaves the object for the redelivering receive.
#[derive(Clone, Debug)]
pub struct ClaimRef {
    pub store: ClaimCheckStore,
    pub key: String,
}

impl ClaimRef {
    /// Deletes the object; a wedged S3 leaves the bucket lifecycle to reap
    /// it, like the drain's settle delete.
    pub async fn release(&self) {
        if let Err(error) = self.store.delete(&self.key).await {
            tracing::warn!(key = %self.key, %error, "postprocess claim-check delete failed after ack (the lifecycle rule reaps the object)");
        }
    }
}

/// What admitting one queue body produced.
#[derive(Debug)]
pub enum Admission {
    /// A runnable job, with its backing claim when claim-checked.
    Run {
        job: Box<PostprocessJob>,
        claim: Option<ClaimRef>,
    },
    /// A miss the consumer acks past: unparseable, corrupt, or a pointer it
    /// must not hydrate. The claim rides along for release after the delete.
    Ack { claim: Option<ClaimRef> },
    /// A transient the consumer leaves for redelivery: no store, a missing
    /// bucket, or a failed fetch.
    Leave,
}

/// Admits one queue body: inline jobs parse directly, claim-check pointers
/// hydrate from S3. Mirrors the source `admitJob` dispositions.
pub async fn admit_job(body: &str, claim_store: Option<&ClaimCheckStore>) -> Admission {
    match parse_postprocess_job(body) {
        Ok(job) => Admission::Run {
            job: Box::new(job),
            claim: None,
        },
        Err(crate::postprocess::JobParseError::IsClaimPointer) => {
            admit_pointer(body, claim_store).await
        }
        Err(error) => {
            tracing::warn!(
                %error,
                "postprocess job body rejected (unparseable — one WARN, acked, skipped)"
            );
            Admission::Ack { claim: None }
        }
    }
}

async fn admit_pointer(body: &str, claim_store: Option<&ClaimCheckStore>) -> Admission {
    let pointer = match parse_claim_pointer(body) {
        Ok(pointer) => pointer,
        Err(error) => {
            tracing::error!(%error, "invalid postprocess claim-check pointer (dropping)");
            return Admission::Ack { claim: None };
        }
    };
    let Some(store) = claim_store else {
        tracing::error!(
            message_id = %pointer.message_id,
            bucket = %pointer.bucket,
            key = %pointer.key,
            "postprocess claim-check pointer received but the claim-check store is unset or mismatched (leaving for redelivery)"
        );
        return Admission::Leave;
    };
    if store.bucket() != pointer.bucket {
        tracing::error!(
            message_id = %pointer.message_id,
            bucket = %pointer.bucket,
            key = %pointer.key,
            "postprocess claim-check pointer received but the claim-check store is unset or mismatched (leaving for redelivery)"
        );
        return Admission::Leave;
    }
    if pointer.key != postprocess_claim_check_key(&pointer.claim_id) {
        tracing::error!(
            message_id = %pointer.message_id,
            key = %pointer.key,
            "postprocess claim-check key mismatch (dropping)"
        );
        return Admission::Ack { claim: None };
    }
    let claim = ClaimRef {
        store: store.clone(),
        key: pointer.key.clone(),
    };
    let bytes = match tokio::time::timeout(
        CLAIM_CHECK_FETCH_TIMEOUT,
        store.get(&pointer.key, POSTPROCESS_CLAIM_CHECK_MAX_BODY_BYTES),
    )
    .await
    {
        Err(_) => {
            tracing::warn!(
                message_id = %pointer.message_id,
                key = %pointer.key,
                "postprocess claim-check fetch timed out (leaving for redelivery)"
            );
            return Admission::Leave;
        }
        Ok(Err(ClaimCheckFetchError::Oversize)) => {
            tracing::error!(
                message_id = %pointer.message_id,
                key = %pointer.key,
                "oversize postprocess claim-check object (dropping)"
            );
            return Admission::Ack { claim: Some(claim) };
        }
        Ok(Err(ClaimCheckFetchError::Transient(error))) => {
            tracing::warn!(
                message_id = %pointer.message_id,
                key = %pointer.key,
                %error,
                "postprocess claim-check fetch failed (leaving for redelivery)"
            );
            return Admission::Leave;
        }
        Ok(Ok(bytes)) => bytes,
    };
    let corrupt = |reason: &str| {
        tracing::error!(
            message_id = %pointer.message_id,
            key = %pointer.key,
            reason,
            "corrupt postprocess claim-check object (dropping)"
        );
    };
    if bytes.len() != pointer.bytes {
        corrupt("byte mismatch");
        return Admission::Ack { claim: Some(claim) };
    }
    let job: PostprocessJob = match serde_json::from_slice(&bytes) {
        Ok(job) => job,
        Err(error) => {
            corrupt(&error.to_string());
            return Admission::Ack { claim: Some(claim) };
        }
    };
    if job.version != 1
        || job.envelope.get("replyTo").is_some()
        || job.outcome.message_id != pointer.message_id
        || job.outcome.agent_id != pointer.agent_id
        || job.outcome.interface_id != pointer.interface_id
    {
        corrupt("identity or shape mismatch");
        return Admission::Ack { claim: Some(claim) };
    }
    Admission::Run {
        job: Box::new(job),
        claim: Some(claim),
    }
}

/// Whether one processed job deletes off the queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessVerdict {
    /// Delete: the delivery (or the skip) is durable.
    Delete,
    /// Leave: redelivery retries the job.
    Leave,
}

/// The queue consumer over any [`ContextStorePort`]: the store seam keeps
/// the loop hermetically testable behind a memory backend.
pub struct Consumer<S> {
    pub store: S,
    pub generator: Generator,
    pub generation: GenerationConfig,
    pub gate: CompactionGateConfig,
    pub sink: SummarySink,
    pub default_route: InferencePolicy,
    pub visibility_seconds: u64,
    pub prompt_name: String,
    pub claim_store: Option<ClaimCheckStore>,
}

impl<S: ContextStorePort> Consumer<S> {
    /// Processes one queue body through gate → compact → sink, honoring the
    /// per-job deadline and the delete gate. The claim rides back for
    /// release after the queue delete; `None` on every leave path so the
    /// object stays for the redelivering receive.
    pub async fn process_body(&self, body: &str) -> (ProcessVerdict, Option<ClaimRef>) {
        let (job, claim) = match admit_job(body, self.claim_store.as_ref()).await {
            Admission::Leave => return (ProcessVerdict::Leave, None),
            Admission::Ack { claim } => return (ProcessVerdict::Delete, claim),
            Admission::Run { job, claim } => (job, claim),
        };
        let now_ms = crate::record::now_ms();
        let deadline_ms = job_deadline_at(self.visibility_seconds, now_ms);
        if now_ms >= deadline_ms {
            tracing::warn!("postprocess job past its deadline — cut for redelivery");
            return (ProcessVerdict::Leave, None);
        }
        let envelope = match crate::envelope::validate_envelope(&job.envelope, &self.default_route)
        {
            Ok(envelope) => envelope,
            Err(detail) => {
                tracing::warn!(detail, "postprocess job envelope invalid (dropping)");
                return (ProcessVerdict::Delete, claim);
            }
        };
        let context: AgentContext = match self
            .store
            .load(envelope.agent_id(), envelope.interface_id())
            .await
        {
            Ok(context) => context,
            Err(error) => {
                tracing::warn!(%error, "postprocess store unavailable (leaving for redelivery)");
                return (ProcessVerdict::Leave, None);
            }
        };
        let split = match compaction_gate(&context, &self.gate) {
            CompactionGateDecision::Skip {
                reason,
                estimated_tokens,
                message_count,
            } => {
                tracing::debug!(
                    ?reason,
                    estimated_tokens,
                    message_count,
                    "postprocess gate skipped — nothing owed"
                );
                return if delete_gate(false, false) {
                    (ProcessVerdict::Delete, claim)
                } else {
                    (ProcessVerdict::Leave, None)
                };
            }
            CompactionGateDecision::Compact { split, reason, .. } => {
                tracing::info!(
                    ?reason,
                    anchor_index = split.anchor_index,
                    evicted = split.evicted.len(),
                    kept = split.kept.len(),
                    "postprocess gate tripped"
                );
                split
            }
        };
        let prompt_meta = crate::observability::CompactionPromptMeta {
            name: self.prompt_name.clone(),
            version: 0,
            source: crate::observability::PromptSourceKind::Bundled,
            is_fallback: true,
        };
        let remaining_ms = deadline_ms.saturating_sub(crate::record::now_ms());
        let loaded = match tokio::time::timeout(
            Duration::from_millis(remaining_ms),
            compact_loaded(
                &self.generator,
                &self.generation,
                &context,
                &envelope,
                &job.outcome,
                BUNDLED_COMPACTION_TEMPLATE,
                &prompt_meta,
            ),
        )
        .await
        {
            Err(_) => {
                tracing::warn!("postprocess job cut at its deadline (leaving for redelivery)");
                return (ProcessVerdict::Leave, None);
            }
            Ok(LoadedCompaction::Skipped(skipped)) => {
                tracing::debug!(
                    gate = ?skipped.gate,
                    "postprocess compaction skipped — nothing owed"
                );
                return if delete_gate(false, false) {
                    (ProcessVerdict::Delete, claim)
                } else {
                    (ProcessVerdict::Leave, None)
                };
            }
            Ok(LoadedCompaction::Compacted(loaded)) => loaded,
        };
        let drop_first = u64::try_from(split.evicted.len()).unwrap_or(u64::MAX);
        match self
            .store
            .compact_rewrite(
                envelope.agent_id(),
                envelope.interface_id(),
                drop_first,
                &loaded.summary,
            )
            .await
        {
            Err(error) => {
                tracing::warn!(%error, "postprocess rewrite unavailable (leaving for redelivery)");
                return (ProcessVerdict::Leave, None);
            }
            Ok(None) => {
                tracing::warn!("postprocess rewrite found no stored value — nothing trimmed");
                return (ProcessVerdict::Delete, claim);
            }
            Ok(Some(kept)) => {
                tracing::info!(kept, "postprocess compacted the conversation");
            }
        }
        let delivery = build_summary_delivery(
            envelope.agent_id(),
            envelope.interface_id(),
            &job.outcome.message_id,
            &context.summary,
            &split,
            &loaded.summary,
            job.outcome.outcome,
            crate::record::now_ms(),
            loaded.generation_id.as_deref(),
            Some(&loaded.usage),
        );
        let remaining_ms = deadline_ms.saturating_sub(crate::record::now_ms());
        let delivered = match tokio::time::timeout(
            Duration::from_millis(remaining_ms),
            self.sink.deliver(&delivery),
        )
        .await
        {
            Err(_) => {
                tracing::warn!("summary sink POST cut at the job deadline");
                false
            }
            Ok(Ok(())) => true,
            Ok(Err(error)) => {
                tracing::warn!(%error, "summary sink delivery failed (leaving for redelivery)");
                false
            }
        };
        if delete_gate(true, delivered) {
            (ProcessVerdict::Delete, claim)
        } else {
            (ProcessVerdict::Leave, None)
        }
    }
}

/// Runs the consumer until a shutdown signal: worker loops receive, process,
/// and delete; the signal stops new receives and drains in-flight jobs
/// under the grace, and anything unfinished is cut UNDELETED for
/// redelivery.
pub async fn run(args: PostprocessArgs) -> anyhow::Result<()> {
    crate::daemon::init_tracing();
    let config = PostprocessConfig::from_args(&args)
        .map_err(|detail| anyhow::anyhow!("invalid postprocess configuration: {detail}"))?;
    let mut redis = crate::redis_client::connect(&config.redis_uri)
        .await
        .map_err(|error| anyhow::anyhow!("connecting to Redis: {error}"))?;
    crate::redis_client::check_floor(&mut redis).await?;
    let sqs_config = crate::config::SqsConfig {
        queue_url: config.queue_url.clone(),
        claim_bucket: config.claim_bucket.clone(),
        endpoint_url: config.endpoint_url.clone(),
    };
    let sdk = crate::daemon::aws_config(&sqs_config).await;
    let fabric = SqsFabric::new(&sdk, &config.queue_url);
    let claim_store = match config.claim_bucket.as_deref() {
        Some(bucket) => {
            Some(ClaimCheckStore::resolve(&sdk, bucket, config.endpoint_url.is_some()).await)
        }
        None => None,
    };
    let keys = Keys::with_prefix(&config.redis_key_prefix);
    let context_store = ContextStore::new(redis, keys, config.context_idle_ttl_seconds);
    let mut openrouter =
        OpenRouterConfig::new(config.openrouter_api_key.clone().unwrap_or_default());
    if let Some(base_url) = &config.openrouter_base_url {
        openrouter = openrouter.with_base_url(base_url.clone());
    }
    let mut generator = Generator::openrouter(openrouter);
    if let Some(api_key) = config.isoquant_api_key.clone() {
        generator = generator.with_isoquant(
            IsoquantConfig::new(api_key, config.isoquant_base_url.clone())
                .with_pricing(config.isoquant_pricing.clone()),
        );
    }
    let sink = SummarySink::new(&config.sink_url, &config.sink_secret);
    let consumer = std::sync::Arc::new(Consumer {
        store: context_store,
        generator,
        generation: config.generation.clone(),
        gate: config.gate,
        sink,
        default_route: config.default_route.clone(),
        visibility_seconds: config.visibility_seconds,
        prompt_name: config.prompt_name.clone(),
        claim_store,
    });
    tracing::info!(
        queue_url = %config.queue_url,
        workers = consumer_workers(&config),
        visibility_timeout_seconds = config.visibility_seconds,
        compaction_keep_messages = config.gate.keep_messages,
        compaction_token_threshold = config.gate.token_threshold,
        compaction_message_threshold = config.gate.message_threshold,
        compaction_summary_target_tokens = config.summary_target_tokens,
        prompt = %config.prompt_name,
        sink_url = %config.sink_url,
        "postprocess ready"
    );
    let cancel = tokio_util::sync::CancellationToken::new();
    {
        let cancel = cancel.clone();
        tokio::spawn(async move {
            shutdown_signal().await;
            cancel.cancel();
        });
    }
    let visibility = i32::try_from(config.visibility_seconds).unwrap_or(i32::MAX);
    let mut handles = Vec::new();
    for _ in 0..consumer_workers(&config) {
        let consumer = std::sync::Arc::clone(&consumer);
        let fabric = fabric.clone();
        let cancel = cancel.clone();
        handles.push(tokio::spawn(async move {
            loop {
                if cancel.is_cancelled() {
                    return;
                }
                let received = tokio::select! {
                    () = cancel.cancelled() => return,
                    received = fabric.receive(POLL_WAIT_SECONDS, visibility) => received,
                };
                let received = match received {
                    Ok(Some(message)) => message,
                    Ok(None) => continue,
                    Err(error) => {
                        tracing::warn!(error = %format!("{error:#}"), "postprocess receive pass failed — backing off");
                        tokio::select! {
                            () = cancel.cancelled() => return,
                            () = tokio::time::sleep(Duration::from_secs(1)) => continue,
                        }
                    }
                };
                let (verdict, claim) = consumer.process_body(&received.body).await;
                if verdict != ProcessVerdict::Delete {
                    continue;
                }
                if let Err(error) = fabric.delete(&received.receipt_handle).await {
                    tracing::warn!(error = %format!("{error:#}"), "postprocess job delete failed (visibility will redeliver it)");
                    continue;
                }
                if let Some(claim) = claim {
                    claim.release().await;
                }
            }
        }));
    }
    if tokio::time::timeout(config.shutdown_grace, futures::future::join_all(handles))
        .await
        .is_err()
    {
        tracing::error!(
            "postprocess shutdown grace exceeded — unfinished jobs redeliver via visibility"
        );
    }
    tracing::info!("postprocess stopped");
    Ok(())
}

fn consumer_workers(config: &PostprocessConfig) -> usize {
    config.workers.max(1)
}

async fn shutdown_signal() {
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
    tracing::info!("postprocess shutdown requested");
}
