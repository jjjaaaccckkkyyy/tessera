//! Observability (T10): attempt traces to Langfuse, `.env` loading,
//! `env_logger`/`log` initialization, and the ambient mask.
//!
//! The trace input and the assembled model messages are the export's only
//! ambient surfaces; both ride through the mask before export when the
//! operator leaves the default `LANGFUSE_MASK_AMBIENT=on` posture.
mod dotenv;
mod logging;
mod mask;
mod tracing;

pub use dotenv::{
    DotenvError, DotenvOutcome, ENV_FILE_ENV, NO_DOTENV_ENV, load_dotenv, parse_disable_flag,
};
pub use logging::{
    DEFAULT_LOG_FILTER, EnvLogger, LOG_FORMAT_ENV, LogFormat, LogInitError, LogInitOutcome,
    RUST_LOG_ENV, build_logger, format_record_json, format_record_text, init_logging,
    init_test_logging, validate_rust_log,
};
pub use mask::{
    mask_ambient_block_text, mask_attribute_value, quote_system_reminder_attribute,
    quote_system_reminder_text, redact_data_url_attribute, redact_data_url_string,
    redact_json_data_urls,
};
pub use tessera_core::log_context;
pub use tracing::{
    AgentPromptOrigin, AgentPromptProvenance, Attempt, AttemptSettlement, AttemptStart,
    COMPACTION_SPAN_NAME, CompactionOutcome, CompactionPromptMeta, CompactionTraceContext,
    CompactionWrite, GenerationAttribution, GenerationSpan, INFERENCE_SPAN_NAME, InferenceLeg,
    LegOutcome, MaskingProcessor, PromptProvenance, PromptSourceKind, SERVICE_NAME, SPAN_NAME,
    SettledOutcome, TOOL_ROUND_SPAN_NAME, TOOL_SPAN_NAME, TRACE_TAG, ToolRound, Tracer,
    trace_id_for_generation,
};
