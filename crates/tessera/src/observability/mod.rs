//! Observability (T10): attempt traces to Langfuse and the ambient mask.
//!
//! The trace input and the assembled model messages are the export's only
//! ambient surfaces; both ride through the mask before export when the
//! operator leaves the default `LANGFUSE_MASK_AMBIENT=on` posture.
mod mask;
mod tracing;

pub use mask::{
    mask_ambient_block_text, mask_attribute_value, redact_data_url_attribute,
    redact_data_url_string, redact_json_data_urls,
};
pub use tracing::{
    Attempt, AttemptSettlement, AttemptStart, COMPACTION_SPAN_NAME, CompactionOutcome,
    CompactionPromptMeta, CompactionTraceContext, CompactionWrite, DynamicProvenance,
    GenerationAttribution, GenerationSpan, INFERENCE_SPAN_NAME, InferenceLeg, LegOutcome,
    MaskingProcessor, PromptProvenance, PromptSourceKind, SERVICE_NAME, SPAN_NAME, SettledOutcome,
    TOOL_ROUND_SPAN_NAME, TOOL_SPAN_NAME, TRACE_TAG, ToolRound, Tracer,
};
