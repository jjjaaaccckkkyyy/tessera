//! Observability (T10): attempt traces to Langfuse and the ambient mask.
//!
//! The trace input and the assembled model messages are the export's only
//! ambient surfaces; both ride through the mask before export when the
//! operator leaves the default `LANGFUSE_MASK_AMBIENT=on` posture.
mod mask;
mod tracing;

pub use mask::{mask_ambient_block_text, mask_attribute_value};
pub use tracing::{
    Attempt, AttemptSettlement, AttemptStart, DynamicProvenance, GenerationSpan, InferenceLeg,
    LegOutcome, MaskingProcessor, PromptProvenance, PromptSourceKind, SettledOutcome, Tracer,
    INFERENCE_SPAN_NAME, SERVICE_NAME, SPAN_NAME, TRACE_TAG,
};
