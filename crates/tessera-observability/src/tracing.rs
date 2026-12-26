//! Attempt traces to Langfuse over OTLP (T10).
//!
//! One trace per generation attempt: the root span `tessera.generation`
//! carries the push as its input and the settled outcome as its metadata,
//! and one child generation span per inference leg carries the assembled
//! messages the model actually saw. Tracing is on only while the Langfuse
//! key pair is set; without it every call here is a no-op. Export failures
//! never fail a reply: the batch processor owns the only export path, and
//! [`Tracer::flush`] swallows its result.

use super::mask::{
    mask_attribute_value, quote_system_reminder_attribute, redact_data_url_attribute,
};

use std::cell::Cell;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};

use base64::Engine as _;
use opentelemetry::trace::{Span as _, SpanContext, SpanId, TraceContextExt, TraceId, Tracer as _};
use opentelemetry::{Context, KeyValue};
use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{
    IdGenerator, RandomIdGenerator, SdkTracer, SdkTracerProvider, Span, SpanExporter, SpanProcessor,
};
use serde_json::Value;
use sha2::Digest as _;

use tessera_core::types::{
    CostDetails, InferenceTurnReport, LangfuseConfig, ToolCallReport, Usage,
};

/// The root span name. The source names it `gordon.generation`; Tessera owns
/// its traces under its own name (ADR-0002/0006 renames).
pub const SPAN_NAME: &str = "tessera.generation";
/// One child span per inference turn, carrying the assembled messages.
pub const INFERENCE_SPAN_NAME: &str = "tessera.generation.inference";
/// One child span per executed tool call: the tool observation the attempt
/// recorded for the call. Failed calls (error observations) end ERROR with
/// the failure as their status; ok calls carry no level.
pub const TOOL_SPAN_NAME: &str = "tessera.generation.tool";
pub const TOOL_ROUND_SPAN_NAME: &str = "tessera.generation.tool_round";
/// The post-settle compaction span: the compaction outcome, parented onto
/// the settled attempt's root so one trace tells the push's whole story.
pub const COMPACTION_SPAN_NAME: &str = "tessera.compaction";
/// The trace tag. The source tags `gordon`; Tessera tags itself.
pub const TRACE_TAG: &str = "tessera";
/// The Langfuse service name these spans export under.
pub const SERVICE_NAME: &str = "tessera";

/// Derive a deterministic, non-zero OpenTelemetry `TraceId` from a
/// `generationId`. Valid non-nil UUID strings (32-hex or hyphenated) map
/// directly to their 16 bytes so Langfuse `traceId` equals the lowercase
/// 32-hex `generationId`; any other string is hashed with SHA-256.
pub fn trace_id_for_generation(generation_id: &str) -> TraceId {
    if let Ok(parsed) = uuid::Uuid::parse_str(generation_id) {
        let bytes = *parsed.as_bytes();
        if bytes != [0u8; 16] {
            return TraceId::from_bytes(bytes);
        }
    }
    let digest = sha2::Sha256::digest(generation_id.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    if bytes == [0u8; 16] {
        bytes[15] = 1;
    }
    TraceId::from_bytes(bytes)
}

thread_local! {
    static NEXT_TRACE_ID: Cell<Option<TraceId>> = const { Cell::new(None) };
}

struct TraceIdGuard(Option<TraceId>);

impl Drop for TraceIdGuard {
    fn drop(&mut self) {
        NEXT_TRACE_ID.with(|slot| slot.set(self.0));
    }
}

fn with_next_trace_id<R>(trace_id: TraceId, f: impl FnOnce() -> R) -> R {
    let prev = NEXT_TRACE_ID.with(|slot| slot.replace(Some(trace_id)));
    let _guard = TraceIdGuard(prev);
    f()
}

#[derive(Debug, Default)]
struct GenerationIdGenerator(RandomIdGenerator);

impl IdGenerator for GenerationIdGenerator {
    fn new_trace_id(&self) -> TraceId {
        NEXT_TRACE_ID
            .with(|slot| slot.take())
            .unwrap_or_else(|| self.0.new_trace_id())
    }

    fn new_span_id(&self) -> SpanId {
        self.0.new_span_id()
    }
}

const INPUT: &str = "langfuse.observation.input";
const OUTPUT: &str = "langfuse.observation.output";
const GEN_AI_INPUT_MESSAGES: &str = "gen_ai.input.messages";
const GEN_AI_OUTPUT_MESSAGES: &str = "gen_ai.output.messages";
const GEN_AI_SYSTEM_INSTRUCTIONS: &str = "gen_ai.system_instructions";
const GEN_AI_TOOL_NAME: &str = "gen_ai.tool.name";
const GEN_AI_TOOL_CALL_ID: &str = "gen_ai.tool.call.id";
const GEN_AI_TOOL_ARGUMENTS: &str = "gen_ai.tool.call.arguments";
const GEN_AI_TOOL_RESULT: &str = "gen_ai.tool.call.result";
const GEN_AI_TOOL_DEFINITIONS: &str = "gen_ai.tool.definitions";
const OBSERVATION_TYPE: &str = "langfuse.observation.type";
const LEVEL: &str = "langfuse.observation.level";
const STATUS_MESSAGE: &str = "langfuse.observation.status_message";
const MODEL_NAME: &str = "langfuse.observation.model.name";
const SERVED_MODEL: &str = "langfuse.observation.served_model";
const USAGE_DETAILS: &str = "langfuse.observation.usage_details";
const COST_DETAILS: &str = "langfuse.observation.cost_details";

fn ms_to_system_time(ms: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH + std::time::Duration::from_millis(ms)
}

fn build_usage_details(
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cached_input_tokens: Option<u64>,
    reasoning_tokens: Option<u64>,
) -> Option<String> {
    let mut details = serde_json::Map::new();
    match (input_tokens, cached_input_tokens) {
        (Some(input), cached) => {
            let cache_read = cached.unwrap_or(0).min(input);
            details.insert(
                "input".into(),
                Value::from(input.saturating_sub(cache_read)),
            );
            if cache_read > 0 {
                details.insert("input_cache_read".into(), Value::from(cache_read));
            }
        }
        (None, Some(cache_read)) if cache_read > 0 => {
            details.insert("input_cache_read".into(), Value::from(cache_read));
        }
        (None, _) => {}
    }
    match (output_tokens, reasoning_tokens) {
        (Some(output), reasoning) => {
            let reasoning_count = reasoning.unwrap_or(0).min(output);
            details.insert(
                "output".into(),
                Value::from(output.saturating_sub(reasoning_count)),
            );
            if reasoning_count > 0 {
                details.insert("reasoning".into(), Value::from(reasoning_count));
            }
        }
        (None, Some(reasoning_count)) if reasoning_count > 0 => {
            details.insert("reasoning".into(), Value::from(reasoning_count));
        }
        (None, _) => {}
    }
    (!details.is_empty()).then(|| Value::Object(details).to_string())
}

pub use tessera_core::types::{
    AgentPromptOrigin, AgentPromptProvenance, PromptProvenance, PromptSourceKind,
};

/// How one inference leg ended, for the settled trace metadata.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LegOutcome {
    Completed,
    FailedRetryable,
    FailedDeterministic,
}

impl LegOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::FailedRetryable => "failed-retryable",
            Self::FailedDeterministic => "failed-deterministic",
        }
    }
}

/// One inference leg of an attempt: the provider identity the trace pins
/// beside the attempt outcome, so a reply reconstructs without Langfuse.
#[derive(Clone, Debug, PartialEq)]
pub struct InferenceLeg {
    pub requested_service: String,
    pub requested_model: String,
    pub served_service: Option<String>,
    pub served_model: Option<String>,
    pub served_provider: Option<String>,
    pub request_id: Option<String>,
    pub provider_generation_id: Option<String>,
    pub fallback_reason: Option<String>,
    pub cost_estimated: bool,
    pub outcome: LegOutcome,
    pub reason: Option<String>,
    pub ttft_ms: Option<u64>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
    pub tool_count: Option<usize>,
    pub tool_definition_bytes: Option<usize>,
}

/// How an attempt settled: delivered with its reply text, or failed with the
/// error that classified it.
#[derive(Clone, Debug, PartialEq)]
pub enum SettledOutcome {
    Delivered { reply_text: String },
    Failed { error: String },
}

/// Everything the settled trace records about one attempt.
#[derive(Clone, Debug, PartialEq)]
pub struct AttemptSettlement {
    pub outcome: SettledOutcome,
    pub prompt: Option<PromptProvenance>,
    pub identity: Option<PromptProvenance>,
    pub persona: Option<PromptProvenance>,
    pub tools_guide: Option<PromptProvenance>,
    pub agent_prompt: Option<AgentPromptProvenance>,
    /// The effective generation bounds, when the envelope asked any.
    pub bounds: Option<Value>,
    pub legs: Vec<InferenceLeg>,
}

/// Everything a trace records about the push the attempt answers.
pub struct AttemptStart<'a> {
    pub user_id: &'a str,
    pub session_id: &'a str,
    pub interface_id: &'a str,
    pub outlet_service: &'a str,
    pub user_name: Option<&'a str>,
    pub generation_id: &'a str,
    pub prompt: &'a str,
    pub ambient: Option<&'a Value>,
    pub system_message: Option<&'a str>,
    pub attachments: Option<&'a [tessera_core::envelope::AttachmentSummary]>,
    pub model: &'a str,
    /// The effective provider routing, when the envelope carried any.
    pub routing: Option<Value>,
    /// The resolved inference policy in fallback order.
    pub inference: Option<Value>,
    /// One-based: the envelope's retries plus one.
    pub attempt: u64,
    /// The intake-side span context the envelope ferried in: the attempt
    /// root parents onto it so one trace spans intake and generation.
    pub parent: Option<&'a SpanContext>,
}

fn json_attr(key: &str, value: &Value) -> KeyValue {
    KeyValue::new(
        key.to_owned(),
        serde_json::to_string(value).unwrap_or_else(|_| "null".into()),
    )
}

/// The ambient mask as a span processor: it rewrites the observation
/// input/output attributes before export, and never touches anything else.
/// It wraps the terminal processor, so the mask runs before export on every
/// span, including child spans. With the knob off it forwards untouched:
/// the operator's explicit verbatim choice.
#[derive(Debug)]
pub struct MaskingProcessor<P> {
    inner: P,
    enabled: bool,
}

impl<P> MaskingProcessor<P> {
    pub fn new(inner: P, enabled: bool) -> Self {
        Self { inner, enabled }
    }
}

impl<P: SpanProcessor> SpanProcessor for MaskingProcessor<P> {
    fn on_start(&self, span: &mut opentelemetry_sdk::trace::Span, cx: &Context) {
        self.inner.on_start(span, cx);
    }

    fn on_end(&self, span: opentelemetry_sdk::trace::SpanData) {
        let mut span = span;
        // Attachment base64 data-URL redaction always runs unconditionally
        // before export, even when LANGFUSE_MASK_AMBIENT=off.
        for kv in span.attributes.iter_mut() {
            if matches!(
                kv.key.as_str(),
                INPUT
                    | OUTPUT
                    | "langfuse.trace.input"
                    | "langfuse.trace.output"
                    | GEN_AI_INPUT_MESSAGES
                    | GEN_AI_OUTPUT_MESSAGES
                    | GEN_AI_SYSTEM_INSTRUCTIONS
                    | GEN_AI_TOOL_ARGUMENTS
                    | GEN_AI_TOOL_RESULT
            ) && let Some(redacted) = redact_data_url_attribute(&kv.value)
            {
                kv.value = redacted;
            }
        }
        if self.enabled {
            for kv in span.attributes.iter_mut() {
                if matches!(
                    kv.key.as_str(),
                    INPUT
                        | OUTPUT
                        | GEN_AI_INPUT_MESSAGES
                        | GEN_AI_OUTPUT_MESSAGES
                        | GEN_AI_SYSTEM_INSTRUCTIONS
                ) && let Some(masked) = mask_attribute_value(&kv.value)
                {
                    kv.value = masked;
                }
            }
        }
        // Format `<system-reminder>` blocks as Markdown blockquotes after masking
        // so the masking anchors remain intact while Langfuse receives readable quotes.
        for kv in span.attributes.iter_mut() {
            if matches!(
                kv.key.as_str(),
                INPUT
                    | OUTPUT
                    | "langfuse.trace.input"
                    | "langfuse.trace.output"
                    | GEN_AI_INPUT_MESSAGES
                    | GEN_AI_OUTPUT_MESSAGES
                    | GEN_AI_SYSTEM_INSTRUCTIONS
            ) && let Some(quoted) = quote_system_reminder_attribute(&kv.value)
            {
                kv.value = quoted;
            }
        }
        self.inner.on_end(span);
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn shutdown(&self) -> OTelSdkResult {
        self.inner.shutdown()
    }

    fn shutdown_with_timeout(&self, timeout: std::time::Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

struct Inner {
    provider: SdkTracerProvider,
    tracer: SdkTracer,
    consumer: String,
}

/// The attempt tracer. Disabled without the key pair: every method is a
/// no-op and [`Tracer::enabled`] is false.
#[derive(Clone)]
pub struct Tracer {
    inner: Option<Arc<Inner>>,
}

impl std::fmt::Debug for Tracer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tracer")
            .field("enabled", &self.enabled())
            .finish()
    }
}

impl Tracer {
    /// No keys, no tracer: attempts run untraced and flush resolves at once.
    pub fn disabled() -> Self {
        Self { inner: None }
    }

    pub fn enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// Build the production tracer: a batch processor behind the ambient
    /// mask, exporting OTLP protobuf to the Langfuse OTel endpoint with the
    /// key pair as basic auth. An unusable endpoint degrades to disabled
    /// with a WARN rather than refusing boot: tracing must never gate a
    /// reply.
    pub fn new(config: &LangfuseConfig) -> Self {
        let Some(credentials) = config.credentials.as_ref() else {
            return Self::disabled();
        };
        let endpoint = format!(
            "{}/api/public/otel/v1/traces",
            config.base_url.trim_end_matches('/')
        );
        let basic = base64::engine::general_purpose::STANDARD.encode(format!(
            "{}:{}",
            credentials.public_key, credentials.secret_key
        ));
        let exporter = match opentelemetry_otlp::SpanExporter::builder()
            .with_http()
            .with_endpoint(endpoint)
            .with_headers(std::collections::HashMap::from([(
                "Authorization".to_string(),
                format!("Basic {basic}"),
            )]))
            .build()
        {
            Ok(exporter) => exporter,
            Err(error) => {
                log::warn!(error:%; "tracing degraded to off (the export endpoint is unusable)");
                return Self::disabled();
            }
        };
        let processor = opentelemetry_sdk::trace::BatchSpanProcessor::builder(exporter).build();
        let provider = SdkTracerProvider::builder()
            .with_id_generator(GenerationIdGenerator::default())
            .with_span_processor(MaskingProcessor::new(processor, config.mask_ambient))
            .with_resource(resource(config))
            .build();
        Self::with_provider(provider)
    }

    /// The hermetic seam: traces run through `exporter` synchronously with
    /// the mask applied first, so tests read exactly what production would
    /// export. The `mask_ambient` flag mirrors the operator knob.
    pub fn with_exporter(
        exporter: impl SpanExporter + 'static,
        mask_ambient: bool,
        environment: Option<String>,
    ) -> Self {
        use opentelemetry_sdk::trace::SimpleSpanProcessor;
        let provider = SdkTracerProvider::builder()
            .with_id_generator(GenerationIdGenerator::default())
            .with_span_processor(MaskingProcessor::new(
                SimpleSpanProcessor::new(exporter),
                mask_ambient,
            ))
            .with_resource(resource(&LangfuseConfig {
                environment,
                ..LangfuseConfig::empty()
            }))
            .build();
        Self::with_provider(provider)
    }

    fn with_provider(provider: SdkTracerProvider) -> Self {
        use opentelemetry::trace::TracerProvider as _;
        let tracer = provider.tracer(SERVICE_NAME);
        let simple = uuid::Uuid::new_v4().simple().to_string();
        let consumer = format!("daemon-{}", &simple[..8]);
        Self {
            inner: Some(Arc::new(Inner {
                provider,
                tracer,
                consumer,
            })),
        }
    }

    /// Begin one attempt's trace: the root span opens at the attempt start
    /// with the push as its input. A disabled tracer returns a no-op.
    /// Every attempt start with ambient facts logs them first (the S5
    /// narrative): the members and values the push rode into the ambient
    /// block. The reference logs this in its agent; Tessera logs it here so
    /// every attempt carries it without touching the tool loop.
    pub fn begin_attempt(&self, start: &AttemptStart<'_>) -> Attempt {
        if let Some(ambient) = start.ambient {
            log::debug!(
                narrative = "ambient-facts",
                user_id = start.user_id,
                interface_id = start.interface_id,
                generation_id = start.generation_id,
                ambient:? = ambient;
                "ambient facts carried — the members and values the push rode into the ambient block"
            );
        }
        let Some(inner) = self.inner.clone() else {
            return Attempt { inner: None };
        };
        let mut input = serde_json::Map::new();
        input.insert("message".into(), Value::String(start.prompt.into()));
        if let Some(ambient) = start.ambient {
            input.insert("ambient".into(), ambient.clone());
        }
        if let Some(attachments) = start.attachments
            && !attachments.is_empty()
            && let Ok(summary_json) = serde_json::to_value(attachments)
        {
            input.insert("attachments".into(), summary_json);
        }
        if let Some(system_message) = start.system_message {
            input.insert("systemMessage".into(), Value::String(system_message.into()));
        }
        let session = if start.session_id.starts_with("thr-") {
            start.session_id.to_owned()
        } else {
            format!("{}:{}", start.user_id, start.session_id)
        };
        let mut attributes = vec![
            KeyValue::new("session.id", session.clone()),
            KeyValue::new("session_id", start.session_id.to_owned()),
            KeyValue::new("outlet.service", start.outlet_service.to_owned()),
            KeyValue::new("user.id", start.user_id.to_owned()),
            KeyValue::new(
                "langfuse.tags",
                serde_json::to_string(&[TRACE_TAG]).unwrap_or_default(),
            ),
            KeyValue::new(INPUT, Value::Object(input).to_string()),
            json_attr(
                "langfuse.trace.metadata.generationId",
                &Value::String(start.generation_id.into()),
            ),
            json_attr(
                "langfuse.trace.metadata.userId",
                &Value::String(start.user_id.into()),
            ),
            json_attr(
                "langfuse.trace.metadata.interfaceId",
                &Value::String(start.interface_id.into()),
            ),
            json_attr(
                "langfuse.trace.metadata.model",
                &Value::String(start.model.into()),
            ),
            json_attr(
                "langfuse.trace.metadata.attempt",
                &Value::from(start.attempt),
            ),
            json_attr(
                "langfuse.trace.metadata.consumer",
                &Value::String(inner.consumer.clone()),
            ),
        ];
        if let Some(user_name) = start.user_name {
            attributes.push(json_attr(
                "langfuse.trace.metadata.userName",
                &Value::String(user_name.into()),
            ));
        }
        if let Some(routing) = &start.routing {
            attributes.push(json_attr("langfuse.trace.metadata.routing", routing));
        }
        if let Some(inference) = &start.inference {
            attributes.push(json_attr("langfuse.trace.metadata.inference", inference));
        }
        let builder = inner
            .tracer
            .span_builder(SPAN_NAME)
            .with_start_time(SystemTime::now())
            .with_attributes(attributes);
        let root_context = match start.parent {
            Some(parent) if parent.is_valid() => {
                let parent_cx = Context::current().with_remote_span_context(parent.clone());
                Context::current_with_span(inner.tracer.build_with_context(builder, &parent_cx))
            }
            _ => {
                let span = with_next_trace_id(trace_id_for_generation(start.generation_id), || {
                    inner.tracer.build_with_context(builder, &Context::new())
                });
                Context::current_with_span(span)
            }
        };
        Attempt {
            inner: Some(AttemptInner {
                tracer: inner,
                root_context,
                session,
                user: start.user_id.to_owned(),
                settled: Mutex::new(false),
                started_at: Instant::now(),
                model_started_at: Mutex::new(None),
                first_chunk_at: Mutex::new(None),
                steering_applied: Mutex::new((Vec::new(), 0)),
                terminal: Mutex::new(None),
            }),
        }
    }

    /// Flush the export pipeline. Swallowed by design: an exporter outage
    /// must never fail a reply or refuse shutdown.
    pub fn flush(&self) {
        if let Some(inner) = &self.inner
            && let Err(error) = inner.provider.force_flush()
        {
            log::warn!(error:%; "trace export flush failed — the reply already settled");
        }
    }

    /// Writes one compaction span carrying the outcome, parented onto the
    /// attempt trace through the span context the owner carried out of
    /// `Attempt::span_context` — or onto a parentless root trace carrying
    /// the trace context when the compaction ran without an attempt (the
    /// postprocess mode). The compactor calls this after a settle when it
    /// rewrote (or skipped) the store, so one trace tells the push's whole
    /// story. Failure outcomes end ERROR with the failure as their status,
    /// like the source outcome mapping. A disabled tracer drops the write.
    /// The write force-flushes before returning: the job's spans must reach
    /// the exporter even when the daemon moves on.
    pub fn write_compaction(&self, write: CompactionWrite<'_>) {
        let Some(inner) = &self.inner else {
            return;
        };
        // Without a parent the span starts a parentless root trace; the
        // trace context attributes below still tie it to the push.
        let builder = inner
            .tracer
            .span_builder(COMPACTION_SPAN_NAME)
            .with_start_time(SystemTime::now());
        let mut span = match (write.parent, &write.trace_context) {
            (Some(parent), _) => {
                let parent_cx = Context::current().with_remote_span_context(parent.clone());
                inner.tracer.build_with_context(builder, &parent_cx)
            }
            (None, Some(context)) => {
                with_next_trace_id(trace_id_for_generation(&context.generation_id), || {
                    inner.tracer.build_with_context(builder, &Context::new())
                })
            }
            (None, None) => inner.tracer.build_with_context(builder, &Context::new()),
        };
        if write.model.is_some() || write.usage.is_some() {
            span.set_attribute(KeyValue::new(OBSERVATION_TYPE, "generation"));
        }
        if let Some(context) = &write.trace_context {
            span.set_attribute(json_attr(
                "langfuse.trace.metadata.userId",
                &Value::String(context.user_id.clone()),
            ));
            span.set_attribute(json_attr(
                "langfuse.trace.metadata.interfaceId",
                &Value::String(context.interface_id.clone()),
            ));
            span.set_attribute(json_attr(
                "langfuse.trace.metadata.generationId",
                &Value::String(context.generation_id.clone()),
            ));
        }
        span.set_attribute(json_attr(
            "langfuse.observation.metadata.outcome",
            &Value::String(write.outcome.label().into()),
        ));
        let input_attr = match write.input {
            Some(input) => input.to_owned(),
            None => {
                let mut obj = serde_json::Map::new();
                obj.insert("action".into(), Value::String("compaction_check".into()));
                if let Some(gate) = write.gate {
                    obj.insert("gate".into(), Value::String(gate.into()));
                }
                if let Some(model) = write.model {
                    obj.insert("model".into(), Value::String(model.into()));
                }
                Value::Object(obj).to_string()
            }
        };
        let output_attr = match write.output {
            Some(output) => output.to_owned(),
            None => {
                let mut obj = serde_json::Map::new();
                let skipped = write.outcome == CompactionOutcome::Skipped;
                obj.insert("skipped".into(), Value::Bool(skipped));
                obj.insert(
                    "outcome".into(),
                    Value::String(write.outcome.label().into()),
                );
                if let Some(gate) = write.gate {
                    obj.insert("reason".into(), Value::String(gate.into()));
                }
                if let Some(error) = write.outcome.error_message() {
                    obj.insert("error".into(), Value::String(error.into()));
                }
                Value::Object(obj).to_string()
            }
        };
        span.set_attribute(KeyValue::new(INPUT, input_attr));
        span.set_attribute(KeyValue::new(OUTPUT, output_attr));
        if let Some(message) = write.outcome.error_message() {
            span.set_attribute(KeyValue::new(LEVEL, "ERROR"));
            span.set_attribute(KeyValue::new(STATUS_MESSAGE, message.to_owned()));
        }
        if let Some(model) = write.model {
            span.set_attribute(KeyValue::new(MODEL_NAME, model.to_owned()));
        }
        if let Some(prompt) = &write.prompt {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.promptName",
                &Value::String(prompt.name.clone()),
            ));
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.promptVersion",
                &Value::from(prompt.version),
            ));
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.promptSource",
                &Value::String(prompt.source.as_str().into()),
            ));
            if prompt.is_fallback {
                span.set_attribute(json_attr(
                    "langfuse.observation.metadata.promptIsFallback",
                    &Value::Bool(true),
                ));
            }
        }
        if let Some(usage) = write.usage {
            if let Some(encoded) = build_usage_details(
                usage.input_tokens,
                usage.output_tokens,
                usage.cached_input_tokens,
                usage.reasoning_tokens,
            ) {
                span.set_attribute(KeyValue::new(USAGE_DETAILS, encoded));
            }
            if let Some(cost_details) = &usage.cost_details {
                let members = cost_details.to_json();
                if !members.is_empty() {
                    span.set_attribute(json_attr(COST_DETAILS, &Value::Object(members)));
                }
            }
            if let Some(cost) = usage.cost_usd {
                span.set_attribute(json_attr(
                    "langfuse.observation.metadata.costUsd",
                    &Value::from(cost),
                ));
            }
            if usage.cost_estimated {
                span.set_attribute(json_attr(
                    "langfuse.observation.metadata.costEstimated",
                    &Value::Bool(true),
                ));
            }
        }
        if let Some(provider_generation_id) = write.provider_generation_id {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.providerGenerationId",
                &Value::String(provider_generation_id.into()),
            ));
        }
        if let Some(gate) = write.gate {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.gate",
                &Value::String(gate.into()),
            ));
        }
        span.end();
        self.flush();
    }
}

fn resource(config: &LangfuseConfig) -> Resource {
    let mut builder =
        Resource::builder().with_attribute(KeyValue::new("service.name", SERVICE_NAME));
    if let Some(environment) = &config.environment {
        builder = builder.with_attribute(KeyValue::new(
            "deployment.environment.name",
            environment.clone(),
        ));
    }
    builder.build()
}

/// The terminal turn's provider identity and measured spend, staged on the
/// attempt before settling: the generation id the provider reported for the
/// terminal response, and the billed cost in USD when measured.
#[derive(Clone, Debug, Default, PartialEq)]
struct TerminalOutcome {
    provider_generation_id: Option<String>,
    cost_usd: Option<f64>,
}

struct AttemptInner {
    tracer: Arc<Inner>,
    /// Owns the root span: the context holds its shared handle, so settling
    /// works through a borrow and children parent onto it.
    root_context: Context,
    session: String,
    user: String,
    settled: Mutex<bool>,
    started_at: Instant,
    model_started_at: Mutex<Option<Instant>>,
    first_chunk_at: Mutex<Option<Instant>>,
    /// Steering ids applied to the attempt, recorded pre-settle: the source
    /// settles them with the reply, but Tessera's settlement struct is built
    /// by the loop owner, so the attempt holds them until `settle` runs.
    steering_applied: Mutex<(Vec<String>, u64)>,
    /// The terminal turn's provider generation id and measured spend,
    /// recorded pre-settle for the same reason.
    terminal: Mutex<Option<TerminalOutcome>>,
}

/// How a compaction job ended, for the compaction span. Failure outcomes
/// end the span ERROR with the mapped status, like the source
/// `COMPACTION_FAILURE_STATUS`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionOutcome {
    /// The rewrite landed.
    Compacted,
    /// Nothing to do: under cap, non-delivered, no route/key, or a missed
    /// rewrite.
    Skipped,
    /// The compaction inference failed or timed out.
    InferenceFailed,
    /// The store write failed.
    SinkFailed,
    /// The job exceeded its deadline.
    DeadlineExceeded,
}

impl CompactionOutcome {
    /// The span outcome label.
    pub fn label(self) -> &'static str {
        match self {
            Self::Compacted => "compacted",
            Self::Skipped => "skipped",
            Self::InferenceFailed => "inference_failed",
            Self::SinkFailed => "sink_failed",
            Self::DeadlineExceeded => "deadline_exceeded",
        }
    }

    /// The span ERROR status for failure outcomes, `None` when the span
    /// stays at default level.
    pub fn error_message(self) -> Option<&'static str> {
        match self {
            Self::Compacted | Self::Skipped => None,
            Self::InferenceFailed => Some("compaction inference failed"),
            Self::SinkFailed => Some("compaction summary sink delivery failed"),
            Self::DeadlineExceeded => Some("compaction exceeded job deadline"),
        }
    }
}

/// The compaction prompt that produced the summary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionPromptMeta {
    pub name: String,
    pub version: u64,
    pub source: PromptSourceKind,
    pub is_fallback: bool,
}

/// The push a parentless compaction root trace belongs to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompactionTraceContext {
    pub user_id: String,
    pub interface_id: String,
    pub generation_id: String,
}

/// One compaction span write: the outcome plus the model, prompt, usage,
/// and gate metadata that explain it.
#[derive(Clone, Debug, PartialEq)]
pub struct CompactionWrite<'a> {
    /// The attempt root to parent onto, `None` for a parentless root trace.
    pub parent: Option<&'a SpanContext>,
    /// The push identity for a parentless root trace.
    pub trace_context: Option<CompactionTraceContext>,
    pub outcome: CompactionOutcome,
    pub model: Option<&'a str>,
    pub prompt: Option<CompactionPromptMeta>,
    pub usage: Option<&'a Usage>,
    pub provider_generation_id: Option<&'a str>,
    /// Why a skip (or failure) happened: `under-cap`, `non-delivered`,
    /// `no-route`, `no-key`, `inference-timeout`, ...
    pub gate: Option<&'a str>,
    /// Optional structured JSON input describing the compaction check.
    pub input: Option<&'a str>,
    /// Optional structured JSON output describing the skip or compaction result.
    pub output: Option<&'a str>,
}

/// One open attempt. A disabled tracer's attempt records nothing.
pub struct Attempt {
    inner: Option<AttemptInner>,
}

fn format_inference_input(
    messages_json: &str,
    available_tools: &[tessera_core::tools::ToolSpec],
) -> String {
    if available_tools.is_empty() {
        return messages_json.to_owned();
    }
    let Ok(Value::Array(messages)) = serde_json::from_str::<Value>(messages_json) else {
        return messages_json.to_owned();
    };
    let tools: Vec<Value> = available_tools
        .iter()
        .map(tessera_core::tools::tool_spec_openai_json)
        .collect();
    serde_json::json!({
        "messages": messages,
        "tools": tools,
    })
    .to_string()
}

fn available_tool_attributes(available_tools: &[tessera_core::tools::ToolSpec]) -> Vec<KeyValue> {
    let names: Vec<Value> = available_tools
        .iter()
        .map(|tool| Value::String(tool.name.clone()))
        .collect();
    let mut attrs = vec![
        json_attr(
            "langfuse.observation.metadata.availableTools",
            &Value::Array(names),
        ),
        json_attr(
            "langfuse.observation.metadata.toolCount",
            &Value::from(available_tools.len()),
        ),
    ];
    if !available_tools.is_empty() {
        let otel_defs: Vec<Value> = available_tools
            .iter()
            .map(tessera_core::tools::tool_spec_otel_json)
            .collect();
        attrs.push(KeyValue::new(
            GEN_AI_TOOL_DEFINITIONS,
            Value::Array(otel_defs).to_string(),
        ));
        if let Some((_, bytes)) = tessera_core::tools::tool_definitions_size(available_tools) {
            attrs.push(json_attr(
                "langfuse.observation.metadata.toolDefinitionBytes",
                &Value::from(bytes),
            ));
        }
    }
    attrs
}

impl Attempt {
    /// The model invocation started: first-chunk latency measures from the
    /// first leg's invocation, excluding prompt setup.
    pub fn mark_model_start(&self) {
        if let Some(inner) = &self.inner
            && inner.model_started_at.lock().unwrap().is_none()
        {
            *inner.model_started_at.lock().unwrap() = Some(Instant::now());
        }
    }

    /// The first streamed chunk arrived.
    pub fn mark_first_chunk(&self) {
        if let Some(inner) = &self.inner
            && inner.first_chunk_at.lock().unwrap().is_none()
        {
            *inner.first_chunk_at.lock().unwrap() = Some(Instant::now());
        }
    }

    fn ttft_ms(&self) -> Option<u64> {
        let inner = self.inner.as_ref()?;
        let first = (*inner.first_chunk_at.lock().unwrap())?;
        let model_started = (*inner.model_started_at.lock().unwrap()).unwrap_or(inner.started_at);
        Some(first.saturating_duration_since(model_started).as_millis() as u64)
    }

    /// Open one inference leg's child span carrying the assembled messages
    /// and available tools the model actually saw. A disabled tracer returns
    /// a no-op.
    pub fn start_generation(
        &self,
        model: &str,
        input_json: &str,
        available_tools: &[tessera_core::tools::ToolSpec],
    ) -> GenerationSpan {
        self.start_generation_at(model, input_json, available_tools, SystemTime::now())
    }

    /// Open one inference leg's child span with an explicit wall-clock start time.
    pub fn start_generation_at(
        &self,
        model: &str,
        input_json: &str,
        available_tools: &[tessera_core::tools::ToolSpec],
        started_at: SystemTime,
    ) -> GenerationSpan {
        let Some(inner) = &self.inner else {
            return GenerationSpan { span: None };
        };
        let mut attrs = vec![
            KeyValue::new("session.id", inner.session.clone()),
            KeyValue::new("user.id", self.user_id()),
            KeyValue::new(OBSERVATION_TYPE, "generation"),
            KeyValue::new(MODEL_NAME, model.to_owned()),
            KeyValue::new(INPUT, format_inference_input(input_json, available_tools)),
        ];
        attrs.extend(available_tool_attributes(available_tools));
        let builder = inner
            .tracer
            .tracer
            .span_builder(INFERENCE_SPAN_NAME)
            .with_start_time(started_at)
            .with_attributes(attrs);
        let span = inner
            .tracer
            .tracer
            .build_with_context(builder, &inner.root_context);
        GenerationSpan { span: Some(span) }
    }

    /// Record one completed LLM inference turn with real wall-clock timestamps,
    /// full usage breakdown, cost details, and routing metadata.
    pub fn record_inference_turn(&self, turn: &InferenceTurnReport, input_json: Option<&str>) {
        let Some(inner) = &self.inner else {
            return;
        };
        let start_time = ms_to_system_time(turn.started_at_ms);
        let end_time = ms_to_system_time(turn.ended_at_ms.max(turn.started_at_ms));
        let output_attr = if !turn.tool_call_details.is_empty()
            || (turn.output_text.is_empty() && !turn.reasoning.is_empty())
        {
            let mut msg = serde_json::Map::new();
            msg.insert("role".into(), Value::String("assistant".into()));
            if turn.output_text.is_empty() {
                msg.insert("content".into(), Value::Null);
            } else {
                msg.insert("content".into(), Value::String(turn.output_text.clone()));
            }
            if !turn.reasoning.is_empty() {
                msg.insert("reasoning".into(), Value::String(turn.reasoning.clone()));
            }
            if !turn.tool_call_details.is_empty() {
                msg.insert(
                    "tool_calls".into(),
                    Value::Array(
                        turn.tool_call_details
                            .iter()
                            .map(|call| {
                                serde_json::json!({
                                    "id": call.id,
                                    "type": "function",
                                    "function": {
                                        "name": call.name,
                                        "arguments": call.arguments,
                                    }
                                })
                            })
                            .collect(),
                    ),
                );
            }
            Some(Value::Object(msg).to_string())
        } else if !turn.output_text.is_empty() {
            Some(turn.output_text.clone())
        } else {
            None
        };
        let mut attrs = vec![
            KeyValue::new("session.id", inner.session.clone()),
            KeyValue::new("user.id", self.user_id()),
            KeyValue::new(OBSERVATION_TYPE, "generation"),
            KeyValue::new(MODEL_NAME, turn.requested_model.clone()),
        ];
        if let Some(input) = input_json.or(turn.input_json.as_deref()) {
            attrs.push(KeyValue::new(
                INPUT,
                format_inference_input(input, &turn.available_tools),
            ));
        }
        attrs.extend(available_tool_attributes(&turn.available_tools));
        if let Some(output) = output_attr {
            attrs.push(KeyValue::new(OUTPUT, output));
        }
        let builder = inner
            .tracer
            .tracer
            .span_builder(INFERENCE_SPAN_NAME)
            .with_start_time(start_time)
            .with_attributes(attrs);
        let mut span = inner
            .tracer
            .tracer
            .build_with_context(builder, &inner.root_context);
        if let Some(encoded) = build_usage_details(
            turn.usage.input_tokens,
            turn.usage.output_tokens,
            turn.usage.cached_input_tokens,
            turn.usage.reasoning_tokens,
        ) {
            span.set_attribute(KeyValue::new(USAGE_DETAILS, encoded));
        }
        if let Some(model) = turn.served_model.as_deref() {
            span.set_attribute(KeyValue::new(SERVED_MODEL, model.to_owned()));
        }
        if let Some(provider) = turn.served_provider.as_deref() {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.servedProvider",
                &Value::String(provider.into()),
            ));
        }
        if let Some(request_id) = turn.request_id.as_deref() {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.requestId",
                &Value::String(request_id.into()),
            ));
        }
        if let Some(provider_generation_id) = turn.provider_generation_id.as_deref() {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.providerGenerationId",
                &Value::String(provider_generation_id.into()),
            ));
        }
        if let Some(router) = turn.usage.router_metadata.as_ref() {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.openrouter",
                router,
            ));
        }
        if let Some(details) = turn.usage.cost_details.as_ref() {
            let members = details.to_json();
            if !members.is_empty() {
                span.set_attribute(json_attr(COST_DETAILS, &Value::Object(members)));
            }
        }
        if turn.usage.cost_estimated {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.costEstimated",
                &Value::Bool(true),
            ));
        }
        span.set_attribute(json_attr(
            "langfuse.observation.metadata.requestedService",
            &Value::String(turn.requested_service.clone()),
        ));
        span.set_attribute(json_attr(
            "langfuse.observation.metadata.turnIndex",
            &Value::from(turn.turn_index),
        ));
        if let Some(ttft_ms) = turn.ttft_ms {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.ttftMs",
                &Value::from(ttft_ms),
            ));
        }
        if !turn.tool_calls.is_empty() {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.toolCalls",
                &Value::Array(
                    turn.tool_calls
                        .iter()
                        .map(|name| Value::String(name.clone()))
                        .collect(),
                ),
            ));
        }
        span.end_with_timestamp(end_time);
    }

    /// Opens one tool round's span, parented onto the root: the loop
    /// owner opens one per executed batch and records every member call
    /// under it, mirroring the source round/member nesting. A disabled
    /// tracer returns a no-op round.
    pub fn start_tool_round(&self) -> ToolRound {
        self.start_tool_round_inner(SystemTime::now(), None, &[])
    }

    /// Opens one tool round's span at an explicit wall-clock start time with
    /// round index and member tool names.
    pub fn start_tool_round_at(
        &self,
        round_index: u64,
        started_at: SystemTime,
        tools: &[&str],
    ) -> ToolRound {
        self.start_tool_round_inner(started_at, Some(round_index), tools)
    }

    fn start_tool_round_inner(
        &self,
        started_at: SystemTime,
        round_index: Option<u64>,
        tools: &[&str],
    ) -> ToolRound {
        let Some(inner) = &self.inner else {
            return ToolRound {
                span: None,
                started_at,
            };
        };
        let mut attrs = vec![
            KeyValue::new("session.id", inner.session.clone()),
            KeyValue::new("user.id", self.user_id()),
            KeyValue::new(OBSERVATION_TYPE, "tool"),
        ];
        if let Some(index) = round_index {
            attrs.push(json_attr(
                "langfuse.observation.metadata.roundIndex",
                &Value::from(index),
            ));
            attrs.push(json_attr(
                "langfuse.observation.metadata.toolCount",
                &Value::from(tools.len()),
            ));
            attrs.push(json_attr(
                "langfuse.observation.metadata.tools",
                &Value::Array(tools.iter().map(|t| Value::String((*t).into())).collect()),
            ));
        }
        let builder = inner
            .tracer
            .tracer
            .span_builder(TOOL_ROUND_SPAN_NAME)
            .with_start_time(started_at)
            .with_attributes(attrs);
        let span = inner
            .tracer
            .tracer
            .build_with_context(builder, &inner.root_context);
        ToolRound {
            span: Some(span),
            started_at,
        }
    }

    /// Records one executed tool call as a member observation of the
    /// attempt, parented under the round span when one executed it. The
    /// span carries the call input and the answered observation as
    /// input/output plus the serving dialect, latency, result count, and
    /// shrink/retry telemetry as metadata — the source `updateToolObservation`
    /// members. Failed calls (error observations) end ERROR with the
    /// failure as their status. A disabled tracer drops the call. The loop
    /// owner records one per executed call so the trace shows the turn's
    /// tool work.
    pub fn record_tool_observation(&self, report: &ToolCallReport, round: Option<&ToolRound>) {
        let Some(inner) = &self.inner else {
            return;
        };
        let parent = round
            .and_then(|round| round.context())
            .unwrap_or_else(|| inner.root_context.clone());
        let start_time = report
            .started_at_ms
            .map(ms_to_system_time)
            .unwrap_or_else(|| round.map(|r| r.started_at).unwrap_or_else(SystemTime::now));
        let end_time = report
            .ended_at_ms
            .map(ms_to_system_time)
            .unwrap_or_else(|| start_time + std::time::Duration::from_millis(report.latency_ms))
            .max(start_time);
        let builder = inner
            .tracer
            .tracer
            .span_builder(TOOL_SPAN_NAME)
            .with_start_time(start_time)
            .with_attributes(vec![
                KeyValue::new("session.id", inner.session.clone()),
                KeyValue::new("user.id", self.user_id()),
                KeyValue::new(OBSERVATION_TYPE, "tool"),
                KeyValue::new(GEN_AI_TOOL_NAME, report.tool.clone()),
            ]);
        let mut span = inner.tracer.tracer.build_with_context(builder, &parent);
        if let Some(call_id) = report.call_id.as_deref() {
            span.set_attribute(KeyValue::new(GEN_AI_TOOL_CALL_ID, call_id.to_owned()));
        }
        if let Some(input) = report.input.as_deref() {
            span.set_attribute(KeyValue::new(INPUT, input.to_owned()));
            span.set_attribute(KeyValue::new(GEN_AI_TOOL_ARGUMENTS, input.to_owned()));
        }
        span.set_attribute(KeyValue::new(OUTPUT, report.output.clone()));
        span.set_attribute(KeyValue::new(GEN_AI_TOOL_RESULT, report.output.clone()));
        let mut metadata = serde_json::Map::new();
        metadata.insert("tool".into(), Value::String(report.tool.clone()));
        if let Some(provider) = report.provider.as_deref() {
            metadata.insert("provider".into(), Value::String(provider.into()));
        }
        if let Some(tier) = report.tier.as_deref() {
            metadata.insert(
                "tier".into(),
                Value::Array(
                    tier.iter()
                        .map(|entry| Value::String(entry.clone()))
                        .collect(),
                ),
            );
        }
        if let Some(mode) = report.served_mode.as_deref() {
            metadata.insert("servedMode".into(), Value::String(mode.into()));
        }
        if let Some(ask) = report.ask.as_deref() {
            metadata.insert(
                "ask".into(),
                Value::Array(
                    ask.iter()
                        .map(|feature| Value::String(feature.clone()))
                        .collect(),
                ),
            );
        }
        if let Some(stats) = report.fetch.as_ref() {
            let mut retry = serde_json::Map::new();
            retry.insert("started".into(), Value::Bool(stats.retried));
            if let Some(note) = stats.retry_note {
                retry.insert("note".into(), Value::String(note.into()));
            }
            if let Some(outcome) = stats.retry_outcome {
                retry.insert("outcome".into(), Value::String(outcome.into()));
            }
            metadata.insert("retry".into(), Value::Object(retry));
        }
        if let Some(shrink) = report.shrink.as_ref() {
            metadata.insert(
                "shrink".into(),
                serde_json::json!({"method": shrink.method, "outcome": shrink.outcome}),
            );
        }
        metadata.insert("latencyMs".into(), Value::from(report.latency_ms));
        metadata.insert("resultCount".into(), Value::from(report.result_count));
        metadata.insert("ok".into(), Value::Bool(report.ok));
        span.set_attribute(json_attr(
            "langfuse.observation.metadata.tool",
            &Value::String(report.tool.clone()),
        ));
        for (name, value) in &metadata {
            if name != "tool" {
                span.set_attribute(json_attr(
                    &format!("langfuse.observation.metadata.{name}"),
                    value,
                ));
            }
        }
        if !report.ok {
            span.set_attribute(KeyValue::new(LEVEL, "ERROR"));
            if let Some(error) = report.error.as_deref() {
                span.set_attribute(KeyValue::new(STATUS_MESSAGE, error.to_owned()));
            }
        }
        span.end_with_timestamp(end_time);
    }

    /// Stages the steering ids the attempt applied: `settle` reports them as
    /// `steeringApplied` with the `steeringBoundary` tool-turn count,
    /// mirroring the source settle. The start drain precedes turn zero, so
    /// the boundary is zero — like the source `state.toolTurns` at drain.
    /// The loop owner calls this before settling with the attempt session's
    /// applied ids.
    pub fn set_steering_applied(&self, applied: Vec<String>, boundary: u64) {
        if let Some(inner) = &self.inner {
            *inner.steering_applied.lock().unwrap() = (applied, boundary);
        }
    }

    /// Stages the terminal turn's provider generation id and measured spend:
    /// `settle` reports them as `providerGenerationId` (both outcomes) and `costUsd`
    /// (delivered). The loop owner calls this before settling.
    pub fn set_terminal_outcome(
        &self,
        provider_generation_id: Option<String>,
        cost_usd: Option<f64>,
    ) {
        if let Some(inner) = &self.inner {
            *inner.terminal.lock().unwrap() = Some(TerminalOutcome {
                provider_generation_id,
                cost_usd,
            });
        }
    }

    /// The attempt root's span context: the loop owner carries it with the
    /// reply so post-settle work (compaction) parents onto this trace.
    /// `None` without a tracer.
    pub fn span_context(&self) -> Option<SpanContext> {
        self.inner
            .as_ref()
            .map(|inner| inner.root_context.span().span_context().clone())
    }

    fn user_id(&self) -> String {
        // The child repeats the identity so a hermetic export reads without
        // joining on the parent.
        self.inner
            .as_ref()
            .map(|inner| inner.user.clone())
            .unwrap_or_default()
    }

    /// Settle the attempt: the root span takes the reply (or the error),
    /// the prompt provenance, and the settlement metadata, then ends. The
    /// export runs on the batch processor; its failure never surfaces.
    /// Settling twice is a no-op; the first settle takes the root span.
    pub fn settle(&self, settlement: AttemptSettlement) {
        let Some(inner) = self.inner.as_ref() else {
            return;
        };
        if std::mem::replace(&mut *inner.settled.lock().unwrap(), true) {
            return;
        }
        let span = inner.root_context.span();
        let mut metadata: Vec<KeyValue> = Vec::new();
        let mut provenance = |part: &str, provenance: &PromptProvenance| {
            metadata.push(json_attr(
                &format!("langfuse.observation.metadata.{part}Name"),
                &Value::String(provenance.name.clone()),
            ));
            metadata.push(json_attr(
                &format!("langfuse.observation.metadata.{part}Version"),
                &Value::from(provenance.version),
            ));
            metadata.push(json_attr(
                &format!("langfuse.observation.metadata.{part}Source"),
                &Value::String(provenance.source.as_str().into()),
            ));
        };
        if let Some(prompt) = &settlement.prompt {
            provenance("prompt", prompt);
        }
        if let Some(identity) = &settlement.identity {
            provenance("identityPrompt", identity);
        }
        if let Some(persona) = &settlement.persona {
            provenance("personaPrompt", persona);
        }
        if let Some(tools_guide) = &settlement.tools_guide {
            provenance("toolsGuidePrompt", tools_guide);
        }
        if let Some(agent_prompt) = &settlement.agent_prompt {
            metadata.push(json_attr(
                "langfuse.observation.metadata.agentPromptOrigin",
                &Value::String(agent_prompt.origin.as_str().into()),
            ));
            metadata.push(json_attr(
                "langfuse.observation.metadata.agentPromptRevision",
                &Value::from(agent_prompt.revision),
            ));
            metadata.push(json_attr(
                "langfuse.observation.metadata.agentPromptSha256",
                &Value::String(agent_prompt.sha256.clone()),
            ));
        }
        if !settlement.legs.is_empty() {
            metadata.push(json_attr(
                "langfuse.observation.metadata.inferenceLegs",
                &Value::Array(settlement.legs.iter().map(leg_json).collect()),
            ));
        }
        if let Some(ttft_ms) = self.ttft_ms() {
            metadata.push(json_attr(
                "langfuse.observation.metadata.ttftMs",
                &Value::from(ttft_ms),
            ));
        }
        // Pre-settle staging the loop owner recorded: applied steering ids,
        // and the terminal turn's provider identity and measured spend.
        let (steering, boundary) = std::mem::take(&mut *inner.steering_applied.lock().unwrap());
        let terminal = inner.terminal.lock().unwrap().take().unwrap_or_default();
        if !steering.is_empty() {
            metadata.push(json_attr(
                "langfuse.observation.metadata.steeringApplied",
                &Value::Array(steering.into_iter().map(Value::String).collect()),
            ));
            metadata.push(json_attr(
                "langfuse.observation.metadata.steeringBoundary",
                &Value::from(boundary),
            ));
        }
        if let Some(provider_generation_id) = &terminal.provider_generation_id {
            metadata.push(json_attr(
                "langfuse.observation.metadata.providerGenerationId",
                &Value::String(provider_generation_id.clone()),
            ));
        }
        match &settlement.outcome {
            SettledOutcome::Delivered { reply_text } => {
                span.set_attribute(KeyValue::new(OUTPUT, reply_text.clone()));
                // The spend rides the delivered settle beside the identity,
                // mirroring the source; failed settles carry the identity
                // alone, since no billed reply exists to cost.
                if let Some(cost_usd) = terminal.cost_usd {
                    metadata.push(json_attr(
                        "langfuse.observation.metadata.costUsd",
                        &Value::from(cost_usd),
                    ));
                }
            }
            SettledOutcome::Failed { error } => {
                span.set_attribute(KeyValue::new(LEVEL, "ERROR"));
                span.set_attribute(KeyValue::new(STATUS_MESSAGE, error.clone()));
                if let Some(bounds) = &settlement.bounds {
                    metadata.push(json_attr(
                        "langfuse.observation.metadata.generationBounds",
                        bounds,
                    ));
                }
            }
        }
        for attribute in metadata {
            span.set_attribute(attribute);
        }
        span.end();
    }

    /// Drop the attempt without settling: a cancelled attempt exports
    /// nothing, and un-ended spans never reach the exporter.
    pub fn abandon(&self) {}
}

fn leg_json(leg: &InferenceLeg) -> Value {
    let mut leg_json = serde_json::Map::new();
    leg_json.insert(
        "requestedService".into(),
        Value::String(leg.requested_service.clone()),
    );
    leg_json.insert(
        "requestedModel".into(),
        Value::String(leg.requested_model.clone()),
    );
    if let Some(service) = &leg.served_service {
        leg_json.insert("servedService".into(), Value::String(service.clone()));
    }
    if let Some(model) = &leg.served_model {
        leg_json.insert("servedModel".into(), Value::String(model.clone()));
    }
    if let Some(provider) = &leg.served_provider {
        leg_json.insert("servedProvider".into(), Value::String(provider.clone()));
    }
    if let Some(request_id) = &leg.request_id {
        leg_json.insert("requestId".into(), Value::String(request_id.clone()));
    }
    if let Some(provider_generation_id) = &leg.provider_generation_id {
        leg_json.insert(
            "providerGenerationId".into(),
            Value::String(provider_generation_id.clone()),
        );
    }
    if let Some(reason) = &leg.fallback_reason {
        leg_json.insert("fallbackReason".into(), Value::String(reason.clone()));
    }
    if leg.cost_estimated {
        leg_json.insert("costEstimated".into(), Value::Bool(true));
    }
    leg_json.insert("outcome".into(), Value::String(leg.outcome.as_str().into()));
    if let Some(reason) = &leg.reason {
        leg_json.insert("reason".into(), Value::String(reason.clone()));
    }
    if let Some(ttft_ms) = leg.ttft_ms {
        leg_json.insert("ttftMs".into(), Value::from(ttft_ms));
    }
    if let Some(input_tokens) = leg.input_tokens {
        leg_json.insert("inputTokens".into(), Value::from(input_tokens));
    }
    if let Some(output_tokens) = leg.output_tokens {
        leg_json.insert("outputTokens".into(), Value::from(output_tokens));
    }
    if let Some(cached) = leg.cached_input_tokens {
        leg_json.insert("cachedInputTokens".into(), Value::from(cached));
    }
    if let Some(reasoning) = leg.reasoning_tokens {
        leg_json.insert("reasoningTokens".into(), Value::from(reasoning));
    }
    if let Some(cost_usd) = leg.cost_usd {
        leg_json.insert("costUsd".into(), Value::from(cost_usd));
    }
    if let Some(tool_count) = leg.tool_count {
        leg_json.insert("toolCount".into(), Value::from(tool_count));
    }
    if let Some(tool_definition_bytes) = leg.tool_definition_bytes {
        leg_json.insert(
            "toolDefinitionBytes".into(),
            Value::from(tool_definition_bytes),
        );
    }
    Value::Object(leg_json)
}

/// One open tool round. Ending it exports the round span; member tool
/// spans parent onto its context. A round with no members still exports,
/// marking an executed-but-empty batch.
pub struct ToolRound {
    span: Option<Span>,
    started_at: SystemTime,
}

impl ToolRound {
    /// The context member spans parent onto, `None` without a tracer.
    fn context(&self) -> Option<Context> {
        self.span
            .as_ref()
            .map(|span| Context::current().with_remote_span_context(span.span_context().clone()))
    }

    /// Attach compact JSON input/output summaries to the round span.
    pub fn set_io(&mut self, input_json: &str, output_json: &str) {
        if let Some(span) = self.span.as_mut() {
            span.set_attribute(KeyValue::new(INPUT, input_json.to_owned()));
            span.set_attribute(KeyValue::new(OUTPUT, output_json.to_owned()));
        }
    }

    /// End the round span at an explicit wall-clock timestamp.
    pub fn end_at(mut self, ended_at: SystemTime) {
        if let Some(mut span) = self.span.take() {
            let end_time = ended_at.max(self.started_at);
            let latency_ms = end_time
                .duration_since(self.started_at)
                .unwrap_or_default()
                .as_millis() as u64;
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.latencyMs",
                &Value::from(latency_ms),
            ));
            span.end_with_timestamp(end_time);
        }
    }

    /// End the round span.
    pub fn end(self) {
        self.end_at(SystemTime::now());
    }
}

/// One open inference leg. OpenTelemetry SDK ends any started span on drop, so
/// callers only open a `GenerationSpan` when they are ready to finish it.
pub struct GenerationSpan {
    span: Option<Span>,
}

/// How one leg attributed itself: the model the wire reported serving
/// the turn, the upstream provider OpenRouter routed to, and the transport
/// request id — the source `openRouterInferenceMetadata` capture members
/// that survive without the SDK's response observation.
#[derive(Default)]
pub struct GenerationAttribution<'a> {
    pub served_model: Option<&'a str>,
    pub served_provider: Option<&'a str>,
    pub request_id: Option<&'a str>,
    /// The provider's routing metadata object (`strategy`, `region`,
    /// `endpoints`, ...), when the wire reported one.
    pub router_metadata: Option<&'a Value>,
    /// The priced breakdown behind the billed cost: a measured `{total}`
    /// or an estimated `{input, output, input_cache_read?}`.
    pub cost_details: Option<&'a CostDetails>,
    pub cached_input_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cost_estimated: bool,
}

impl GenerationSpan {
    /// End the leg with the reply and the usage the provider reported.
    /// Token counts ride only when the provider reported them: usage is
    /// never zero-filled. Attribution and cost details ride beside the
    /// usage, like the source leg capture: served model, upstream
    /// provider, request id, router metadata, and the priced breakdown.
    pub fn finish_success(
        mut self,
        reply_text: &str,
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        attribution: GenerationAttribution<'_>,
    ) {
        if let Some(mut span) = self.span.take() {
            span.set_attribute(KeyValue::new(OUTPUT, reply_text.to_owned()));
            if let Some(encoded) = build_usage_details(
                input_tokens,
                output_tokens,
                attribution.cached_input_tokens,
                attribution.reasoning_tokens,
            ) {
                span.set_attribute(KeyValue::new(USAGE_DETAILS, encoded));
            }
            if let Some(model) = attribution.served_model {
                span.set_attribute(KeyValue::new(SERVED_MODEL, model.to_owned()));
            }
            if let Some(provider) = attribution.served_provider {
                span.set_attribute(json_attr(
                    "langfuse.observation.metadata.servedProvider",
                    &Value::String(provider.into()),
                ));
            }
            if let Some(request_id) = attribution.request_id {
                span.set_attribute(json_attr(
                    "langfuse.observation.metadata.requestId",
                    &Value::String(request_id.into()),
                ));
            }
            if let Some(router) = attribution.router_metadata {
                span.set_attribute(json_attr(
                    "langfuse.observation.metadata.openrouter",
                    router,
                ));
            }
            if let Some(details) = attribution.cost_details {
                let members = details.to_json();
                if !members.is_empty() {
                    span.set_attribute(json_attr(COST_DETAILS, &Value::Object(members)));
                }
            }
            if attribution.cost_estimated {
                span.set_attribute(json_attr(
                    "langfuse.observation.metadata.costEstimated",
                    &Value::Bool(true),
                ));
            }
            span.end();
        }
    }

    /// End the leg as failed; the root carries the error detail.
    pub fn finish_failure(mut self, error: &str) {
        if let Some(mut span) = self.span.take() {
            span.set_attribute(KeyValue::new(LEVEL, "ERROR"));
            span.set_attribute(KeyValue::new(STATUS_MESSAGE, error.to_owned()));
            span.end();
        }
    }
}
