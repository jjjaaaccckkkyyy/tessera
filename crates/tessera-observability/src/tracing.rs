//! Attempt traces to Langfuse over OTLP (T10).
//!
//! One trace per generation attempt: the root span `tessera.generation`
//! carries the push as its input and the settled outcome as its metadata,
//! and one child generation span per inference leg carries the assembled
//! messages the model actually saw. Tracing is on only while the Langfuse
//! key pair is set; without it every call here is a no-op. Export failures
//! never fail a reply: the batch processor owns the only export path, and
//! [`Tracer::flush`] swallows its result.

use super::mask::{mask_attribute_value, redact_data_url_attribute};

use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};

use base64::Engine as _;
use opentelemetry::trace::{Span as _, SpanContext, TraceContextExt, Tracer as _};
use opentelemetry::{Context, KeyValue};
use opentelemetry_otlp::{WithExportConfig, WithHttpConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SdkTracer, SdkTracerProvider, Span, SpanExporter, SpanProcessor};
use serde_json::Value;

use tessera_core::types::{CostDetails, LangfuseConfig, ToolCallReport, Usage};

/// The root span name. The source names it `gordon.generation`; Tessera owns
/// its traces under its own name (ADR-0002/0006 renames).
pub const SPAN_NAME: &str = "tessera.generation";
/// One child span per inference leg, carrying the assembled messages.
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

const INPUT: &str = "langfuse.observation.input";
const OUTPUT: &str = "langfuse.observation.output";
const GEN_AI_INPUT_MESSAGES: &str = "gen_ai.input.messages";
const GEN_AI_OUTPUT_MESSAGES: &str = "gen_ai.output.messages";
const GEN_AI_SYSTEM_INSTRUCTIONS: &str = "gen_ai.system_instructions";
const GEN_AI_TOOL_ARGUMENTS: &str = "gen_ai.tool.call.arguments";
const GEN_AI_TOOL_RESULT: &str = "gen_ai.tool.call.result";
const OBSERVATION_TYPE: &str = "langfuse.observation.type";
const LEVEL: &str = "langfuse.observation.level";
const STATUS_MESSAGE: &str = "langfuse.observation.status_message";
const MODEL_NAME: &str = "langfuse.observation.model.name";
const SERVED_MODEL: &str = "langfuse.observation.served_model";
const USAGE_DETAILS: &str = "langfuse.observation.usage_details";

pub use tessera_core::types::{DynamicProvenance, PromptProvenance, PromptSourceKind};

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
    pub generation_id: Option<String>,
    pub fallback_reason: Option<String>,
    pub cost_estimated: bool,
    pub outcome: LegOutcome,
    pub reason: Option<String>,
    pub ttft_ms: Option<u64>,
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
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
    pub dynamic: Option<DynamicProvenance>,
    /// The effective generation bounds, when the envelope asked any.
    pub bounds: Option<Value>,
    pub legs: Vec<InferenceLeg>,
}

/// Everything a trace records about the push the attempt answers.
pub struct AttemptStart<'a> {
    pub agent_id: &'a str,
    pub interface_id: &'a str,
    pub agent_name: Option<&'a str>,
    pub message_id: &'a str,
    pub message_text: &'a str,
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

    /// Build a `tracing-opentelemetry` layer backed by this tracer's OTel
    /// provider (including `MaskingProcessor` and OTLP export to Langfuse),
    /// so Rig's GenAI `tracing` spans (`invoke_agent`, `chat`, `execute_tool`)
    /// export alongside Tessera's attempt spans.
    pub fn tracing_layer<S>(
        &self,
    ) -> Option<tracing_opentelemetry::OpenTelemetryLayer<S, SdkTracer>>
    where
        S: tracing::Subscriber + for<'span> tracing_subscriber::registry::LookupSpan<'span>,
    {
        let inner = self.inner.as_ref()?;
        Some(tracing_opentelemetry::layer().with_tracer(inner.tracer.clone()))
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
                tracing::warn!(%error, "tracing degraded to off (the export endpoint is unusable)");
                return Self::disabled();
            }
        };
        let processor = opentelemetry_sdk::trace::BatchSpanProcessor::builder(exporter).build();
        let provider = SdkTracerProvider::builder()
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
            tracing::debug!(
                narrative = "ambient-facts",
                agent_id = start.agent_id,
                interface_id = start.interface_id,
                message_id = start.message_id,
                ambient = ?ambient,
                "ambient facts carried — the members and values the push rode into the ambient block"
            );
        }
        let Some(inner) = self.inner.clone() else {
            return Attempt { inner: None };
        };
        let mut input = serde_json::Map::new();
        input.insert("message".into(), Value::String(start.message_text.into()));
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
        let session = format!("{}:{}", start.agent_id, start.interface_id);
        let mut attributes = vec![
            KeyValue::new("session.id", session.clone()),
            KeyValue::new("user.id", start.agent_id.to_owned()),
            KeyValue::new(
                "langfuse.tags",
                serde_json::to_string(&[TRACE_TAG]).unwrap_or_default(),
            ),
            KeyValue::new(INPUT, Value::Object(input).to_string()),
            json_attr(
                "langfuse.trace.metadata.messageId",
                &Value::String(start.message_id.into()),
            ),
            json_attr(
                "langfuse.trace.metadata.agentId",
                &Value::String(start.agent_id.into()),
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
        if let Some(agent_name) = start.agent_name {
            attributes.push(json_attr(
                "langfuse.trace.metadata.agentName",
                &Value::String(agent_name.into()),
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
            _ => Context::current_with_span(builder.start(&inner.tracer)),
        };
        Attempt {
            inner: Some(AttemptInner {
                tracer: inner,
                root_context,
                session,
                user: start.agent_id.to_owned(),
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
            tracing::warn!(%error, "trace export flush failed — the reply already settled");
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
        let parent_cx = match write.parent {
            Some(parent) => Context::current().with_remote_span_context(parent.clone()),
            None => Context::current(),
        };
        let builder = inner
            .tracer
            .span_builder(COMPACTION_SPAN_NAME)
            .with_start_time(SystemTime::now());
        let mut span = inner.tracer.build_with_context(builder, &parent_cx);
        if let Some(context) = &write.trace_context {
            span.set_attribute(json_attr(
                "langfuse.trace.metadata.agentId",
                &Value::String(context.agent_id.clone()),
            ));
            span.set_attribute(json_attr(
                "langfuse.trace.metadata.interfaceId",
                &Value::String(context.interface_id.clone()),
            ));
            span.set_attribute(json_attr(
                "langfuse.trace.metadata.messageId",
                &Value::String(context.message_id.clone()),
            ));
        }
        span.set_attribute(json_attr(
            "langfuse.observation.metadata.outcome",
            &Value::String(write.outcome.label().into()),
        ));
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
            let mut details = serde_json::Map::new();
            if let Some(input) = usage.input_tokens {
                details.insert("input".into(), Value::from(input));
            }
            if let Some(output) = usage.output_tokens {
                details.insert("output".into(), Value::from(output));
            }
            if !details.is_empty() {
                span.set_attribute(KeyValue::new(
                    USAGE_DETAILS,
                    Value::Object(details).to_string(),
                ));
            }
            if let Some(cost) = usage.cost_usd {
                span.set_attribute(json_attr(
                    "langfuse.observation.metadata.costUsd",
                    &Value::from(cost),
                ));
            }
        }
        if let Some(generation_id) = write.generation_id {
            span.set_attribute(json_attr(
                "langfuse.observation.metadata.generationId",
                &Value::String(generation_id.into()),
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
    generation_id: Option<String>,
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
    pub agent_id: String,
    pub interface_id: String,
    pub message_id: String,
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
    pub generation_id: Option<&'a str>,
    /// Why a skip (or failure) happened: `under-cap`, `non-delivered`,
    /// `no-route`, `no-key`, `inference-timeout`, ...
    pub gate: Option<&'a str>,
}

/// One open attempt. A disabled tracer's attempt records nothing.
pub struct Attempt {
    inner: Option<AttemptInner>,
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
    /// the model actually saw. A disabled tracer returns a no-op.
    pub fn start_generation(&self, model: &str, input_json: &str) -> GenerationSpan {
        let Some(inner) = &self.inner else {
            return GenerationSpan { span: None };
        };
        let builder = inner
            .tracer
            .tracer
            .span_builder(INFERENCE_SPAN_NAME)
            .with_start_time(SystemTime::now())
            .with_attributes(vec![
                KeyValue::new("session.id", inner.session.clone()),
                KeyValue::new("user.id", self.user_id()),
                KeyValue::new(OBSERVATION_TYPE, "generation"),
                KeyValue::new(MODEL_NAME, model.to_owned()),
                KeyValue::new(INPUT, input_json.to_owned()),
            ]);
        let span = inner
            .tracer
            .tracer
            .build_with_context(builder, &inner.root_context);
        GenerationSpan { span: Some(span) }
    }

    /// Opens one tool round's span, parented onto the root: the loop
    /// owner opens one per executed batch and records every member call
    /// under it, mirroring the source round/member nesting. A disabled
    /// tracer returns a no-op round.
    pub fn start_tool_round(&self) -> ToolRound {
        let Some(inner) = &self.inner else {
            return ToolRound { span: None };
        };
        let builder = inner
            .tracer
            .tracer
            .span_builder(TOOL_ROUND_SPAN_NAME)
            .with_start_time(SystemTime::now())
            .with_attributes(vec![
                KeyValue::new("session.id", inner.session.clone()),
                KeyValue::new("user.id", self.user_id()),
                KeyValue::new(OBSERVATION_TYPE, "tool"),
            ]);
        let span = inner
            .tracer
            .tracer
            .build_with_context(builder, &inner.root_context);
        ToolRound { span: Some(span) }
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
        let builder = inner
            .tracer
            .tracer
            .span_builder(TOOL_SPAN_NAME)
            .with_start_time(SystemTime::now())
            .with_attributes(vec![
                KeyValue::new("session.id", inner.session.clone()),
                KeyValue::new("user.id", self.user_id()),
                KeyValue::new(OBSERVATION_TYPE, "tool"),
            ]);
        let mut span = inner.tracer.tracer.build_with_context(builder, &parent);
        if let Some(input) = report.input.as_deref() {
            span.set_attribute(KeyValue::new(INPUT, input.to_owned()));
        }
        span.set_attribute(KeyValue::new(OUTPUT, report.output.clone()));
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
        span.end();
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
    /// `settle` reports them as `generationId` (both outcomes) and `costUsd`
    /// (delivered). The loop owner calls this before settling.
    pub fn set_terminal_outcome(&self, generation_id: Option<String>, cost_usd: Option<f64>) {
        if let Some(inner) = &self.inner {
            *inner.terminal.lock().unwrap() = Some(TerminalOutcome {
                generation_id,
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

    /// The attempt root's OpenTelemetry context, used to parent Rig GenAI
    /// `tracing` spans (`invoke_agent` -> `chat` / `execute_tool`) directly
    /// under `tessera.generation` in one unbroken trace tree.
    pub fn otel_context(&self) -> Option<opentelemetry::Context> {
        self.inner.as_ref().map(|inner| inner.root_context.clone())
    }

    /// Parent `span` onto this attempt's OpenTelemetry root context when
    /// tracing is active. No-op when the tracer is disabled.
    pub fn attach_to_tracing_span(&self, span: &tracing::Span) {
        use tracing_opentelemetry::OpenTelemetrySpanExt as _;
        if let Some(cx) = self.otel_context() {
            let _ = span.set_parent(cx);
        }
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
        if let Some(dynamic) = &settlement.dynamic {
            metadata.push(json_attr(
                "langfuse.observation.metadata.dynamicPromptName",
                &Value::String(dynamic.name.clone()),
            ));
            metadata.push(json_attr(
                "langfuse.observation.metadata.dynamicPromptVersion",
                &Value::from(dynamic.version),
            ));
            if dynamic.empty {
                metadata.push(json_attr(
                    "langfuse.observation.metadata.dynamicPromptEmpty",
                    &Value::Bool(true),
                ));
            }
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
        if let Some(generation_id) = &terminal.generation_id {
            metadata.push(json_attr(
                "langfuse.observation.metadata.generationId",
                &Value::String(generation_id.clone()),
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
    if let Some(generation_id) = &leg.generation_id {
        leg_json.insert("generationId".into(), Value::String(generation_id.clone()));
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
}

impl ToolRound {
    /// The context member spans parent onto, `None` without a tracer.
    fn context(&self) -> Option<Context> {
        self.span
            .as_ref()
            .map(|span| Context::current().with_remote_span_context(span.span_context().clone()))
    }

    /// End the round span.
    pub fn end(mut self) {
        if let Some(mut span) = self.span.take() {
            span.end();
        }
    }
}

/// One open inference leg. The consuming finishers end the span; dropping
/// without finishing exports nothing.
pub struct GenerationSpan {
    span: Option<Span>,
}

/// How one leg attributed itself: the model the wire reported serving
/// the turn, the upstream provider OpenRouter routed to, and the transport
/// request id — the source `openRouterInferenceMetadata` capture members
/// that survive without the SDK's response observation.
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
            let mut usage = serde_json::Map::new();
            if let Some(input) = input_tokens {
                usage.insert("input".into(), Value::from(input));
            }
            if let Some(output) = output_tokens {
                usage.insert("output".into(), Value::from(output));
            }
            if !usage.is_empty() {
                span.set_attribute(KeyValue::new(
                    USAGE_DETAILS,
                    Value::Object(usage).to_string(),
                ));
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
                    span.set_attribute(json_attr(
                        "langfuse.observation.cost_details",
                        &Value::Object(members),
                    ));
                }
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
