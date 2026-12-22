//! OpenAI-compatible HTTP wire wrapper (`TesseraWire`) for provider-specific
//! wire extensions that sit outside Rig's core request schema:
//! - exact-filename PDF and detail-free image `prompt_parts` splicing
//! - route-gated OpenRouter `cache_control` breakpoints
//! - OpenRouter `session_id` sticky routing
//! - Isoquant `Isoquant-ZDR: required` header
//!
//! Transient `<system-reminder>` turn hints are injected onto the typed
//! `CompletionRequest` before encoding and do not touch this wire wrapper.

use reqwest::header::{HeaderName, HeaderValue};
use rig_core::completion::CompletionRequest;
use rig_core::error::EncodeError;
use rig_core::providers::openai::wire::Chat;
use rig_core::wire::{Body, Descriptor, Encoded, Mode, Wire};
use serde_json::Value;

use crate::{
    PromptCacheAnchors, RouteService, apply_prompt_cache_breakpoints,
    supports_explicit_cache_control,
};

/// Internal sentinel replaced by [`TesseraWire`] with exact multimodal content
/// parts (`UserContentPart::to_wire_json`) right before HTTP transmission.
pub(crate) const PROMPT_PARTS_SENTINEL: &str = "\u{0000}__TESSERA_PROMPT_PARTS__";

#[derive(Clone, Debug)]
pub(crate) struct TesseraWire {
    pub inner: Chat,
    pub service: RouteService,
    pub model: String,
    pub prompt_parts: Option<Vec<Value>>,
    pub session_id: Option<String>,
    pub cache_anchors: Option<PromptCacheAnchors>,
}

impl Wire for TesseraWire {
    type Op = <Chat as Wire>::Op;
    type Payload = <Chat as Wire>::Payload;
    type Frame = <Chat as Wire>::Frame;
    type Event = <Chat as Wire>::Event;
    type Decoder<'id> = <Chat as Wire>::Decoder<'id>;
    type Reassembler = <Chat as Wire>::Reassembler;

    fn describe(&self) -> Descriptor<'_> {
        self.inner.describe()
    }

    fn encode(&self, request: CompletionRequest, mode: Mode) -> Result<Encoded, EncodeError> {
        let mut encoded = self.inner.encode(request, mode)?;
        if self.service == RouteService::Isoquant {
            encoded.request.headers_mut().insert(
                HeaderName::from_static("isoquant-zdr"),
                HeaderValue::from_static("required"),
            );
        }
        let needs_cache = self.cache_anchors.is_some()
            && supports_explicit_cache_control(self.service, &self.model);
        let needs_session = self.service == RouteService::OpenRouter && self.session_id.is_some();
        if (self.prompt_parts.is_some() || needs_cache || needs_session)
            && let Body::Bytes(bytes) = encoded.request.body_mut()
            && let Ok(mut body) = serde_json::from_slice::<Value>(bytes)
        {
            log::trace!(
                model:% = self.model,
                has_prompt_parts = self.prompt_parts.is_some(),
                needs_cache,
                needs_session;
                "patching llm wire request"
            );
            if let Some(parts) = &self.prompt_parts {
                patch_prompt_parts(&mut body, parts);
            }
            if needs_cache
                && let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut)
            {
                apply_prompt_cache_breakpoints(
                    messages,
                    self.service,
                    &self.model,
                    self.cache_anchors,
                );
            }
            if needs_session
                && let Some(session_id) = &self.session_id
                && let Some(map) = body.as_object_mut()
            {
                map.insert("session_id".into(), Value::String(session_id.clone()));
            }
            if let Ok(serialized) = serde_json::to_vec(&body) {
                *bytes = serialized;
            }
        }
        Ok(encoded)
    }

    fn decoder<'id>(&self) -> Self::Decoder<'id> {
        self.inner.decoder()
    }

    fn reassembler(&self) -> Self::Reassembler {
        self.inner.reassembler()
    }
}

fn patch_prompt_parts(body: &mut Value, parts: &[Value]) {
    let Some(messages) = body.get_mut("messages").and_then(Value::as_array_mut) else {
        return;
    };
    for message in messages {
        if message.get("role").and_then(Value::as_str) != Some("user") {
            continue;
        }
        let Some(content) = message.get_mut("content") else {
            continue;
        };
        if content.as_str() == Some(PROMPT_PARTS_SENTINEL) {
            *content = Value::Array(parts.to_vec());
            return;
        }
        if let Some(arr) = content.as_array_mut()
            && let Some(pos) = arr.iter().position(|item| {
                item.get("type").and_then(Value::as_str) == Some("text")
                    && item.get("text").and_then(Value::as_str) == Some(PROMPT_PARTS_SENTINEL)
            })
        {
            arr.splice(pos..=pos, parts.iter().cloned());
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::isoquant::Isoquant;
    use rig_core::completion::Message;
    use rig_core::providers::openai::OpenAIConfig;
    use rig_core::providers::openai::wire::OPENROUTER;

    fn wire_for(service: RouteService, model: &str) -> TesseraWire {
        let inner = match service {
            RouteService::Isoquant => Isoquant::new("sk-iq-test").completion(model).wire,
            RouteService::OpenRouter => {
                OpenAIConfig::with_key(&OPENROUTER, "sk-or-test")
                    .client()
                    .chat(model)
                    .wire
            }
        };
        TesseraWire {
            inner,
            service,
            model: model.to_owned(),
            prompt_parts: None,
            session_id: None,
            cache_anchors: None,
        }
    }

    #[test]
    fn encode_sets_isoquant_zdr_header_only_for_isoquant() {
        let iq_req = CompletionRequest::new(std::sync::Arc::new(Message::user("hi")));
        let iq = wire_for(RouteService::Isoquant, "deepseek-v4.1-flash")
            .encode(iq_req, Mode::Streaming)
            .expect("isoquant request encodes");
        assert_eq!(
            iq.request
                .headers()
                .get("isoquant-zdr")
                .and_then(|v| v.to_str().ok()),
            Some("required")
        );

        let or_req = CompletionRequest::new(std::sync::Arc::new(Message::user("hi")));
        let or = wire_for(RouteService::OpenRouter, "anthropic/claude-sonnet-4.5")
            .encode(or_req, Mode::Streaming)
            .expect("openrouter request encodes");
        assert!(
            or.request.headers().get("isoquant-zdr").is_none(),
            "openrouter requests must not send Isoquant-ZDR"
        );
    }
}
