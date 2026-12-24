//! Route-gated OpenRouter prompt cache breakpoints.
//!
//! Attaches `cache_control: { type: "ephemeral" }` to up to 4 wire message
//! breakpoints (`global_system_idx`, `agent_system_idx`, `history_end_idx`, and
//! the last `tool` message after `current_turn_idx`) on OpenRouter models that
//! honor explicit cache control. Isoquant and unsupported OpenRouter slugs
//! pass through untouched.

use std::collections::BTreeSet;

use serde_json::{Value, json};

use crate::RouteService;

/// Wire message indices anchoring prefix cache breakpoints for one turn.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PromptCacheAnchors {
    /// Last static global system message (core / persona / tools-guide).
    pub global_system_idx: Option<usize>,
    /// Last agent-scoped system message (per-Bot Agent prompt, or identity when omitted).
    pub agent_system_idx: Option<usize>,
    /// Incoming Human turn index on the wire.
    pub current_turn_idx: Option<usize>,
}

const EXPLICIT_QWEN_MODELS: &[&str] = &[
    "qwen/qwen3-max",
    "qwen/qwen-plus",
    "qwen/qwen3.6-plus",
    "qwen/qwen3-coder-plus",
    "qwen/qwen3-coder-flash",
];

fn is_openai_explicit_cache_model(lower_model: &str) -> bool {
    let Some(rest) = lower_model.strip_prefix("openai/gpt-") else {
        return false;
    };
    if let Some(minor) = rest.strip_prefix("5.") {
        let digit_count = minor.bytes().take_while(u8::is_ascii_digit).count();
        if digit_count >= 2 {
            return true;
        }
        if digit_count == 1 {
            return matches!(minor.as_bytes()[0], b'6'..=b'9');
        }
        return false;
    }
    let bytes = rest.as_bytes();
    matches!(bytes.first(), Some(b'6'..=b'9')) && matches!(bytes.get(1), None | Some(b'.'))
}

/// Whether `service` + `model` supports explicit `cache_control` breakpoints.
pub fn supports_explicit_cache_control(service: RouteService, model: &str) -> bool {
    if service != RouteService::OpenRouter {
        return false;
    }
    let lower = model.to_ascii_lowercase();
    if lower.starts_with("anthropic/") {
        return true;
    }
    if EXPLICIT_QWEN_MODELS.contains(&lower.as_str()) {
        return true;
    }
    is_openai_explicit_cache_model(&lower)
}

fn attach_cache_control_to_message(message: &mut Value) {
    let Some(content) = message.get_mut("content") else {
        return;
    };
    match content {
        Value::String(text) => {
            if text.is_empty() {
                return;
            }
            let owned = std::mem::take(text);
            *content = json!([{
                "type": "text",
                "text": owned,
                "cache_control": { "type": "ephemeral" }
            }]);
        }
        Value::Array(parts) => {
            let Some(last) = parts.last_mut() else {
                return;
            };
            let Some(obj) = last.as_object_mut() else {
                return;
            };
            if obj.get("type").and_then(Value::as_str) == Some("text")
                && obj.get("text").and_then(Value::as_str) == Some("")
            {
                return;
            }
            obj.insert("cache_control".into(), json!({ "type": "ephemeral" }));
        }
        _ => {}
    }
}

/// Mutates wire `messages` in-place to attach explicit `cache_control` markers
/// at the stable prefix boundaries when the route supports explicit caching.
pub fn apply_prompt_cache_breakpoints(
    messages: &mut [Value],
    service: RouteService,
    model: &str,
    anchors: Option<PromptCacheAnchors>,
) {
    let Some(anchors) = anchors else {
        return;
    };
    if !supports_explicit_cache_control(service, model) || messages.is_empty() {
        return;
    }

    let mut targets = BTreeSet::new();
    if let Some(idx) = anchors.global_system_idx
        && idx < messages.len()
    {
        targets.insert(idx);
    }
    if let Some(idx) = anchors.agent_system_idx
        && idx < messages.len()
    {
        targets.insert(idx);
    }
    if let Some(ct) = anchors.current_turn_idx
        && ct > 0
        && ct < messages.len()
    {
        targets.insert(ct - 1);
    }
    if let Some(ct) = anchors.current_turn_idx {
        for idx in ((ct + 1)..messages.len()).rev() {
            if messages[idx].get("role").and_then(Value::as_str) == Some("tool") {
                targets.insert(idx);
                break;
            }
        }
    }

    if !targets.is_empty() {
        log::trace!(
            model,
            messages = messages.len(),
            breakpoint_count = targets.len();
            "prompt cache breakpoints applied"
        );
    }
    for idx in targets {
        attach_cache_control_to_message(&mut messages[idx]);
    }
}
