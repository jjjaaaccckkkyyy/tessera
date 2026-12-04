//! The ambient mask (T10): the whole Langfuse export rides through here
//! before it leaves the daemon. Fact values and whole places redact to
//! `[masked]` with member names surviving; anything the shared anchors do
//! not recognize fails closed to `[masked]`, never passthrough.
//!
//! Source parity: `observability/tracing.ts` `maskAmbientBlockText`,
//! `maskFactMembers`, `maskExportValue`, and `AmbientMaskSpanProcessor`,
//! with the `platform/ambient.ts` anchors. `$` sequences in caller strings
//! are never expanded: every substitution is a literal splice.

use opentelemetry::Value as Attr;
use serde_json::Value;

use crate::generation::prompts::{
    AMBIENT_PLACE_PREFIX, AMBIENT_TIME_PREFIX, ambient_time_body_len,
};

pub const MASKED: &str = "[masked]";
const MASKED_JSON: &str = "\"[masked]\"";

const FACT_MEMBERS: [&str; 2] = ["timezone", "locale"];

const HINT_OPEN: &str = "\n<runtime-turn-hint>Completed tool turns: ";
const HINT_MIDDLE: &str = ". Suggested total: ";
const HINT_CLOSE: &str = ". Registration-only and working-line-only batches do not count. This is advisory, not a limit. Batch independent tool calls together. Tools remain available beyond the suggestion.</runtime-turn-hint>";
/// `Number.MAX_SAFE_INTEGER`: longer digit runs are forged, never trusted.
const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

/// Parse one trusted hint count: digits, no leading zero unless the count is
/// exactly `0`, and within the safe-integer bound.
fn hint_count(rest: &str) -> Option<(u64, usize)> {
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
        return None;
    }
    if digits > 1 && rest.as_bytes()[0] == b'0' {
        return None;
    }
    let value: u64 = rest[..digits].parse().ok()?;
    if value > MAX_SAFE_INTEGER {
        return None;
    }
    Some((value, digits))
}

/// The trusted turn-hint prefix at the start of `after_header`, or empty when
/// the bytes are not the composer's own hint. A forged or malformed hint is
/// never trusted: the caller falls through to the fail-closed tail rules.
fn trusted_hint_prefix(after_header: &str) -> &str {
    let Some(turns) = after_header.strip_prefix(HINT_OPEN) else {
        return "";
    };
    let Some((_, used)) = hint_count(turns) else {
        return "";
    };
    let Some(total) = turns
        .get(used..)
        .and_then(|rest| rest.strip_prefix(HINT_MIDDLE))
    else {
        return "";
    };
    // The suggested total is one-based: `0` is never composed.
    if total.as_bytes().first() == Some(&b'0') {
        return "";
    }
    let Some((_, total_used)) = hint_count(total) else {
        return "";
    };
    let tail = &total[total_used..];
    if !tail.starts_with(HINT_CLOSE) {
        return "";
    }
    let len = HINT_OPEN.len() + used + HINT_MIDDLE.len() + total_used + HINT_CLOSE.len();
    &after_header[..len]
}

fn is_word_char(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

/// Redact every `timezone: <value>` / `locale: <value>` fact value, keeping
/// the member names. Values run to the next `;`, `)`, or end of string.
fn mask_fact_members(parenthetical: &str) -> String {
    let bytes = parenthetical.as_bytes();
    let mut out = String::with_capacity(parenthetical.len());
    let mut index = 0;
    while index < bytes.len() {
        let mut matched: Option<usize> = None;
        for member in FACT_MEMBERS {
            if parenthetical[index..].starts_with(member)
                && parenthetical[index + member.len()..].starts_with(": ")
                && (index == 0 || !is_word_char(bytes[index - 1]))
            {
                matched = Some(member.len());
                break;
            }
        }
        if let Some(member_len) = matched {
            out.push_str(&parenthetical[index..index + member_len]);
            out.push_str(": ");
            out.push_str(MASKED);
            index += member_len + 2;
            while index < bytes.len() && bytes[index] != b';' && bytes[index] != b')' {
                index += 1;
            }
        } else {
            out.push(bytes[index] as char);
            index += 1;
        }
    }
    out
}

/// Whether `text` is exactly one composed fact parenthetical:
/// `(timezone: X; locale: Y)` with known members only.
fn is_fact_parenthetical(text: &str) -> bool {
    let Some(body) = text
        .strip_prefix('(')
        .and_then(|rest| rest.strip_suffix(')'))
    else {
        return false;
    };
    for member in body.split("; ") {
        let Some((name, value)) = member.split_once(": ") else {
            return false;
        };
        if !FACT_MEMBERS.contains(&name) || value.is_empty() {
            return false;
        }
        if value.contains(';') || value.contains(')') {
            return false;
        }
    }
    true
}

/// The first known fact opener (`(timezone: ` / `(locale: `), if any.
/// Parentheses inside caller place text are never misread as the fact block:
///
/// only the known openers split the place from its facts.
fn find_fact_opener(after_place: &str) -> Option<usize> {
    ["(timezone: ", "(locale: "]
        .iter()
        .filter_map(|opener| after_place.find(opener))
        .min()
}

/// Redact one ambient block. Bytes that do not open with the date prefix are
/// not the block's shape and ride verbatim; a date prefix followed by
/// anything the composer never emits fails closed to `[masked]`.
pub fn mask_ambient_block_text(text: &str) -> String {
    if !text.starts_with(AMBIENT_TIME_PREFIX) {
        return text.to_owned();
    }
    let Some(body_len) = ambient_time_body_len(&text[AMBIENT_TIME_PREFIX.len()..]) else {
        return MASKED.to_owned();
    };
    let header = &text[..AMBIENT_TIME_PREFIX.len() + body_len];
    let after_header = &text[header.len()..];
    let hint = trusted_hint_prefix(after_header);
    let tail = &after_header[hint.len()..];
    if tail.is_empty() {
        return format!("{header}{hint}");
    }
    if !tail.starts_with(&format!(" {AMBIENT_PLACE_PREFIX}")) {
        let parenthetical = tail.get(1..).unwrap_or("");
        if !is_fact_parenthetical(parenthetical) {
            return MASKED.to_owned();
        }
        return format!("{header}{hint} {}", mask_fact_members(parenthetical));
    }
    let after_place = &tail[1 + AMBIENT_PLACE_PREFIX.len()..];
    let Some(opener) = find_fact_opener(after_place) else {
        if after_place.ends_with('.') {
            return format!("{header}{hint} {AMBIENT_PLACE_PREFIX}{MASKED}.");
        }
        return MASKED.to_owned();
    };
    let rest = &after_place[opener..];
    if !rest.ends_with('.') || !is_fact_parenthetical(&rest[..rest.len() - 1]) {
        return MASKED.to_owned();
    }
    format!(
        "{header}{hint} {AMBIENT_PLACE_PREFIX}{MASKED} {}",
        mask_fact_members(rest)
    )
}

/// Mask the `ambient` member's values without recursing into `location`: the
/// exported keys must not leak which location fields rode the push.
fn mask_ambient_value(value: &Value) -> Value {
    match value {
        Value::Object(members) => Value::Object(
            members
                .keys()
                .map(|key| (key.clone(), Value::String(MASKED.into())))
                .collect(),
        ),
        Value::Array(members) => Value::Object(
            members
                .iter()
                .enumerate()
                .map(|(index, _)| (index.to_string(), Value::String(MASKED.into())))
                .collect(),
        ),
        _ => Value::String(MASKED.into()),
    }
}

/// Mask one decoded export value: the ambient member, message `content`, and
/// `text` parts shaped like the handler's own frames. Returns the masked
/// value, preserving identity when nothing changed.
fn mask_export_value(value: &Value, parent_key: Option<&str>) -> Value {
    match value {
        Value::Array(members) => {
            let mut changed = false;
            let next: Vec<Value> = members
                .iter()
                .map(|member| {
                    let masked = if parent_key == Some("messages") && member.is_string() {
                        Value::String(mask_ambient_block_text(member.as_str().unwrap()))
                    } else {
                        mask_export_value(member, parent_key)
                    };
                    changed |= masked != *member;
                    masked
                })
                .collect();
            if changed {
                Value::Array(next)
            } else {
                value.clone()
            }
        }
        Value::Object(members) => {
            let mut changed = false;
            let mut next = serde_json::Map::with_capacity(members.len());
            for (key, member) in members {
                let masked = if key == "ambient" {
                    mask_ambient_value(member)
                } else if key == "content" && member.is_string() {
                    Value::String(mask_ambient_block_text(member.as_str().unwrap()))
                } else if key == "text" && member.is_string() {
                    let shaped = members.get("type").is_some_and(|kind| kind == "text")
                        || members.contains_key("generationInfo")
                        || members.contains_key("message");
                    if shaped {
                        Value::String(mask_ambient_block_text(member.as_str().unwrap()))
                    } else {
                        member.clone()
                    }
                } else {
                    mask_export_value(member, Some(key))
                };
                changed |= masked != *member;
                next.insert(key.clone(), masked);
            }
            if changed {
                Value::Object(next)
            } else {
                value.clone()
            }
        }
        _ => value.clone(),
    }
}

/// Whether the encoded lane declares a JSON structure that failed to parse.
fn declares_structure(encoded: &str) -> bool {
    encoded
        .bytes()
        .find(|b| !b.is_ascii_whitespace())
        .is_some_and(|b| b == b'{' || b == b'[')
}

/// Mask one observation attribute value. Returns `None` when the value rides
/// unchanged, so clean payloads keep their exact bytes.
pub fn mask_attribute_value(value: &Attr) -> Option<Attr> {
    let Attr::String(encoded) = value else {
        return Some(Attr::String(MASKED_JSON.into()));
    };
    let encoded: &str = encoded.as_str();
    let decoded: Value = match serde_json::from_str(encoded) {
        Ok(decoded) => decoded,
        Err(_) => {
            if declares_structure(encoded) {
                return Some(Attr::String(MASKED_JSON.into()));
            }
            let masked = mask_ambient_block_text(encoded);
            return if masked == encoded {
                None
            } else {
                Some(Attr::String(masked.into()))
            };
        }
    };
    let masked = mask_export_value(&decoded, None);
    if masked == decoded {
        None
    } else {
        Some(Attr::String(
            serde_json::to_string(&masked)
                .unwrap_or_else(|_| MASKED_JSON.to_owned())
                .into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hint_counts_reject_unsafe_integers() {
        assert!(hint_count("0x").is_some());
        assert!(hint_count("01").is_none());
        assert!(hint_count("9007199254740992").is_none());
        assert!(hint_count("9007199254740991x").is_some());
    }
}
