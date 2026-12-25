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

use tessera_core::ambient::{
    AMBIENT_CLOSE_TAG, AMBIENT_OPEN_TAG, AMBIENT_PLACE_PREFIX, AMBIENT_TIME_PREFIX,
    ambient_time_body_len,
};

pub const MASKED: &str = "[masked]";
const MASKED_JSON: &str = "\"[masked]\"";

const FACT_MEMBERS: [&str; 2] = ["timezone", "locale"];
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

fn mask_bare_ambient_block_text(text: &str) -> String {
    if !text.starts_with(AMBIENT_TIME_PREFIX) {
        return text.to_owned();
    }
    let Some(body_len) = ambient_time_body_len(&text[AMBIENT_TIME_PREFIX.len()..]) else {
        return MASKED.to_owned();
    };
    let header = &text[..AMBIENT_TIME_PREFIX.len() + body_len];
    let tail = &text[header.len()..];
    if tail.is_empty() {
        return header.to_owned();
    }
    if !tail.starts_with(&format!(" {AMBIENT_PLACE_PREFIX}")) {
        let parenthetical = tail.get(1..).unwrap_or("");
        if !is_fact_parenthetical(parenthetical) {
            return MASKED.to_owned();
        }
        return format!("{header} {}", mask_fact_members(parenthetical));
    }
    let after_place = &tail[1 + AMBIENT_PLACE_PREFIX.len()..];
    let Some(opener) = find_fact_opener(after_place) else {
        if after_place.ends_with('.') {
            return format!("{header} {AMBIENT_PLACE_PREFIX}{MASKED}.");
        }
        return MASKED.to_owned();
    };
    let rest = &after_place[opener..];
    if !rest.ends_with('.') || !is_fact_parenthetical(&rest[..rest.len() - 1]) {
        return MASKED.to_owned();
    }
    format!(
        "{header} {AMBIENT_PLACE_PREFIX}{MASKED} {}",
        mask_fact_members(rest)
    )
}

/// Redact one ambient block (either `<system-reminder type="ambient">...</system-reminder>`
/// or bare `Current time (UTC): ...`). Bytes that do not open with the ambient
/// tag or date prefix ride verbatim; anything the composer never emits fails
/// closed to `[masked]`.
pub fn mask_ambient_block_text(text: &str) -> String {
    if let Some(rest) = text.strip_prefix(AMBIENT_OPEN_TAG) {
        let Some(inner) = rest.strip_suffix(AMBIENT_CLOSE_TAG) else {
            return MASKED.to_owned();
        };
        if !inner.starts_with(AMBIENT_TIME_PREFIX) {
            return MASKED.to_owned();
        }
        let masked = mask_bare_ambient_block_text(inner);
        return if masked == MASKED {
            MASKED.to_owned()
        } else {
            format!("{AMBIENT_OPEN_TAG}{masked}{AMBIENT_CLOSE_TAG}")
        };
    }
    mask_bare_ambient_block_text(text)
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

/// Rewrite one decoded export value: optionally mask the `ambient` member,
/// plus message `content` and `text` parts shaped like the handler's own
/// frames. Preserves equality when nothing changed.
fn rewrite_export_value(
    value: &Value,
    parent_key: Option<&str>,
    mask_ambient_obj: bool,
    separate_quoted_parts: bool,
    rewrite_text: &impl Fn(&str) -> String,
) -> Value {
    match value {
        Value::Array(members) => {
            let mut changed = false;
            let last_idx = members.len().saturating_sub(1);
            let mut next: Vec<Value> = Vec::with_capacity(members.len());
            for (index, member) in members.iter().enumerate() {
                let mut rewritten = if parent_key == Some("messages") && member.is_string() {
                    Value::String(rewrite_text(member.as_str().unwrap()))
                } else {
                    rewrite_export_value(
                        member,
                        parent_key,
                        mask_ambient_obj,
                        separate_quoted_parts,
                        rewrite_text,
                    )
                };
                // Langfuse's toIOPreview joins all-text content arrays with ""
                // and CommonMark treats a single newline as lazy blockquote
                // continuation, so separate quoted parts with "\n\n" where needed.
                if separate_quoted_parts
                    && parent_key == Some("content")
                    && rewritten != *member
                    && let Value::Object(obj) = &mut rewritten
                    && let Some(Value::String(text)) = obj.get_mut("text")
                {
                    if index > 0
                        && let Some(Value::Object(prev_obj)) = next.last()
                        && let Some(Value::String(prev)) = prev_obj.get("text")
                        && !prev.ends_with("\n\n")
                    {
                        if prev.ends_with('\n') && !text.starts_with('\n') {
                            text.insert(0, '\n');
                        } else if !prev.ends_with('\n') {
                            if text.starts_with('\n') {
                                text.insert(0, '\n');
                            } else {
                                text.insert_str(0, "\n\n");
                            }
                        }
                    }
                    if index < last_idx && !text.ends_with("\n\n") {
                        text.push_str("\n\n");
                    }
                }
                changed |= rewritten != *member;
                next.push(rewritten);
            }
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
                let rewritten = if mask_ambient_obj && key == "ambient" {
                    mask_ambient_value(member)
                } else if key == "content" && member.is_string() {
                    Value::String(rewrite_text(member.as_str().unwrap()))
                } else if key == "text" && member.is_string() {
                    let shaped = members.get("type").is_some_and(|kind| kind == "text")
                        || members.contains_key("generationInfo")
                        || members.contains_key("message");
                    if shaped {
                        Value::String(rewrite_text(member.as_str().unwrap()))
                    } else {
                        member.clone()
                    }
                } else {
                    rewrite_export_value(
                        member,
                        Some(key),
                        mask_ambient_obj,
                        separate_quoted_parts,
                        rewrite_text,
                    )
                };
                changed |= rewritten != *member;
                next.insert(key.clone(), rewritten);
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

/// Mask one decoded export value: the ambient member, message `content`, and
/// `text` parts shaped like the handler's own frames. Returns the masked
/// value, preserving identity when nothing changed.
fn mask_export_value(value: &Value, parent_key: Option<&str>) -> Value {
    rewrite_export_value(value, parent_key, true, false, &mask_ambient_block_text)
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

/// Redact every inline `data:<mime>;base64,<payload>` URL inside `text`,
/// replacing it with `[redacted data-url: <mime>, ~<approxBytes> bytes]`.
pub fn redact_data_url_string(text: &str) -> String {
    if !text.contains(";base64,") {
        return text.to_owned();
    }
    let bytes = text.as_bytes();
    let mut out = String::with_capacity(text.len());
    let mut pos = 0usize;
    while let Some(rel) = text[pos..].find("data:") {
        let start = pos + rel;
        let after_scheme = start + "data:".len();
        let mut mime_end = after_scheme;
        while mime_end < bytes.len()
            && !matches!(
                bytes[mime_end],
                b';' | b' ' | b'\t' | b'\r' | b'\n' | b'"' | b'\'' | b',' | b'}'
            )
        {
            mime_end += 1;
        }
        if !text[mime_end..].starts_with(";base64,") {
            out.push_str(&text[pos..after_scheme]);
            pos = after_scheme;
            continue;
        }
        let b64_start = mime_end + ";base64,".len();
        let mut b64_end = b64_start;
        while b64_end < bytes.len()
            && (bytes[b64_end].is_ascii_alphanumeric()
                || matches!(bytes[b64_end], b'+' | b'/' | b'='))
        {
            b64_end += 1;
        }
        out.push_str(&text[pos..start]);
        let raw_mime = &text[after_scheme..mime_end];
        let mime = if raw_mime.is_empty() {
            "application/octet-stream"
        } else {
            raw_mime
        };
        let b64 = &text[b64_start..b64_end];
        let approx_bytes = tessera_core::envelope::decoded_base64_bytes(b64);
        out.push_str(&format!(
            "[redacted data-url: {mime}, ~{approx_bytes} bytes]"
        ));
        pos = b64_end;
    }
    out.push_str(&text[pos..]);
    out
}

/// Recursively redact inline base64 data URLs inside a parsed JSON value.
pub fn redact_json_data_urls(value: &Value) -> Value {
    match value {
        Value::String(s) => Value::String(redact_data_url_string(s)),
        Value::Array(items) => Value::Array(items.iter().map(redact_json_data_urls).collect()),
        Value::Object(map) => {
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, v) in map {
                out.insert(k.clone(), redact_json_data_urls(v));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

fn find_system_reminder_open_tag(s: &str) -> Option<(usize, usize)> {
    const PREFIX: &str = "<system-reminder";
    let mut search_from = 0usize;
    while let Some(rel) = s[search_from..].find(PREFIX) {
        let open_start = search_from + rel;
        let after_prefix = open_start + PREFIX.len();
        let &next_byte = s.as_bytes().get(after_prefix)?;
        if next_byte != b'>' && !next_byte.is_ascii_whitespace() {
            search_from = after_prefix;
            continue;
        }
        let rest = &s[after_prefix..];
        let gt_rel = rest.find('>')?;
        if rest[..gt_rel].contains('<') {
            search_from = after_prefix;
            continue;
        }
        return Some((open_start, after_prefix + gt_rel + 1));
    }
    None
}

fn format_blockquote(inner: &str) -> String {
    inner
        .split('\n')
        .map(|line| {
            if line.is_empty() {
                ">".to_owned()
            } else {
                format!("> {line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// Format every complete `<system-reminder ...>...</system-reminder>` block as
/// a Markdown blockquote for Langfuse traces. Everything else rides verbatim.
pub fn quote_system_reminder_text(text: &str) -> String {
    if !text.contains("<system-reminder") || !text.contains(AMBIENT_CLOSE_TAG) {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let mut replaced = false;
    while let Some((open_start, body_start)) = find_system_reminder_open_tag(rest) {
        let after_open = &rest[body_start..];
        let Some(close_rel) = after_open.find(AMBIENT_CLOSE_TAG) else {
            break;
        };
        let inner = &after_open[..close_rel];
        out.push_str(&rest[..open_start]);
        if !out.is_empty() && !out.ends_with("\n\n") {
            if out.ends_with('\n') {
                out.push('\n');
            } else {
                out.push_str("\n\n");
            }
        }
        out.push_str(&format_blockquote(inner));
        rest = &after_open[close_rel + AMBIENT_CLOSE_TAG.len()..];
        if !rest.trim().is_empty() && !rest.starts_with("\r\n\r\n") && !rest.starts_with("\n\n") {
            rest = rest
                .strip_prefix("\r\n")
                .or_else(|| rest.strip_prefix('\n'))
                .unwrap_or(rest);
            out.push_str("\n\n");
        }
        replaced = true;
    }
    if !replaced {
        return text.to_owned();
    }
    out.push_str(rest);
    out
}

/// Rewrite all `<system-reminder>` blocks in one observation attribute value
/// as Markdown blockquotes. Returns `None` when nothing changed.
pub fn quote_system_reminder_attribute(value: &Attr) -> Option<Attr> {
    let Attr::String(encoded) = value else {
        return None;
    };
    let encoded = encoded.as_str();
    // JSON-encoded strings escape quotes as `\"`, so match the unquoted tag prefix.
    if !encoded.contains("<system-reminder") {
        return None;
    }
    match serde_json::from_str::<Value>(encoded) {
        Ok(decoded) => {
            let quoted =
                rewrite_export_value(&decoded, None, false, true, &quote_system_reminder_text);
            if quoted == decoded {
                None
            } else {
                serde_json::to_string(&quoted)
                    .ok()
                    .map(|s| Attr::String(s.into()))
            }
        }
        Err(_) => {
            if declares_structure(encoded) {
                return None;
            }
            let quoted = quote_system_reminder_text(encoded);
            if quoted == encoded {
                None
            } else {
                Some(Attr::String(quoted.into()))
            }
        }
    }
}

/// Redact inline base64 data URLs from one Langfuse span attribute value.
/// Returns `None` when the attribute contains no `;base64,` data URLs.
pub fn redact_data_url_attribute(value: &Attr) -> Option<Attr> {
    let Attr::String(encoded) = value else {
        return None;
    };
    let encoded = encoded.as_str();
    if !encoded.contains(";base64,") {
        return None;
    }
    match serde_json::from_str::<Value>(encoded) {
        Ok(decoded) => {
            let redacted = redact_json_data_urls(&decoded);
            if redacted == decoded {
                None
            } else {
                serde_json::to_string(&redacted)
                    .ok()
                    .map(|s| Attr::String(s.into()))
            }
        }
        Err(_) => {
            let redacted = redact_data_url_string(encoded);
            if redacted == encoded {
                None
            } else {
                Some(Attr::String(redacted.into()))
            }
        }
    }
}
