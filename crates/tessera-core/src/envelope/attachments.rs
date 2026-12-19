//! Native Envelope attachments (JPEG/PNG/GIF/WebP, PDF, UTF-8 text).
//!
//! Source parity: `messaging/envelope/attachments.ts` — canonical RFC 4648
//! base64 validation, magic-byte sniffing for binary formats, NUL-free UTF-8
//! decoding for text formats, per-item and total raw-byte bounds, and history
//! stub formatting for durable stores and postprocess jobs.

use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::schema::{Issue, Seg};

pub const ATTACHMENT_MAX_COUNT: usize = 10;
pub const ATTACHMENT_FILENAME_MAX_CHARS: usize = 255;
pub const ATTACHMENT_MAX_RAW_BYTES: usize = 10 * 1024 * 1024;
pub const ATTACHMENT_MAX_TOTAL_RAW_BYTES: usize = 11 * 1024 * 1024;
pub const ATTACHMENT_TEXT_MAX_RAW_BYTES: usize = 256 * 1024;

pub const SUPPORTED_IMAGE_MIME_TYPES: [&str; 4] =
    ["image/jpeg", "image/png", "image/gif", "image/webp"];

pub const SUPPORTED_PDF_MIME_TYPE: &str = "application/pdf";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AttachmentKind {
    Image,
    Pdf,
    Text,
    Unsupported,
}

const TEXT_MIME_EXACT: [&str; 15] = [
    "image/svg+xml",
    "application/json",
    "application/x-ndjson",
    "application/ndjson",
    "application/jsonl",
    "application/xml",
    "application/yaml",
    "application/x-yaml",
    "application/toml",
    "application/sql",
    "application/javascript",
    "application/ecmascript",
    "application/typescript",
    "application/graphql",
    "application/x-www-form-urlencoded",
];

const TWO_PAD_ALLOWED: &[u8] = b"AQgw";
const ONE_PAD_ALLOWED: &[u8] = b"AEIMQUYcgkosw048";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnvelopeAttachment {
    pub filename: String,
    pub content_type: String,
    pub data: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AttachmentSummary {
    pub filename: String,
    pub content_type: String,
    pub size_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClassifiedAttachment<'a> {
    Image {
        attachment: &'a EnvelopeAttachment,
        content_type: &'static str,
        size_bytes: usize,
    },
    Pdf {
        attachment: &'a EnvelopeAttachment,
        size_bytes: usize,
    },
    Text {
        attachment: &'a EnvelopeAttachment,
        text: String,
        size_bytes: usize,
    },
}

fn is_mime_token_lead(byte: u8) -> bool {
    byte.is_ascii_lowercase() || byte.is_ascii_digit()
}

fn is_mime_token_tail(byte: u8) -> bool {
    byte.is_ascii_lowercase()
        || byte.is_ascii_digit()
        || matches!(
            byte,
            b'!' | b'#' | b'$' | b'&' | b'^' | b'_' | b'.' | b'+' | b'-'
        )
}

fn valid_mime_segment(seg: &str) -> bool {
    let mut bytes = seg.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    is_mime_token_lead(first) && bytes.all(is_mime_token_tail)
}

/// Bare lowercase `type/subtype` without parameters or whitespace.
pub fn is_bare_lowercase_mime(value: &str) -> bool {
    let Some((ty, sub)) = value.split_once('/') else {
        return false;
    };
    !sub.contains('/') && valid_mime_segment(ty) && valid_mime_segment(sub)
}

fn has_control_chars(value: &str) -> bool {
    value.chars().any(|c| {
        let code = c as u32;
        code < 0x20 || code == 0x7f
    })
}

/// Canonical RFC 4648 padded base64 with zeroed unused trailing bits.
pub fn is_canonical_base64(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() < 4 || !bytes.len().is_multiple_of(4) {
        return false;
    }
    let pad = if bytes.ends_with(b"==") {
        2
    } else if bytes.ends_with(b"=") {
        1
    } else {
        0
    };
    let body = &bytes[..bytes.len() - pad];
    if body.is_empty()
        || !body
            .iter()
            .all(|&b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/')
    {
        return false;
    }
    match pad {
        2 => body
            .last()
            .is_some_and(|last| TWO_PAD_ALLOWED.contains(last)),
        1 => body
            .last()
            .is_some_and(|last| ONE_PAD_ALLOWED.contains(last)),
        _ => true,
    }
}

pub fn decoded_base64_bytes(canonical_base64: &str) -> usize {
    if canonical_base64.is_empty() {
        return 0;
    }
    let padding = if canonical_base64.ends_with("==") {
        2
    } else if canonical_base64.ends_with('=') {
        1
    } else {
        0
    };
    ((canonical_base64.len() * 3) / 4).saturating_sub(padding)
}

pub fn format_byte_size(bytes: usize) -> String {
    if bytes < 1_024 {
        return format!("{bytes} B");
    }
    if bytes < 1_048_576 {
        return format!("{:.1} KiB", bytes as f64 / 1_024.0);
    }
    format!("{:.2} MiB", bytes as f64 / 1_048_576.0)
}

pub fn is_text_mime_type(content_type: &str) -> bool {
    if !is_bare_lowercase_mime(content_type) {
        return false;
    }
    content_type.starts_with("text/")
        || TEXT_MIME_EXACT.contains(&content_type)
        || content_type.ends_with("+json")
        || content_type.ends_with("+xml")
        || content_type.ends_with("+yaml")
}

pub fn classify_attachment_mime(content_type: &str) -> AttachmentKind {
    if !is_bare_lowercase_mime(content_type) {
        return AttachmentKind::Unsupported;
    }
    if SUPPORTED_IMAGE_MIME_TYPES.contains(&content_type) {
        return AttachmentKind::Image;
    }
    if content_type == SUPPORTED_PDF_MIME_TYPE {
        return AttachmentKind::Pdf;
    }
    if is_text_mime_type(content_type) {
        AttachmentKind::Text
    } else {
        AttachmentKind::Unsupported
    }
}

pub fn sniff_magic_mime(prefix_bytes: &[u8]) -> Option<&'static str> {
    if prefix_bytes.starts_with(&[0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]) {
        return Some("image/png");
    }
    if prefix_bytes.starts_with(&[0xff, 0xd8, 0xff]) {
        return Some("image/jpeg");
    }
    if prefix_bytes.starts_with(b"GIF87a") || prefix_bytes.starts_with(b"GIF89a") {
        return Some("image/gif");
    }
    if prefix_bytes.len() >= 12
        && prefix_bytes.starts_with(b"RIFF")
        && &prefix_bytes[8..12] == b"WEBP"
    {
        return Some("image/webp");
    }
    if prefix_bytes.starts_with(b"%PDF-") {
        return Some("application/pdf");
    }
    None
}

pub fn decode_utf8_attachment(canonical_base64: &str) -> Result<String, String> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(canonical_base64)
        .map_err(|_| "invalid base64 data".to_owned())?;
    if bytes.contains(&0) {
        return Err("text attachment contains NUL byte".to_owned());
    }
    String::from_utf8(bytes).map_err(|_| "text attachment must be valid UTF-8".to_owned())
}

pub fn classify_attachment(
    attachment: &EnvelopeAttachment,
) -> Result<ClassifiedAttachment<'_>, String> {
    if !is_canonical_base64(&attachment.data) {
        return Err(format!(
            "attachment \"{}\" data is not canonical base64",
            attachment.filename
        ));
    }
    let kind = classify_attachment_mime(&attachment.content_type);
    let size_bytes = decoded_base64_bytes(&attachment.data);
    match kind {
        AttachmentKind::Image => {
            let content_type = SUPPORTED_IMAGE_MIME_TYPES
                .iter()
                .copied()
                .find(|&mime| mime == attachment.content_type)
                .ok_or_else(|| {
                    format!("unsupported image MIME type: {}", attachment.content_type)
                })?;
            Ok(ClassifiedAttachment::Image {
                attachment,
                content_type,
                size_bytes,
            })
        }
        AttachmentKind::Pdf => Ok(ClassifiedAttachment::Pdf {
            attachment,
            size_bytes,
        }),
        AttachmentKind::Text => Ok(ClassifiedAttachment::Text {
            attachment,
            text: decode_utf8_attachment(&attachment.data)?,
            size_bytes,
        }),
        AttachmentKind::Unsupported => Err(format!(
            "unsupported attachment MIME type: {}",
            attachment.content_type
        )),
    }
}

pub fn summarize_attachments(attachments: &[EnvelopeAttachment]) -> Vec<AttachmentSummary> {
    attachments
        .iter()
        .map(|attachment| AttachmentSummary {
            filename: attachment.filename.clone(),
            content_type: attachment.content_type.clone(),
            size_bytes: decoded_base64_bytes(&attachment.data),
        })
        .collect()
}

pub fn format_attachment_history_text(
    message_text: &str,
    attachments: &[EnvelopeAttachment],
) -> String {
    if attachments.is_empty() {
        return message_text.to_owned();
    }
    let stubs: Vec<String> = attachments
        .iter()
        .map(|attachment| {
            format!(
                "[attached file: {} ({}, {})]",
                attachment.filename,
                attachment.content_type,
                format_byte_size(decoded_base64_bytes(&attachment.data))
            )
        })
        .collect();
    let trimmed = message_text.trim();
    if trimmed.is_empty() {
        stubs.join("\n")
    } else {
        let mut lines = Vec::with_capacity(stubs.len() + 1);
        lines.push(trimmed.to_owned());
        lines.extend(stubs);
        lines.join("\n")
    }
}

fn validate_attachment_item(item: &Value, index: usize) -> Result<usize, Issue> {
    let base = |field: &str| vec![Seg::Index(index), Seg::Key(field.into())];
    let Some(map) = item.as_object() else {
        return Err(Issue::custom(vec![Seg::Index(index)], "expected object"));
    };

    validate_filename(map, &base)?;
    let content_type = validate_content_type(map, &base)?;
    let data = validate_data_presence(map, &base)?;

    for key in map.keys() {
        if !matches!(key.as_str(), "filename" | "contentType" | "data") {
            return Err(Issue::custom(
                vec![Seg::Index(index)],
                format!("Unrecognized key: \"{key}\""),
            ));
        }
    }

    let kind = classify_attachment_mime(content_type);
    if kind == AttachmentKind::Unsupported {
        return Err(Issue::custom(
            base("contentType"),
            format!("unsupported attachment MIME type: {content_type}"),
        ));
    }
    if !is_canonical_base64(data) {
        return Err(Issue::custom(
            base("data"),
            "data must be canonical RFC 4648 padded base64",
        ));
    }
    let raw_bytes = decoded_base64_bytes(data);
    match kind {
        AttachmentKind::Text => {
            if raw_bytes > ATTACHMENT_TEXT_MAX_RAW_BYTES {
                return Err(Issue::custom(
                    base("data"),
                    format!(
                        "text attachment exceeds {ATTACHMENT_TEXT_MAX_RAW_BYTES} decoded bytes"
                    ),
                ));
            }
            if decode_utf8_attachment(data).is_err() {
                return Err(Issue::custom(
                    base("data"),
                    "text attachment must be valid UTF-8 without NUL bytes",
                ));
            }
        }
        AttachmentKind::Image | AttachmentKind::Pdf => {
            if raw_bytes > ATTACHMENT_MAX_RAW_BYTES {
                return Err(Issue::custom(
                    base("data"),
                    format!("attachment exceeds {ATTACHMENT_MAX_RAW_BYTES} decoded bytes"),
                ));
            }
            let prefix_len = data.len().min(16);
            let prefix = base64::engine::general_purpose::STANDARD
                .decode(&data[..prefix_len])
                .unwrap_or_default();
            if sniff_magic_mime(&prefix) != Some(content_type) {
                return Err(Issue::custom(
                    base("data"),
                    format!("attachment bytes do not match declared contentType {content_type}"),
                ));
            }
        }
        AttachmentKind::Unsupported => unreachable!("checked above"),
    }
    Ok(raw_bytes)
}

fn validate_filename(
    map: &Map<String, Value>,
    base: &dyn Fn(&str) -> Vec<Seg>,
) -> Result<(), Issue> {
    let Some(filename) = map.get("filename").and_then(Value::as_str) else {
        return Err(Issue::custom(base("filename"), "expected string"));
    };
    if filename.is_empty() {
        return Err(Issue::custom(
            base("filename"),
            "filename must not be empty",
        ));
    }
    if filename.chars().count() > ATTACHMENT_FILENAME_MAX_CHARS {
        return Err(Issue::custom(
            base("filename"),
            format!("filename must be at most {ATTACHMENT_FILENAME_MAX_CHARS} characters"),
        ));
    }
    if filename.trim().is_empty() {
        return Err(Issue::custom(
            base("filename"),
            "filename must not be whitespace-only",
        ));
    }
    if has_control_chars(filename) {
        return Err(Issue::custom(
            base("filename"),
            "filename must not contain control characters",
        ));
    }
    Ok(())
}

fn validate_content_type<'a>(
    map: &'a Map<String, Value>,
    base: &dyn Fn(&str) -> Vec<Seg>,
) -> Result<&'a str, Issue> {
    let Some(content_type) = map.get("contentType").and_then(Value::as_str) else {
        return Err(Issue::custom(base("contentType"), "expected string"));
    };
    if !is_bare_lowercase_mime(content_type) {
        return Err(Issue::custom(
            base("contentType"),
            "contentType must be a bare lowercase MIME type without parameters",
        ));
    }
    Ok(content_type)
}

fn validate_data_presence<'a>(
    map: &'a Map<String, Value>,
    base: &dyn Fn(&str) -> Vec<Seg>,
) -> Result<&'a str, Issue> {
    let Some(data) = map.get("data").and_then(Value::as_str) else {
        return Err(Issue::custom(base("data"), "expected string"));
    };
    if data.is_empty() {
        return Err(Issue::custom(base("data"), "data must not be empty"));
    }
    Ok(data)
}

/// Schema preprocessor validating `Envelope.attachments`.
pub(crate) fn validate_attachments_pre(value: Option<&Value>) -> Vec<Issue> {
    let Some(value) = value else {
        return Vec::new();
    };
    let Some(items) = value.as_array() else {
        return vec![Issue::custom(Vec::new(), "expected array")];
    };
    if items.is_empty() {
        return vec![Issue::custom(
            Vec::new(),
            "attachments must contain at least 1 item when present",
        )];
    }
    if items.len() > ATTACHMENT_MAX_COUNT {
        return vec![Issue::custom(
            Vec::new(),
            format!("attachments may contain at most {ATTACHMENT_MAX_COUNT} items"),
        )];
    }
    let mut total_raw_bytes: usize = 0;
    for (index, item) in items.iter().enumerate() {
        match validate_attachment_item(item, index) {
            Ok(raw) => total_raw_bytes = total_raw_bytes.saturating_add(raw),
            Err(issue) => return vec![issue],
        }
    }
    if total_raw_bytes > ATTACHMENT_MAX_TOTAL_RAW_BYTES {
        return vec![Issue::custom(
            Vec::new(),
            format!("total decoded attachment size exceeds {ATTACHMENT_MAX_TOTAL_RAW_BYTES} bytes"),
        )];
    }
    Vec::new()
}

/// Parses an already-validated `attachments` JSON array into typed entries.
pub(crate) fn parse_validated_attachments(value: &Value) -> Option<Vec<EnvelopeAttachment>> {
    let items = value.as_array()?;
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let filename = item.get("filename")?.as_str()?.to_owned();
        let content_type = item.get("contentType")?.as_str()?.to_owned();
        let data = item.get("data")?.as_str()?.to_owned();
        out.push(EnvelopeAttachment {
            filename,
            content_type,
            data,
        });
    }
    Some(out)
}
