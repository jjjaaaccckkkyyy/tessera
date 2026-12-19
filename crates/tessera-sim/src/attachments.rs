//! Local file attachment loading, staging tray, `/file` command parser, and
//! envelope payload fit checks for `tessera simulate`.
//!
//! Source parity: `devtools/simulate/attachments.ts` — POSIX word scanning for
//! interactive paths (quotes, backslash escapes, `~/`, `file://`), magic-byte
//! and extension MIME inference, raw/wire tray ceilings, and pre-push payload
//! fit checks against `SQS_INLINE_BYTES` and `CLAIM_CHECK_MAX_BODY_BYTES`.

use std::path::{Path, PathBuf};

use base64::Engine as _;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use tessera_core::envelope::{
    ATTACHMENT_FILENAME_MAX_CHARS, ATTACHMENT_MAX_COUNT, ATTACHMENT_MAX_RAW_BYTES,
    ATTACHMENT_MAX_TOTAL_RAW_BYTES, ATTACHMENT_TEXT_MAX_RAW_BYTES, AttachmentKind,
    EnvelopeAttachment, classify_attachment_mime, decode_utf8_attachment,
    format_attachment_history_text, format_byte_size, sniff_magic_mime,
};
use tessera_queue::claim_check::{CLAIM_CHECK_MAX_BODY_BYTES, SQS_INLINE_BYTES};

pub const ATTACHMENT_ENVELOPE_HEADROOM_BYTES: usize = 65_536;
pub const MAX_ATTACHMENT_TOTAL_WIRE_BYTES: usize =
    CLAIM_CHECK_MAX_BODY_BYTES - ATTACHMENT_ENVELOPE_HEADROOM_BYTES;
pub const MAX_ATTACHMENT_TOTAL_RAW_BYTES: usize =
    if ATTACHMENT_MAX_TOTAL_RAW_BYTES < (MAX_ATTACHMENT_TOTAL_WIRE_BYTES * 3) / 4 {
        ATTACHMENT_MAX_TOTAL_RAW_BYTES
    } else {
        (MAX_ATTACHMENT_TOTAL_WIRE_BYTES * 3) / 4
    };

pub const FILE_COMMAND_USAGE: &str = "\
file attachment commands:
  /file                 list staged files
  /file <path...>       stage one or more local files (supports quotes, \\ escapes, ~/, file://)
  /file add <path...>   stage files even when a name matches a subcommand
  /file rm <#|name>     remove a staged file by 1-based number, filename, or path
  /file clear           clear all staged files
  /file send [text]     send staged files immediately (with optional companion message)
  /file help            show this help";

const UTF8_PROBE_BYTES: usize = 8_192;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AttachedFile {
    pub canonical_path: PathBuf,
    pub filename: String,
    pub content_type: String,
    pub size_bytes: usize,
    pub checksum_sha256: String,
    pub content_base64: String,
    pub wire_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedAttachmentSummary {
    pub index: usize,
    pub filename: String,
    pub content_type: String,
    pub size_bytes: usize,
    pub wire_bytes: usize,
    pub checksum_sha256: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StagedTrayView {
    pub files: Vec<StagedAttachmentSummary>,
    pub total_raw_bytes: usize,
    pub total_wire_bytes: usize,
    pub requires_claim_check: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AttachmentTray {
    pub files: Vec<AttachedFile>,
    pub total_raw_bytes: usize,
    pub total_wire_bytes: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComposedTurn {
    pub message_text: String,
    pub attachments: Vec<EnvelopeAttachment>,
    pub display_text: String,
    pub context_text: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TrayStageAction {
    Added,
    Replaced,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrayStageOk {
    pub tray: AttachmentTray,
    pub action: TrayStageAction,
    pub summary: StagedAttachmentSummary,
    pub requires_claim_check: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrayRemoveOk {
    pub tray: AttachmentTray,
    pub removed: StagedAttachmentSummary,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EnvelopeFitResult {
    Ok {
        envelope_bytes: usize,
        requires_claim_check: bool,
    },
    Oversize {
        envelope_bytes: usize,
        reason: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FileCommand {
    List,
    Add(Vec<String>),
    Remove(String),
    Clear,
    Send(Option<String>),
    Help,
    Invalid(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileTrayCommandResult {
    pub tray: AttachmentTray,
    pub notice: String,
    pub changed: bool,
}

fn extension_mime(ext: &str) -> Option<&'static str> {
    match ext {
        "txt" | "log" => Some("text/plain"),
        "md" | "markdown" => Some("text/markdown"),
        "csv" => Some("text/csv"),
        "tsv" => Some("text/tab-separated-values"),
        "json" => Some("application/json"),
        "jsonl" => Some("application/x-ndjson"),
        "xml" => Some("application/xml"),
        "yaml" | "yml" => Some("application/yaml"),
        "toml" => Some("application/toml"),
        "html" | "htm" => Some("text/html"),
        "css" => Some("text/css"),
        "js" | "mjs" | "cjs" | "jsx" => Some("text/javascript"),
        "ts" | "mts" | "tsx" => Some("text/typescript"),
        "py" => Some("text/x-python"),
        "sh" => Some("text/x-shellscript"),
        "sql" => Some("application/sql"),
        "pdf" => Some("application/pdf"),
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        "avif" => Some("image/avif"),
        "svg" => Some("image/svg+xml"),
        "mp3" => Some("audio/mpeg"),
        "wav" => Some("audio/wav"),
        "ogg" => Some("audio/ogg"),
        "mp4" => Some("video/mp4"),
        "webm" => Some("video/webm"),
        "zip" => Some("application/zip"),
        "gz" => Some("application/gzip"),
        "tar" => Some("application/x-tar"),
        "docx" => Some("application/vnd.openxmlformats-officedocument.wordprocessingml.document"),
        "xlsx" => Some("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"),
        "pptx" => Some("application/vnd.openxmlformats-officedocument.presentationml.presentation"),
        _ => None,
    }
}

pub fn strip_trailing_unescaped_whitespace(value: &str) -> &str {
    let bytes = value.as_bytes();
    let mut end = bytes.len();
    while end > 0 {
        let ch = bytes[end - 1];
        if !matches!(ch, b' ' | b'\t' | b'\r' | b'\n') {
            break;
        }
        if matches!(ch, b' ' | b'\t') {
            let mut slashes = 0usize;
            let mut idx = end - 1;
            while idx > 0 && bytes[idx - 1] == b'\\' {
                slashes += 1;
                idx -= 1;
            }
            if slashes % 2 == 1 {
                break;
            }
        }
        end -= 1;
    }
    &value[..end]
}

fn expand_tilde(value: &str) -> String {
    let home = std::env::var("HOME").unwrap_or_default();
    if home.is_empty() {
        return value.to_owned();
    }
    if value == "~" {
        return home;
    }
    if let Some(rest) = value.strip_prefix("~/") {
        return format!("{home}/{rest}");
    }
    value.to_owned()
}

fn finalize_interactive_word(word: &str, expand_leading_tilde: bool) -> Result<String, String> {
    if word.starts_with("file://") {
        let parsed = url::Url::parse(word).map_err(|_| format!("invalid file:// URL: {word}"))?;
        let path = parsed
            .to_file_path()
            .map_err(|()| format!("invalid file:// URL: {word}"))?;
        let text = path.to_string_lossy().into_owned();
        if text.is_empty() {
            return Err("file URL resolved to an empty path".into());
        }
        return Ok(text);
    }
    let resolved = if expand_leading_tilde {
        expand_tilde(word)
    } else {
        word.to_owned()
    };
    if resolved.is_empty() {
        return Err("file path must not be empty".into());
    }
    Ok(resolved)
}

fn scan_interactive_words(raw: &str, split_whitespace: bool) -> Result<Vec<String>, String> {
    if raw.contains('\0') {
        return Err("file path contains a NUL byte".into());
    }
    let chars: Vec<char> = raw.chars().collect();
    let mut words = Vec::new();
    let mut word = String::new();
    let mut quote: Option<char> = None;
    let mut in_word = false;
    let mut expand_leading_tilde = false;

    let mut i = 0usize;
    while i < chars.len() {
        let ch = chars[i];
        match quote {
            None => {
                if split_whitespace && matches!(ch, ' ' | '\t' | '\r' | '\n') {
                    if in_word {
                        words.push(finalize_interactive_word(&word, expand_leading_tilde)?);
                        word.clear();
                        in_word = false;
                        expand_leading_tilde = false;
                    }
                    i += 1;
                    continue;
                }
                if ch == '\'' || ch == '"' {
                    quote = Some(ch);
                    in_word = true;
                    i += 1;
                    continue;
                }
                if ch == '\\' && i + 1 < chars.len() {
                    word.push(chars[i + 1]);
                    in_word = true;
                    i += 2;
                    continue;
                }
                if !in_word && ch == '~' {
                    expand_leading_tilde = true;
                }
                word.push(ch);
                in_word = true;
            }
            Some('\'') => {
                if ch == '\'' {
                    quote = None;
                } else {
                    word.push(ch);
                }
            }
            Some('"') => {
                if ch == '"' {
                    quote = None;
                } else if ch == '\\' && i + 1 < chars.len() {
                    let next = chars[i + 1];
                    if matches!(next, '"' | '\\' | '$' | '`') {
                        word.push(next);
                        i += 2;
                        continue;
                    }
                    word.push(ch);
                } else {
                    word.push(ch);
                }
            }
            Some(_) => unreachable!(),
        }
        i += 1;
    }

    if let Some(open) = quote {
        return Err(format!("unclosed {open} quote in file path"));
    }
    if in_word {
        words.push(finalize_interactive_word(&word, expand_leading_tilde)?);
    }
    Ok(words)
}

pub fn unescape_cli_path(raw: &str) -> Result<String, String> {
    if raw.contains('\0') {
        return Err("file path contains a NUL byte".into());
    }
    let trimmed =
        strip_trailing_unescaped_whitespace(raw.trim_start_matches([' ', '\t', '\r', '\n']));
    if trimmed.is_empty() {
        return Err("file path must not be empty".into());
    }
    let words = scan_interactive_words(trimmed, false)?;
    words
        .into_iter()
        .next()
        .ok_or_else(|| "file path must not be empty".into())
}

fn is_likely_utf8_text(bytes: &[u8]) -> bool {
    let probe = &bytes[..bytes.len().min(UTF8_PROBE_BYTES)];
    if probe.contains(&0) {
        return false;
    }
    // Trim up to 3 trailing bytes if the probe sliced mid-codepoint.
    for trim in 0..=3usize {
        if probe.len() < trim {
            break;
        }
        if std::str::from_utf8(&probe[..probe.len() - trim]).is_ok() {
            return true;
        }
    }
    false
}

pub fn infer_bare_mime_type(filename: &str, bytes: &[u8]) -> &'static str {
    if let Some(magic) = sniff_magic_mime(bytes) {
        return magic;
    }
    if let Some(ext) = Path::new(filename)
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        && let Some(mapped) = extension_mime(&ext)
    {
        return mapped;
    }
    if bytes.starts_with(&[0x50, 0x4b, 0x03, 0x04]) {
        return "application/zip";
    }
    if bytes.starts_with(&[0x1f, 0x8b]) {
        return "application/gzip";
    }
    if is_likely_utf8_text(bytes) {
        "text/plain"
    } else {
        "application/octet-stream"
    }
}

fn sanitize_filename(resolved_path: &Path) -> Result<String, String> {
    let base = resolved_path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let cleaned: String = base
        .chars()
        .filter(|&ch| {
            let code = ch as u32;
            code >= 0x20 && code != 0x7f
        })
        .collect();
    let raw = cleaned.trim();
    if raw.is_empty() {
        return Err(format!(
            "could not derive a valid filename from {}",
            resolved_path.display()
        ));
    }
    if raw.chars().count() > ATTACHMENT_FILENAME_MAX_CHARS {
        Ok(raw.chars().take(ATTACHMENT_FILENAME_MAX_CHARS).collect())
    } else {
        Ok(raw.to_owned())
    }
}

fn to_envelope_attachment(file: &AttachedFile) -> EnvelopeAttachment {
    EnvelopeAttachment {
        filename: file.filename.clone(),
        content_type: file.content_type.clone(),
        data: file.content_base64.clone(),
    }
}

fn to_summary(file: &AttachedFile, index: usize) -> StagedAttachmentSummary {
    StagedAttachmentSummary {
        index,
        filename: file.filename.clone(),
        content_type: file.content_type.clone(),
        size_bytes: file.size_bytes,
        wire_bytes: file.wire_bytes,
        checksum_sha256: file.checksum_sha256.clone(),
    }
}

pub fn load_attachment(
    raw_path: &str,
    cwd: Option<&Path>,
    max_raw_bytes: Option<usize>,
) -> Result<AttachedFile, String> {
    if raw_path.contains('\0') {
        return Err("file path contains a NUL byte".into());
    }
    if raw_path.is_empty() {
        return Err("file path must not be empty".into());
    }
    let path = Path::new(raw_path);
    let candidate = if path.is_absolute() {
        path.to_path_buf()
    } else {
        match cwd {
            Some(dir) => dir.join(path),
            None => std::env::current_dir()
                .map_err(|err| format!("cannot resolve cwd: {err}"))?
                .join(path),
        }
    };
    let canonical_path = std::fs::canonicalize(&candidate)
        .map_err(|err| format!("cannot read {}: {err}", candidate.display()))?;
    let meta = std::fs::metadata(&canonical_path)
        .map_err(|err| format!("cannot stat {}: {err}", canonical_path.display()))?;
    if !meta.is_file() {
        return Err(format!("not a regular file: {}", canonical_path.display()));
    }
    let binary_cap = max_raw_bytes.unwrap_or(ATTACHMENT_MAX_RAW_BYTES);
    let stat_len = meta.len() as usize;
    if stat_len == 0 {
        return Err(format!(
            "file is empty (0 bytes): {}",
            canonical_path.display()
        ));
    }
    if stat_len > binary_cap {
        return Err(format!(
            "file is too large ({} exceeds maximum raw attachment size of {}): {}",
            format_byte_size(stat_len),
            format_byte_size(binary_cap),
            canonical_path.display()
        ));
    }
    let bytes = std::fs::read(&canonical_path)
        .map_err(|err| format!("cannot read {}: {err}", canonical_path.display()))?;
    if bytes.is_empty() {
        return Err(format!(
            "file is empty (0 bytes): {}",
            canonical_path.display()
        ));
    }
    if bytes.len() > binary_cap {
        return Err(format!(
            "file is too large ({} exceeds maximum raw attachment size of {}): {}",
            format_byte_size(bytes.len()),
            format_byte_size(binary_cap),
            canonical_path.display()
        ));
    }
    let filename = sanitize_filename(&candidate)?;
    let content_type = infer_bare_mime_type(&filename, &bytes);
    let kind = classify_attachment_mime(content_type);
    if kind == AttachmentKind::Unsupported {
        return Err(format!(
            "unsupported file type {content_type} (supported: JPEG, PNG, GIF, WebP, PDF, and UTF-8 text/code/config files): {}",
            canonical_path.display()
        ));
    }
    let checksum_sha256 = hex::encode(Sha256::digest(&bytes));
    let content_base64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
    match kind {
        AttachmentKind::Text => {
            let text_cap = max_raw_bytes.unwrap_or(ATTACHMENT_TEXT_MAX_RAW_BYTES);
            if bytes.len() > text_cap {
                return Err(format!(
                    "text file is too large ({} exceeds maximum text attachment size of {}): {}",
                    format_byte_size(bytes.len()),
                    format_byte_size(text_cap),
                    canonical_path.display()
                ));
            }
            if decode_utf8_attachment(&content_base64).is_err() {
                return Err(format!(
                    "text file must be valid UTF-8 without NUL bytes: {}",
                    canonical_path.display()
                ));
            }
        }
        AttachmentKind::Image | AttachmentKind::Pdf => {
            if sniff_magic_mime(&bytes) != Some(content_type) {
                return Err(format!(
                    "file contents do not match declared {content_type} format: {}",
                    canonical_path.display()
                ));
            }
        }
        AttachmentKind::Unsupported => unreachable!(),
    }
    let shell_len = serde_json::to_string(&json!({
        "filename": filename,
        "contentType": content_type,
        "data": "",
    }))
    .map(|s| s.len())
    .unwrap_or(0);
    let wire_bytes = shell_len + content_base64.len();
    Ok(AttachedFile {
        canonical_path,
        filename,
        content_type: content_type.to_owned(),
        size_bytes: bytes.len(),
        checksum_sha256,
        content_base64,
        wire_bytes,
    })
}

pub fn stage_loaded_attachment(
    tray: &AttachmentTray,
    file: AttachedFile,
) -> Result<TrayStageOk, String> {
    let existing_index = tray
        .files
        .iter()
        .position(|entry| entry.canonical_path == file.canonical_path);
    if existing_index.is_none() && tray.files.len() >= ATTACHMENT_MAX_COUNT {
        return Err(format!(
            "cannot stage more than {ATTACHMENT_MAX_COUNT} files (maximum {ATTACHMENT_MAX_COUNT} attachments per message)"
        ));
    }
    let previous = existing_index.map(|idx| &tray.files[idx]);
    let next_raw = tray
        .total_raw_bytes
        .saturating_sub(previous.map_or(0, |f| f.size_bytes))
        + file.size_bytes;
    let next_wire = tray
        .total_wire_bytes
        .saturating_sub(previous.map_or(0, |f| f.wire_bytes))
        + file.wire_bytes;
    if next_raw > MAX_ATTACHMENT_TOTAL_RAW_BYTES {
        return Err(format!(
            "adding {} ({} raw) would bring staged attachments to {}, above the {} raw attachment ceiling",
            file.filename,
            format_byte_size(file.size_bytes),
            format_byte_size(next_raw),
            format_byte_size(MAX_ATTACHMENT_TOTAL_RAW_BYTES)
        ));
    }
    if next_wire > MAX_ATTACHMENT_TOTAL_WIRE_BYTES {
        return Err(format!(
            "adding {} ({} wire) would bring staged attachments to {}, above the {} ceiling (16 MiB intake cap minus envelope headroom)",
            file.filename,
            format_byte_size(file.wire_bytes),
            format_byte_size(next_wire),
            format_byte_size(MAX_ATTACHMENT_TOTAL_WIRE_BYTES)
        ));
    }
    let mut next_files = tray.files.clone();
    let (action, index) = match existing_index {
        Some(idx) => {
            next_files[idx] = file.clone();
            (TrayStageAction::Replaced, idx + 1)
        }
        None => {
            next_files.push(file.clone());
            (TrayStageAction::Added, next_files.len())
        }
    };
    let summary = to_summary(&file, index);
    Ok(TrayStageOk {
        tray: AttachmentTray {
            files: next_files,
            total_raw_bytes: next_raw,
            total_wire_bytes: next_wire,
        },
        action,
        summary,
        requires_claim_check: next_wire > SQS_INLINE_BYTES,
    })
}

pub fn restore_attachments(
    current: &AttachmentTray,
    failed_files: &[AttachedFile],
) -> AttachmentTray {
    if failed_files.is_empty() {
        return current.clone();
    }
    let mut tray = AttachmentTray::default();
    for file in failed_files.iter().chain(current.files.iter()) {
        if tray
            .files
            .iter()
            .any(|entry| entry.canonical_path == file.canonical_path)
        {
            continue;
        }
        if let Ok(staged) = stage_loaded_attachment(&tray, file.clone()) {
            tray = staged.tray;
        }
    }
    tray
}

pub fn remove_attachment(tray: &AttachmentTray, target: &str) -> Result<TrayRemoveOk, String> {
    let trimmed = target.trim();
    if trimmed.is_empty() {
        return Err("usage: /file rm <#|filename|path>".into());
    }
    if tray.files.is_empty() {
        return Err("no files staged".into());
    }

    let numeric = trimmed.strip_prefix('#').unwrap_or(trimmed);
    let remove_idx = if !numeric.is_empty()
        && numeric.starts_with(|c: char| ('1'..='9').contains(&c))
        && numeric.bytes().all(|b| b.is_ascii_digit())
    {
        let idx = numeric
            .parse::<usize>()
            .map_err(|_| format!("no staged file matches \"{trimmed}\""))?
            - 1;
        if idx >= tray.files.len() {
            return Err(format!(
                "no staged file #{} ({} staged)",
                idx + 1,
                tray.files.len()
            ));
        }
        idx
    } else {
        let normalized = unescape_cli_path(target).ok();
        let mut path_matches = Vec::new();
        if let Some(norm) = &normalized {
            let resolved = std::env::current_dir()
                .map(|cwd| cwd.join(norm))
                .unwrap_or_else(|_| PathBuf::from(norm));
            let real = std::fs::canonicalize(&resolved).ok();
            for (idx, file) in tray.files.iter().enumerate() {
                if real.as_ref() == Some(&file.canonical_path)
                    || file.canonical_path == resolved
                    || file.canonical_path.to_string_lossy() == norm.as_str()
                {
                    path_matches.push(idx);
                }
            }
        }
        if path_matches.len() == 1 {
            path_matches[0]
        } else {
            let lookup = normalized.as_deref().unwrap_or(trimmed);
            let name_matches: Vec<usize> = tray
                .files
                .iter()
                .enumerate()
                .filter(|(_, file)| file.filename == lookup)
                .map(|(idx, _)| idx)
                .collect();
            match name_matches.len() {
                1 => name_matches[0],
                n if n > 1 => {
                    return Err(format!(
                        "ambiguous filename \"{lookup}\" ({n} matches) — remove by #index or full path"
                    ));
                }
                _ => return Err(format!("no staged file matches \"{trimmed}\"")),
            }
        }
    };

    let mut next_files = tray.files.clone();
    let removed = next_files.remove(remove_idx);
    let next_tray = AttachmentTray {
        total_raw_bytes: tray.total_raw_bytes.saturating_sub(removed.size_bytes),
        total_wire_bytes: tray.total_wire_bytes.saturating_sub(removed.wire_bytes),
        files: next_files,
    };
    Ok(TrayRemoveOk {
        tray: next_tray,
        removed: to_summary(&removed, remove_idx + 1),
    })
}

pub fn clear_attachments(tray: &AttachmentTray) -> (AttachmentTray, usize) {
    if tray.files.is_empty() {
        return (tray.clone(), 0);
    }
    (AttachmentTray::default(), tray.files.len())
}

pub fn tray_view(tray: &AttachmentTray) -> StagedTrayView {
    if tray.files.is_empty() {
        return StagedTrayView::default();
    }
    StagedTrayView {
        files: tray
            .files
            .iter()
            .enumerate()
            .map(|(idx, file)| to_summary(file, idx + 1))
            .collect(),
        total_raw_bytes: tray.total_raw_bytes,
        total_wire_bytes: tray.total_wire_bytes,
        requires_claim_check: tray.total_wire_bytes > SQS_INLINE_BYTES,
    }
}

pub fn format_tray_status(view: &StagedTrayView) -> String {
    if view.files.is_empty() {
        return String::new();
    }
    let count_label = if view.files.len() == 1 {
        "1 file".to_owned()
    } else {
        format!("{} files", view.files.len())
    };
    let names = view
        .files
        .iter()
        .map(|f| format!("[{}] {}", f.index, f.filename))
        .collect::<Vec<_>>()
        .join("  ");
    let note = if view.requires_claim_check {
        " (>1 MiB, needs claim-check)"
    } else {
        ""
    };
    format!(
        "staged ({count_label} · {} raw / {} wire{note}): {names} · type message, /file send, or /file clear",
        format_byte_size(view.total_raw_bytes),
        format_byte_size(view.total_wire_bytes)
    )
}

pub fn format_tray_list(tray: &AttachmentTray) -> String {
    if tray.files.is_empty() {
        return "No files staged. Use /file <path> to attach a local file.".into();
    }
    let count_label = if tray.files.len() == 1 {
        "1 file".to_owned()
    } else {
        format!("{} files", tray.files.len())
    };
    let limit_note = if tray.total_wire_bytes > SQS_INLINE_BYTES {
        "exceeds 1 MiB SQS inline limit; requires S3_CLAIM_CHECK_BUCKET on intake"
    } else {
        "fits 1 MiB SQS inline limit"
    };
    let mut lines = Vec::with_capacity(tray.files.len() + 2);
    lines.push(format!(
        "Staged files ({count_label}, {} raw, {} wire; {limit_note}):",
        format_byte_size(tray.total_raw_bytes),
        format_byte_size(tray.total_wire_bytes)
    ));
    for (idx, file) in tray.files.iter().enumerate() {
        lines.push(format!(
            "  #{} {} ({}, {}, sha256:{})",
            idx + 1,
            file.filename,
            file.content_type,
            format_byte_size(file.size_bytes),
            &file.checksum_sha256[..8.min(file.checksum_sha256.len())]
        ));
    }
    lines.push("Next message attaches all staged files, or run /file send [text].".into());
    lines.join("\n")
}

pub fn parse_cli_attachments(
    raw_files: &[String],
    cwd: Option<&Path>,
) -> Result<Vec<AttachedFile>, String> {
    if raw_files.is_empty() {
        return Ok(Vec::new());
    }
    let mut tray = AttachmentTray::default();
    for spec in raw_files {
        if spec.trim().is_empty() {
            return Err("invalid configuration: --file must be a non-empty file path".into());
        }
        let loaded = load_attachment(spec, cwd, None)
            .map_err(|reason| format!("invalid configuration: --file {reason}"))?;
        let staged = stage_loaded_attachment(&tray, loaded)
            .map_err(|reason| format!("invalid configuration: --file {reason}"))?;
        tray = staged.tray;
    }
    Ok(tray.files)
}

pub fn compose_turn(text: Option<&str>, attachments: &[AttachedFile]) -> ComposedTurn {
    let plain = text.unwrap_or_default();
    if attachments.is_empty() {
        return ComposedTurn {
            message_text: plain.to_owned(),
            attachments: Vec::new(),
            display_text: plain.to_owned(),
            context_text: plain.to_owned(),
        };
    }
    let body = plain.trim();
    let envelope_attachments: Vec<EnvelopeAttachment> =
        attachments.iter().map(to_envelope_attachment).collect();
    let mut display_parts = Vec::with_capacity(attachments.len() + 1);
    if !body.is_empty() {
        display_parts.push(body.to_owned());
    }
    for file in attachments {
        display_parts.push(format!(
            "[file: {} ({}, {})]",
            file.filename,
            file.content_type,
            format_byte_size(file.size_bytes)
        ));
    }
    ComposedTurn {
        message_text: plain.to_owned(),
        context_text: format_attachment_history_text(plain, &envelope_attachments),
        attachments: envelope_attachments,
        display_text: display_parts.join("\n"),
    }
}

pub fn check_envelope_fit(envelope: &Value) -> EnvelopeFitResult {
    let envelope_bytes = serde_json::to_string(envelope)
        .map(|s| s.len())
        .unwrap_or(0);
    if envelope_bytes > CLAIM_CHECK_MAX_BODY_BYTES {
        return EnvelopeFitResult::Oversize {
            envelope_bytes,
            reason: format!(
                "envelope is {}, exceeding the {} maximum intake payload limit",
                format_byte_size(envelope_bytes),
                format_byte_size(CLAIM_CHECK_MAX_BODY_BYTES)
            ),
        };
    }
    EnvelopeFitResult::Ok {
        envelope_bytes,
        requires_claim_check: envelope_bytes > SQS_INLINE_BYTES,
    }
}

fn resolve_path_tokens(
    raw_path_list: &str,
    path_exists: Option<&dyn Fn(&str) -> bool>,
) -> Result<Vec<String>, String> {
    let words = scan_interactive_words(raw_path_list, true)?;
    if words.is_empty() {
        return Err(FILE_COMMAND_USAGE.into());
    }
    if words.len() > 1
        && let Some(exists) = path_exists
        && let Ok(whole) = unescape_cli_path(raw_path_list)
        && exists(&whole)
    {
        return Ok(vec![whole]);
    }
    Ok(words)
}

pub fn parse_file_command(
    raw_args: &str,
    path_exists: Option<&dyn Fn(&str) -> bool>,
) -> FileCommand {
    let trimmed = raw_args.trim();
    if trimmed.is_empty() {
        return FileCommand::List;
    }

    let leading_trimmed = raw_args.trim_start();
    let (verb, rest_raw) = if leading_trimmed.starts_with(['\'', '"']) {
        ("", raw_args)
    } else {
        match leading_trimmed.find(char::is_whitespace) {
            Some(idx) => (&leading_trimmed[..idx], &leading_trimmed[idx..]),
            None => (leading_trimmed, ""),
        }
    };
    let rest_trimmed = rest_raw.trim();

    match verb {
        "list" | "ls" => {
            if rest_trimmed.is_empty() {
                FileCommand::List
            } else {
                FileCommand::Invalid(FILE_COMMAND_USAGE.into())
            }
        }
        "clear" => {
            if rest_trimmed.is_empty() {
                FileCommand::Clear
            } else {
                FileCommand::Invalid(FILE_COMMAND_USAGE.into())
            }
        }
        "help" => {
            if rest_trimmed.is_empty() {
                FileCommand::Help
            } else {
                FileCommand::Invalid(FILE_COMMAND_USAGE.into())
            }
        }
        "rm" | "remove" => {
            if rest_trimmed.is_empty() {
                FileCommand::Invalid("usage: /file rm <#|filename|path>".into())
            } else {
                FileCommand::Remove(rest_raw.to_owned())
            }
        }
        "send" => {
            if rest_trimmed.is_empty() {
                FileCommand::Send(None)
            } else {
                FileCommand::Send(Some(rest_trimmed.to_owned()))
            }
        }
        "add" => {
            if rest_trimmed.is_empty() {
                FileCommand::Invalid("usage: /file add <path> [path...]".into())
            } else {
                match resolve_path_tokens(rest_raw, path_exists) {
                    Ok(paths) => FileCommand::Add(paths),
                    Err(reason) => FileCommand::Invalid(reason),
                }
            }
        }
        _ => match resolve_path_tokens(raw_args, path_exists) {
            Ok(paths) => FileCommand::Add(paths),
            Err(reason) => FileCommand::Invalid(reason),
        },
    }
}

pub fn execute_file_tray_command(
    tray: &AttachmentTray,
    command: &FileCommand,
) -> FileTrayCommandResult {
    match command {
        FileCommand::List => FileTrayCommandResult {
            tray: tray.clone(),
            notice: format_tray_list(tray),
            changed: false,
        },
        FileCommand::Help => FileTrayCommandResult {
            tray: tray.clone(),
            notice: FILE_COMMAND_USAGE.into(),
            changed: false,
        },
        FileCommand::Invalid(message) => FileTrayCommandResult {
            tray: tray.clone(),
            notice: message.clone(),
            changed: false,
        },
        FileCommand::Send(_) => FileTrayCommandResult {
            tray: tray.clone(),
            notice: String::new(),
            changed: false,
        },
        FileCommand::Clear => {
            let (next_tray, removed_count) = clear_attachments(tray);
            let notice = if removed_count == 0 {
                "No files staged.".into()
            } else {
                format!(
                    "Cleared {removed_count} staged {}.",
                    if removed_count == 1 { "file" } else { "files" }
                )
            };
            FileTrayCommandResult {
                tray: next_tray,
                notice,
                changed: removed_count > 0,
            }
        }
        FileCommand::Remove(target) => match remove_attachment(tray, target) {
            Ok(res) => {
                let notice = format!(
                    "Removed #{} {} ({} remaining).",
                    res.removed.index,
                    res.removed.filename,
                    res.tray.files.len()
                );
                FileTrayCommandResult {
                    tray: res.tray,
                    notice,
                    changed: true,
                }
            }
            Err(reason) => FileTrayCommandResult {
                tray: tray.clone(),
                notice: reason,
                changed: false,
            },
        },
        FileCommand::Add(paths) => {
            let mut next_tray = tray.clone();
            let mut changed = false;
            let mut notices = Vec::with_capacity(paths.len());
            for path in paths {
                let loaded = match load_attachment(path, None, None) {
                    Ok(file) => file,
                    Err(reason) => {
                        notices.push(format!("cannot attach file: {reason}"));
                        continue;
                    }
                };
                match stage_loaded_attachment(&next_tray, loaded) {
                    Ok(staged) => {
                        next_tray = staged.tray;
                        changed = true;
                        let verb = match staged.action {
                            TrayStageAction::Added => "staged",
                            TrayStageAction::Replaced => "updated",
                        };
                        let count_label = if next_tray.files.len() == 1 {
                            "1 file".to_owned()
                        } else {
                            format!("{} files", next_tray.files.len())
                        };
                        let claim_note = if staged.requires_claim_check {
                            "; exceeds 1 MiB SQS inline limit (needs S3_CLAIM_CHECK_BUCKET)"
                        } else {
                            ""
                        };
                        notices.push(format!(
                            "{verb} #{} {} ({}, {}; {count_label} staged, {} wire{claim_note})",
                            staged.summary.index,
                            staged.summary.filename,
                            staged.summary.content_type,
                            format_byte_size(staged.summary.size_bytes),
                            format_byte_size(next_tray.total_wire_bytes)
                        ));
                    }
                    Err(reason) => {
                        notices.push(format!("cannot attach file: {reason}"));
                    }
                }
            }
            FileTrayCommandResult {
                tray: next_tray,
                notice: notices.join("\n"),
                changed,
            }
        }
    }
}
