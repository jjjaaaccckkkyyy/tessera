//! Pure Content-Type parsing, WHATWG charset decoding, and HTML extraction
//! for `web_fetch`.
//!
//! Source parity: `generation/fetch-content.ts` — shares `is_bare_lowercase_mime`
//! and `is_text_mime_type` with `envelope::attachments`, decodes BOMs, header
//! charsets, and HTML `<meta>` charsets via WHATWG `encoding_rs`, and extracts
//! text or Markdown from HTML with chrome stripped and entities decoded.

use encoding_rs::Encoding;

use tessera_core::envelope::attachments::{is_bare_lowercase_mime, is_text_mime_type};

/// Parsed `Content-Type` header fields.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ParsedContentType {
    pub bare: Option<String>,
    pub charset: Option<String>,
}

/// Why a response media type is refused by `web_fetch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FetchRefusalReason {
    Missing,
    EventStream,
    Unsupported,
}

/// Classification of a `web_fetch` response media type.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FetchMediaClass {
    Html {
        content_type: String,
        charset: Option<String>,
    },
    Markdown {
        content_type: String,
        charset: Option<String>,
    },
    Text {
        content_type: String,
        charset: Option<String>,
    },
    Refuse {
        content_type: Option<String>,
        reason: FetchRefusalReason,
    },
}

impl FetchMediaClass {
    pub fn content_type(&self) -> Option<&str> {
        match self {
            Self::Html { content_type, .. }
            | Self::Markdown { content_type, .. }
            | Self::Text { content_type, .. } => Some(content_type.as_str()),
            Self::Refuse { content_type, .. } => content_type.as_deref(),
        }
    }

    pub fn charset(&self) -> Option<&str> {
        match self {
            Self::Html { charset, .. }
            | Self::Markdown { charset, .. }
            | Self::Text { charset, .. } => charset.as_deref(),
            Self::Refuse { .. } => None,
        }
    }

    pub fn is_refused(&self) -> bool {
        matches!(self, Self::Refuse { .. })
    }
}

fn split_unquoted(input: &str, delimiter: char) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut in_quotes = false;
    let mut escaped = false;
    let mut start = 0usize;
    for (idx, ch) in input.char_indices() {
        if in_quotes && escaped {
            escaped = false;
            continue;
        }
        if in_quotes && ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == '"' {
            in_quotes = !in_quotes;
            continue;
        }
        if !in_quotes && ch == delimiter {
            parts.push(&input[start..idx]);
            start = idx + ch.len_utf8();
        }
    }
    parts.push(&input[start..]);
    parts
}

fn unescape_quoted_param(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\'
            && let Some(next) = chars.next()
        {
            out.push(next);
            continue;
        }
        out.push(ch);
    }
    out
}

/// Parse one or more comma-joined `Content-Type` header directives into a bare
/// lowercase MIME type and optional lowercase charset parameter.
pub fn parse_content_type_header(raw_header: Option<&str>) -> ParsedContentType {
    let Some(trimmed_raw) = raw_header.map(str::trim).filter(|s| !s.is_empty()) else {
        return ParsedContentType::default();
    };
    let mut bare: Option<String> = None;
    let mut charset: Option<String> = None;
    for directive in split_unquoted(trimmed_raw, ',') {
        let parts = split_unquoted(directive, ';');
        let candidate = parts
            .first()
            .copied()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if !is_bare_lowercase_mime(&candidate) {
            continue;
        }
        let mut directive_charset: Option<String> = None;
        for param in parts.iter().skip(1) {
            let Some((raw_name, raw_val)) = param.split_once('=') else {
                continue;
            };
            if !raw_name.trim().eq_ignore_ascii_case("charset") {
                continue;
            }
            let mut value = raw_val.trim().to_owned();
            if value.len() >= 2 && value.starts_with('"') && value.ends_with('"') {
                value = unescape_quoted_param(&value[1..value.len() - 1])
                    .trim()
                    .to_owned();
            }
            if !value.is_empty()
                && !value.contains(['\r', '\n', '\0'])
                && directive_charset.is_none()
            {
                directive_charset = Some(value.to_ascii_lowercase());
            }
        }
        if bare.as_deref() != Some(candidate.as_str()) {
            bare = Some(candidate);
            charset = directive_charset;
        } else if directive_charset.is_some() {
            charset = directive_charset;
        }
    }
    ParsedContentType { bare, charset }
}

/// Classify a `Content-Type` header for `web_fetch`.
pub fn classify_fetch_content_type(raw_header: Option<&str>) -> FetchMediaClass {
    let ParsedContentType { bare, charset } = parse_content_type_header(raw_header);
    let Some(bare) = bare else {
        return FetchMediaClass::Refuse {
            content_type: None,
            reason: FetchRefusalReason::Missing,
        };
    };
    if bare == "text/event-stream" {
        return FetchMediaClass::Refuse {
            content_type: Some(bare),
            reason: FetchRefusalReason::EventStream,
        };
    }
    if bare == "text/html" || bare == "application/xhtml+xml" {
        return FetchMediaClass::Html {
            content_type: bare,
            charset,
        };
    }
    if bare == "text/markdown" || bare == "text/x-markdown" {
        return FetchMediaClass::Markdown {
            content_type: bare,
            charset,
        };
    }
    if is_text_mime_type(&bare) {
        return FetchMediaClass::Text {
            content_type: bare,
            charset,
        };
    }
    FetchMediaClass::Refuse {
        content_type: Some(bare),
        reason: FetchRefusalReason::Unsupported,
    }
}

fn parse_tag_attributes(attrs: &str) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = Vec::new();
    let bytes = attrs.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i].is_ascii_whitespace() || bytes[i] == b'/') {
            i += 1;
        }
        let name_start = i;
        while i < bytes.len()
            && !bytes[i].is_ascii_whitespace()
            && bytes[i] != b'='
            && bytes[i] != b'/'
            && bytes[i] != b'>'
        {
            i += 1;
        }
        if name_start == i {
            i += 1;
            continue;
        }
        let name = attrs[name_start..i].to_ascii_lowercase();
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            continue;
        }
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let value = if bytes[i] == b'"' || bytes[i] == b'\'' {
            let quote = bytes[i];
            i += 1;
            let val_start = i;
            while i < bytes.len() && bytes[i] != quote {
                i += 1;
            }
            let v = attrs[val_start..i].trim().to_owned();
            if i < bytes.len() {
                i += 1;
            }
            v
        } else {
            let val_start = i;
            while i < bytes.len()
                && !bytes[i].is_ascii_whitespace()
                && bytes[i] != b'"'
                && bytes[i] != b'\''
                && bytes[i] != b'>'
                && bytes[i] != b'/'
            {
                i += 1;
            }
            attrs[val_start..i].trim().to_owned()
        };
        if !out.iter().any(|(existing, _)| existing == &name) {
            out.push((name, value));
        }
    }
    out
}

fn strip_html_comments_latin1(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(pos) = rest.find("<!--") {
        out.push_str(&rest[..pos]);
        out.push(' ');
        let after = &rest[pos + 4..];
        if let Some(end) = after.find("-->") {
            rest = &after[end + 3..];
        } else {
            return out;
        }
    }
    out.push_str(rest);
    out
}

fn resolve_html_meta_encoding(prefix: &[u8]) -> Option<&'static Encoding> {
    let latin1: String = prefix.iter().map(|&b| b as char).collect();
    let head = strip_html_comments_latin1(&latin1);
    let lower = head.to_ascii_lowercase();
    let mut cursor = 0usize;
    while let Some(rel) = lower[cursor..].find("<meta") {
        let tag_start = cursor + rel;
        let after_name = tag_start + 5;
        let next_byte = lower.as_bytes().get(after_name).copied();
        if next_byte.is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
            cursor = after_name;
            continue;
        }
        let Some(gt_rel) = head[after_name..].find('>') else {
            break;
        };
        let attrs_str = &head[after_name..after_name + gt_rel];
        cursor = after_name + gt_rel + 1;

        let attrs = parse_tag_attributes(attrs_str);
        let get = |k: &str| {
            attrs
                .iter()
                .find(|(name, _)| name == k)
                .map(|(_, val)| val.as_str())
        };
        let label = get("charset").map(str::to_owned).or_else(|| {
            if get("http-equiv").is_some_and(|v| v.eq_ignore_ascii_case("content-type")) {
                parse_content_type_header(get("content")).charset
            } else {
                None
            }
        });
        let Some(label) = label.filter(|s| !s.is_empty()) else {
            continue;
        };
        if let Some(enc) = Encoding::for_label(label.as_bytes()) {
            // Per WHATWG HTML prescan, UTF-16 declared inside an ASCII-decoded
            // `<meta>` tag maps to UTF-8.
            return Some(
                if enc == encoding_rs::UTF_16LE || enc == encoding_rs::UTF_16BE {
                    encoding_rs::UTF_8
                } else {
                    enc
                },
            );
        }
    }
    None
}

/// Decode response bytes using BOM sniffing, `Content-Type` charset parameter,
/// HTML `<meta>` prescan (first 1024 bytes), and UTF-8 fallback.
pub fn decode_response_bytes(bytes: &[u8], media: &FetchMediaClass) -> String {
    if bytes.starts_with(&[0xef, 0xbb, 0xbf]) {
        return encoding_rs::UTF_8
            .decode_with_bom_removal(bytes)
            .0
            .into_owned();
    }
    if bytes.starts_with(&[0xfe, 0xff]) {
        return encoding_rs::UTF_16BE
            .decode_with_bom_removal(bytes)
            .0
            .into_owned();
    }
    if bytes.starts_with(&[0xff, 0xfe]) {
        return encoding_rs::UTF_16LE
            .decode_with_bom_removal(bytes)
            .0
            .into_owned();
    }
    if let Some(label) = media.charset()
        && let Some(enc) = Encoding::for_label(label.as_bytes())
    {
        return enc.decode_without_bom_handling(bytes).0.into_owned();
    }
    if matches!(media, FetchMediaClass::Html { .. }) {
        let prefix = &bytes[..bytes.len().min(1024)];
        if let Some(enc) = resolve_html_meta_encoding(prefix) {
            return enc.decode_without_bom_handling(bytes).0.into_owned();
        }
    }
    encoding_rs::UTF_8
        .decode_without_bom_handling(bytes)
        .0
        .into_owned()
}

const STRIP_TAGS: &[&str] = &[
    "script", "style", "noscript", "template", "svg", "head", "title", "iframe", "object", "embed",
];

const BLOCK_CLOSERS: &[&str] = &[
    "p",
    "div",
    "section",
    "article",
    "aside",
    "header",
    "footer",
    "nav",
    "main",
    "li",
    "ul",
    "ol",
    "dl",
    "dt",
    "dd",
    "table",
    "thead",
    "tbody",
    "tfoot",
    "tr",
    "td",
    "th",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "blockquote",
    "pre",
    "figure",
    "figcaption",
    "address",
    "form",
    "fieldset",
];

fn tag_name_at(bytes: &[u8], start: usize, closing: bool) -> (String, usize) {
    let mut index = start + usize::from(closing);
    while index < bytes.len() && bytes[index].is_ascii_whitespace() {
        index += 1;
    }
    let name_start = index;
    while index < bytes.len()
        && !bytes[index].is_ascii_whitespace()
        && bytes[index] != b'>'
        && bytes[index] != b'/'
    {
        index += 1;
    }
    let name = String::from_utf8_lossy(&bytes[name_start..index]).to_ascii_lowercase();
    while index < bytes.len() && bytes[index] != b'>' {
        index += 1;
    }
    let past = if index < bytes.len() {
        index + 1
    } else {
        index
    };
    (name, past)
}

fn decode_entities(text: &str) -> String {
    const NAMED: &[(&str, &str)] = &[
        ("amp", "&"),
        ("lt", "<"),
        ("gt", ">"),
        ("quot", "\""),
        ("apos", "'"),
        ("nbsp", " "),
        ("copy", "©"),
        ("reg", "®"),
        ("trade", "™"),
        ("hellip", "…"),
        ("mdash", "—"),
        ("ndash", "–"),
        ("lsquo", "\u{2018}"),
        ("rsquo", "\u{2019}"),
        ("ldquo", "\u{201C}"),
        ("rdquo", "\u{201D}"),
    ];
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('&') {
        out.push_str(&rest[..start]);
        let tail = &rest[start + 1..];
        match tail.find(';') {
            Some(end) if end <= 12 => {
                let body = &tail[..end];
                let decoded = if let Some(hex) =
                    body.strip_prefix("#x").or_else(|| body.strip_prefix("#X"))
                {
                    u32::from_str_radix(hex, 16).ok().and_then(char::from_u32)
                } else if let Some(decimal) = body.strip_prefix('#') {
                    decimal.parse::<u32>().ok().and_then(char::from_u32)
                } else {
                    NAMED
                        .iter()
                        .find(|(name, _)| *name == body)
                        .map(|(_, replacement)| replacement.chars().next().unwrap_or('?'))
                };
                match decoded {
                    Some(character) if character != '\0' => out.push(character),
                    _ => {
                        out.push('&');
                        out.push_str(body);
                        out.push(';');
                    }
                }
                rest = &tail[end + 1..];
            }
            _ => {
                out.push('&');
                rest = tail;
            }
        }
    }
    out.push_str(rest);
    out
}

fn collapse_whitespace(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut spaces = 0_usize;
    let mut newlines = 0_usize;
    for character in text.chars() {
        if character == '\n' {
            if spaces > 0 {
                spaces = 0;
            }
            newlines += 1;
            if newlines <= 2 {
                out.push('\n');
            }
        } else if character == ' '
            || character == '\t'
            || character == '\r'
            || character == '\u{c}'
            || character == '\u{b}'
        {
            if newlines > 0 {
                continue;
            }
            spaces += 1;
            if spaces == 1 {
                out.push(' ');
            }
        } else {
            spaces = 0;
            newlines = 0;
            out.push(character);
        }
    }
    let mut cleaned = String::with_capacity(out.len());
    let mut lines = out.split('\n').peekable();
    while let Some(line) = lines.next() {
        let trimmed = line.trim();
        cleaned.push_str(trimmed);
        if lines.peek().is_some() {
            cleaned.push('\n');
        }
    }
    cleaned.trim().to_owned()
}

/// Extract readable plain text from HTML, stripping chrome tags and decoding
/// standard HTML entities.
pub fn extract_html_text(html: &str) -> String {
    let bytes = html.as_bytes();
    let mut out = String::with_capacity(html.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] != b'<' {
            let next_lt = html[index..]
                .find('<')
                .map(|d| index + d)
                .unwrap_or(bytes.len());
            out.push_str(&html[index..next_lt]);
            index = next_lt;
            continue;
        }
        if html[index..].starts_with("<!--") {
            index += 4;
            if let Some(end) = html[index..].find("-->") {
                index += end + 3;
            } else {
                index = bytes.len();
            }
            out.push(' ');
            continue;
        }
        let closing = html[index + 1..].starts_with('/');
        let (name, past) = tag_name_at(bytes, index + 1, closing);
        if !closing && (name == "br" || name == "hr") {
            out.push('\n');
            index = past;
            continue;
        }
        if closing && BLOCK_CLOSERS.contains(&name.as_str()) {
            out.push('\n');
            index = past;
            continue;
        }
        if !closing && STRIP_TAGS.contains(&name.as_str()) {
            let lower = html[past..].to_ascii_lowercase();
            let needle = format!("</{name}");
            match lower.find(&needle) {
                Some(offset) => {
                    let rest = &html[past + offset + needle.len()..];
                    index = past
                        + offset
                        + needle.len()
                        + rest.find('>').map(|pos| pos + 1).unwrap_or(rest.len());
                }
                None => index = bytes.len(),
            }
            out.push(' ');
            continue;
        }
        index = past;
        out.push(' ');
    }
    collapse_whitespace(&decode_entities(&out))
}

/// Render an HTML page as Markdown: headings keep their level, list items keep
/// their bullets, breaks and blocks keep their shape.
pub fn extract_html_markdown(html: &str) -> String {
    let bytes = html.as_bytes();
    let mut out = String::with_capacity(html.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if bytes[index] != b'<' {
            let next_lt = html[index..]
                .find('<')
                .map(|d| index + d)
                .unwrap_or(bytes.len());
            out.push_str(&html[index..next_lt]);
            index = next_lt;
            continue;
        }
        if html[index..].starts_with("<!--") {
            index += 4;
            if let Some(end) = html[index..].find("-->") {
                index += end + 3;
            } else {
                index = bytes.len();
            }
            out.push(' ');
            continue;
        }
        let closing = html[index + 1..].starts_with('/');
        let (name, past) = tag_name_at(bytes, index + 1, closing);
        if !closing && name == "br" {
            out.push('\n');
            index = past;
            continue;
        }
        if !closing
            && name.len() == 2
            && name.as_bytes()[0] == b'h'
            && matches!(name.as_bytes()[1], b'1'..=b'6')
        {
            let level = name.as_bytes()[1] - b'0';
            out.push_str("\n\n");
            for _ in 0..level {
                out.push('#');
            }
            out.push(' ');
            index = past;
            continue;
        }
        if !closing && name == "li" {
            out.push_str("\n- ");
            index = past;
            continue;
        }
        if closing && name == "li" {
            out.push(' ');
            index = past;
            continue;
        }
        if (!closing && name == "hr") || (closing && BLOCK_CLOSERS.contains(&name.as_str())) {
            out.push_str("\n\n");
            index = past;
            continue;
        }
        if !closing && STRIP_TAGS.contains(&name.as_str()) {
            let lower = html[past..].to_ascii_lowercase();
            let needle = format!("</{name}");
            match lower.find(&needle) {
                Some(offset) => {
                    let rest = &html[past + offset + needle.len()..];
                    index = past
                        + offset
                        + needle.len()
                        + rest.find('>').map(|pos| pos + 1).unwrap_or(rest.len());
                }
                None => index = bytes.len(),
            }
            out.push(' ');
            continue;
        }
        index = past;
        out.push(' ');
    }
    collapse_whitespace(&decode_entities(&out))
}
