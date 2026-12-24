//! Shared ambient block anchors used by prompt composition and export masking.

use chrono::{DateTime, Utc};

/// Opening tag wrapping the ambient block on the Human message.
pub const AMBIENT_OPEN_TAG: &str = r#"<system-reminder type="ambient">"#;
/// Opening tag wrapping the per-turn runtime hint reminder.
pub const RUNTIME_TURN_HINT_OPEN_TAG: &str = r#"<system-reminder type="runtime-turn-hint">"#;
/// Closing tag wrapping `<system-reminder>` blocks.
pub const AMBIENT_CLOSE_TAG: &str = "</system-reminder>";

pub fn wrap_ambient_block(body: &str) -> String {
    format!("{AMBIENT_OPEN_TAG}{body}{AMBIENT_CLOSE_TAG}")
}

pub fn is_ambient_block_text(text: &str) -> bool {
    text.starts_with(AMBIENT_OPEN_TAG) && text.ends_with(AMBIENT_CLOSE_TAG)
}

/// Whether `text` is a standalone ephemeral `<system-reminder>` block
/// (`ambient` or `runtime-turn-hint`).
pub fn is_ephemeral_reminder_text(text: &str) -> bool {
    is_ambient_block_text(text)
        || (text.starts_with(RUNTIME_TURN_HINT_OPEN_TAG) && text.ends_with(AMBIENT_CLOSE_TAG))
}

fn next_ephemeral_open_tag(text: &str) -> Option<(usize, &'static str)> {
    [AMBIENT_OPEN_TAG, RUNTIME_TURN_HINT_OPEN_TAG]
        .into_iter()
        .filter_map(|tag| text.find(tag).map(|idx| (idx, tag)))
        .min_by_key(|&(idx, _)| idx)
}

/// Remove every complete `<system-reminder type="ambient">...</system-reminder>`
/// and `<system-reminder type="runtime-turn-hint">...</system-reminder>` block
/// from `text`. Leaves text verbatim when no reminder tag is present, and leaves
/// malformed unclosed tails untouched.
pub fn strip_ephemeral_reminders(text: &str) -> String {
    if !text.contains(AMBIENT_OPEN_TAG) && !text.contains(RUNTIME_TURN_HINT_OPEN_TAG) {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    let mut removed_any = false;
    let mut ended_with_removed = false;
    while let Some((start, open_tag)) = next_ephemeral_open_tag(rest) {
        let before = &rest[..start];
        let after_open = &rest[start + open_tag.len()..];
        let Some(close_rel) = after_open.find(AMBIENT_CLOSE_TAG) else {
            break;
        };
        let mut chunk = before;
        if removed_any {
            if out.is_empty() {
                chunk = chunk.trim_start_matches([' ', '\t', '\r', '\n']);
            } else if out.ends_with('\n') {
                chunk = chunk
                    .strip_prefix("\r\n")
                    .or_else(|| chunk.strip_prefix('\n'))
                    .unwrap_or(chunk);
            } else if out.ends_with([' ', '\t']) {
                chunk = chunk.trim_start_matches([' ', '\t']);
            }
        }
        out.push_str(chunk);
        rest = &after_open[close_rel + AMBIENT_CLOSE_TAG.len()..];
        removed_any = true;
        ended_with_removed = rest.is_empty();
    }
    if !removed_any {
        return text.to_owned();
    }
    let mut tail = rest;
    if out.is_empty() {
        tail = tail.trim_start_matches([' ', '\t', '\r', '\n']);
    } else if out.ends_with('\n') {
        tail = tail
            .strip_prefix("\r\n")
            .or_else(|| tail.strip_prefix('\n'))
            .unwrap_or(tail);
    } else if out.ends_with([' ', '\t']) {
        tail = tail.trim_start_matches([' ', '\t']);
    }
    if tail.is_empty() && ended_with_removed {
        while out.ends_with([' ', '\t', '\r', '\n']) {
            out.pop();
        }
    } else {
        out.push_str(tail);
    }
    if out.chars().all(|c| c.is_whitespace()) {
        String::new()
    } else {
        out
    }
}

/// The ambient time header: `Current time (UTC): <ISO>.` with minute precision.
pub const AMBIENT_TIME_PREFIX: &str = "Current time (UTC): ";
/// The place sentence opener.
pub const AMBIENT_PLACE_PREFIX: &str = "The human is in ";
/// Fact members, in order.
pub const AMBIENT_FACT_MEMBERS: [&str; 2] = ["timezone", "locale"];

pub fn ambient_time_header(now: DateTime<Utc>) -> String {
    format!("{AMBIENT_TIME_PREFIX}{}.", now.format("%Y-%m-%dT%H:%MZ"))
}

/// The length of the minute-precision UTC time body (`YYYY-MM-DDTHH:MMZ.`) at
/// the start of `rest`, or `None` when it is not the composer's shape.
pub fn ambient_time_body_len(rest: &str) -> Option<usize> {
    let bytes = rest.as_bytes();
    let digits = |range: std::ops::Range<usize>| {
        bytes
            .get(range.clone())
            .filter(|window| window.iter().all(u8::is_ascii_digit))
    };
    if digits(0..4).is_none()
        || bytes.get(4) != Some(&b'-')
        || digits(5..7).is_none()
        || bytes.get(7) != Some(&b'-')
        || digits(8..10).is_none()
        || bytes.get(10) != Some(&b'T')
        || digits(11..13).is_none()
        || bytes.get(13) != Some(&b':')
        || digits(14..16).is_none()
        || bytes.get(16) != Some(&b'Z')
        || bytes.get(17) != Some(&b'.')
    {
        return None;
    }
    Some(18)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_ephemeral_reminders_preserves_plain_text_and_strips_complete_blocks() {
        let amb = wrap_ambient_block("Current time (UTC): 2026-12-24T15:29Z.");
        let hint =
            format!("{RUNTIME_TURN_HINT_OPEN_TAG}Completed tool turns: 1.{AMBIENT_CLOSE_TAG}");

        assert_eq!(strip_ephemeral_reminders("  hello  "), "  hello  ");
        assert_eq!(strip_ephemeral_reminders(&amb), "");
        assert_eq!(strip_ephemeral_reminders(&hint), "");
        assert_eq!(strip_ephemeral_reminders(&format!("{amb}\nhello")), "hello");
        assert_eq!(strip_ephemeral_reminders(&format!("hello\n{amb}")), "hello");
        assert_eq!(strip_ephemeral_reminders(&format!("a\n{amb}\nb")), "a\nb");
        assert_eq!(
            strip_ephemeral_reminders(&format!("a {amb} {hint} b")),
            "a b"
        );
        assert_eq!(
            strip_ephemeral_reminders(&format!("hi {AMBIENT_OPEN_TAG}unclosed")),
            format!("hi {AMBIENT_OPEN_TAG}unclosed")
        );
        assert!(is_ephemeral_reminder_text(&amb));
        assert!(is_ephemeral_reminder_text(&hint));
        assert!(!is_ephemeral_reminder_text("hello"));
    }
}
