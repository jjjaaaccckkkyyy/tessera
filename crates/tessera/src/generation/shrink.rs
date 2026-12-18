//! Bounded tool-result shrinking (source parity: `toolset/shrink.ts`):
//! UTF-8-safe byte truncation with `\\n\\n[truncated]` markers, and
//! fence/heading-aware Markdown cutting that never leaves a fence open or
//! a heading dangling over a cut.

/// The marker closing every shrunk result.
pub const TRUNCATED_MARKER: &str = "[truncated]";

/// The longest `&text[..n]` with `n <= max_bytes` on a char boundary.
fn utf8_prefix(text: &str, max_bytes: usize) -> &str {
    let mut end = 0;
    for ch in text.chars() {
        let next = end + ch.len_utf8();
        if next > max_bytes {
            break;
        }
        end = next;
    }
    &text[..end]
}

/// Cut to `max_bytes` with a truncation marker, trimming trailing
/// whitespace first. `None` when even the marker does not fit.
pub fn marked_cut(text: &str, max_bytes: usize) -> Option<String> {
    if max_bytes < TRUNCATED_MARKER.len() {
        return None;
    }
    let prefix = utf8_prefix(text, max_bytes.saturating_sub(TRUNCATED_MARKER.len() + 2)).trim_end();
    if prefix.is_empty() {
        return Some(TRUNCATED_MARKER.to_owned());
    }
    Some(format!("{prefix}\n\n{TRUNCATED_MARKER}"))
}

/// A fenced code span opener: up to three spaces, then a run of three or
/// more backticks or tildes. Returns the fence char, its length, and the
/// rest of the line.
fn fence_delimiter(line: &str) -> Option<(char, usize, &str)> {
    let trimmed = line.trim_start_matches(' ');
    if line.len() - trimmed.len() > 3 {
        // A fourth space means indented code, never a fence.
        return None;
    }
    let fence = trimmed.chars().next()?;
    if fence != '`' && fence != '~' {
        return None;
    }
    let run = trimmed.chars().take_while(|&ch| ch == fence).count();
    if run < 3 {
        return None;
    }
    Some((fence, run, &trimmed[run..]))
}

/// An ATX heading opener: up to three spaces, one to six hashes, then
/// whitespace or end of line.
fn is_heading(line: &str) -> bool {
    let rest = line.trim_start_matches(' ');
    if line.len() - rest.len() > 3 {
        return false;
    }
    let hashes = rest.chars().take_while(|&ch| ch == '#').count();
    if !(1..=6).contains(&hashes) {
        return false;
    }
    rest.len() == hashes || rest[hashes..].starts_with(char::is_whitespace)
}

/// A Setext underline: up to three spaces, then only `=` or only `-`,
/// then trailing whitespace.
fn is_setext_underline(line: &str) -> bool {
    let trimmed = line.trim();
    if line.len() - line.trim_start_matches(' ').len() > 3 || trimmed.is_empty() {
        return false;
    }
    let underline = trimmed.chars().next().unwrap();
    (underline == '=' || underline == '-') && trimmed.chars().all(|ch| ch == underline)
}

/// Cut Markdown to `max_bytes` at a line boundary that keeps headings with
/// their text and fences closed, then append the marker. Falls back to
/// [`marked_cut`] through the caller when this returns `None`.
pub fn marked_markdown(text: &str, max_bytes: usize) -> Option<String> {
    if text.len() <= max_bytes {
        let trimmed = text.trim_end();
        return (!trimmed.is_empty()).then(|| trimmed.to_owned());
    }
    let body_bytes = max_bytes.checked_sub(TRUNCATED_MARKER.len() + 2)?;
    if body_bytes == 0 {
        return None;
    }
    // One byte of lookahead proves a line ending exactly at the budget is
    // complete.
    let prefix = utf8_prefix(text, body_bytes + 1);
    let mut lines: Vec<&str> = prefix.split('\n').collect();
    lines.pop();
    let mut fence: Option<(char, usize)> = None;
    let mut meaningful = false;
    let mut end = 0;
    for (index, line) in lines.iter().enumerate() {
        let delimiter = fence_delimiter(line);
        if let Some((open, open_len)) = fence {
            match delimiter {
                Some((close, close_len, rest))
                    if close == open && close_len >= open_len && rest.trim().is_empty() =>
                {
                    fence = None;
                    if meaningful {
                        end = index + 1;
                    }
                    meaningful = false;
                }
                _ if !line.trim().is_empty() => meaningful = true,
                _ => {}
            }
        } else if let Some((open, open_len, _)) = delimiter {
            if meaningful {
                end = index;
            }
            fence = Some((open, open_len));
            meaningful = false;
        } else if line.trim().is_empty() || is_heading(line) {
            if meaningful {
                end = index;
            }
            meaningful = false;
        } else {
            meaningful = !meaningful || !is_setext_underline(line);
        }
    }
    if end == 0 {
        return None;
    }
    Some(format!(
        "{}\n\n{TRUNCATED_MARKER}",
        lines[..end].join("\n").trim_end()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cut_keeps_short_text_untouched() {
        assert_eq!(
            marked_cut("hello", 100),
            Some("hello\n\n[truncated]".into())
        );
    }

    #[test]
    fn cut_refuses_a_budget_below_the_marker() {
        assert_eq!(marked_cut("hello world", "[truncated]".len() - 1), None);
    }

    #[test]
    fn cut_never_splits_a_char() {
        // "é" is two bytes; a 12-byte budget after the 13-byte marker
        // prefix keeps "a" only.
        let cut = marked_cut("aébc", "[truncated]".len() + 2 + 1).unwrap();
        assert_eq!(cut, "a\n\n[truncated]");
        for line in cut.lines() {
            assert!(line.is_ascii() || line == "[truncated]");
        }
    }

    #[test]
    fn cut_trims_trailing_whitespace_before_the_marker() {
        assert_eq!(
            marked_cut("hello   ", 100),
            Some("hello\n\n[truncated]".into())
        );
    }

    #[test]
    fn cut_of_blank_text_is_the_bare_marker() {
        assert_eq!(marked_cut("   ", 100), Some("[truncated]".into()));
    }

    #[test]
    fn markdown_keeps_a_complete_short_body_whole_without_marker() {
        let body = "# Title\n\nSome text here.";
        let cut = marked_markdown(body, 10_000).unwrap();
        assert_eq!(cut, body);
    }

    #[test]
    fn markdown_drops_an_unclosed_fence() {
        let body = "intro\n\n```rust\nlet x = 1;\nlet y = 2;\n";
        let cut = marked_markdown(body, 30).unwrap();
        assert_eq!(cut, "intro\n\n[truncated]");
    }

    #[test]
    fn markdown_keeps_a_closed_fence() {
        let body = "intro\n\n```\ncode\n```\n\ntail that runs past the budget and on";
        let cut = marked_markdown(body, 40).unwrap();
        assert!(cut.ends_with("\n\n[truncated]"));
        assert!(cut.contains("```\ncode\n```"));
    }

    #[test]
    fn markdown_keeps_a_heading_with_its_text() {
        let body = "## Section\n\nBody text here.\n\n## Next\n\nMore text follows along.";
        let cut = marked_markdown(body, 45).unwrap();
        assert!(cut.starts_with("## Section"));
        assert!(!cut.contains("## Next"));
    }

    #[test]
    fn markdown_returns_none_when_nothing_meaningful_fits() {
        assert_eq!(marked_markdown("```\n1234567890123456789012345", 20), None);
        assert_eq!(marked_markdown("", 20), None);
        assert_eq!(marked_markdown("   \n\t ", 20), None);
    }

    #[test]
    fn markdown_budget_counts_bytes_not_chars() {
        // The 12-byte "ab\n\néééé" prefix fits the 25-byte budget (13-byte
        // lookahead), but a char-counting budget would have admitted two
        // more é's and a different cut.
        let body = "ab\n\néééééééé tail words follow";
        let cut = marked_markdown(body, 25).unwrap();
        assert_eq!(cut, "ab\n\n[truncated]");
        assert!(cut.len() <= 25);
    }
}
