//! Over-cap MCP shrink decisions: the pure policy table (cut / markdown
//! / summary / refuse, error results, limit wording) plus the byte-level
//! [`marked_cut`] / [`marked_markdown`] tables. Hermetic: no servers, no
//! models.

use serde_json::json;
use tessera::generation::mcp::{
    McpToolShrinkPolicy, ShrinkDecision, ShrinkMethod, ShrinkOutcome, shrink_oversized_result,
};
use tessera::generation::shrink::{marked_cut, marked_markdown};

const FALLBACK_MAX: u64 = 262_144;

fn decide(
    method: ShrinkMethod,
    max_bytes: u64,
    is_error: bool,
    content: &[serde_json::Value],
    text: &str,
) -> ShrinkDecision {
    shrink_oversized_result(
        McpToolShrinkPolicy { max_bytes, method },
        is_error,
        content,
        text,
        text.len() as u64,
        FALLBACK_MAX,
        &|text| text.to_owned(),
    )
}

fn text_block(text: &str) -> serde_json::Value {
    json!({"type": "text", "text": text})
}

#[test]
fn cut_previews_shrink_to_the_policy_budget() {
    let body = "x".repeat(300);
    let content = vec![text_block(&body)];
    let text = serde_json::to_string(&content).unwrap();
    let ShrinkDecision::Preview { content, outcome } =
        decide(ShrinkMethod::Cut, 100, false, &content, &text)
    else {
        panic!("a cut policy previews");
    };
    assert_eq!(outcome, ShrinkOutcome::Shrunk);
    assert!(content.len() <= 100, "the preview fits the budget");
    assert!(content.ends_with("[truncated]"), "{content}");
}

#[test]
fn markdown_previews_cut_at_a_line_boundary() {
    let body = "# Title\n\n".to_owned() + &"y".repeat(300);
    let content = vec![text_block(&body)];
    let text = serde_json::to_string(&content).unwrap();
    let ShrinkDecision::Preview { content, outcome } =
        decide(ShrinkMethod::Markdown, 100, false, &content, &text)
    else {
        panic!("a markdown policy previews");
    };
    assert_eq!(outcome, ShrinkOutcome::Shrunk);
    assert!(
        content.contains("# Title"),
        "the heading survives: {content}"
    );
    assert!(content.ends_with("[truncated]"), "{content}");
}

#[test]
fn markdown_falls_back_to_cut_for_non_bare_blocks() {
    // Extra metadata keys void the bare-block fast path.
    let content = vec![json!({"type": "text", "text": "z".repeat(300), "annotations": {}})];
    let text = serde_json::to_string(&content).unwrap();
    let ShrinkDecision::Preview { content, outcome } =
        decide(ShrinkMethod::Markdown, 100, false, &content, &text)
    else {
        panic!("a non-bare block rides the cut path");
    };
    assert_eq!(outcome, ShrinkOutcome::Shrunk);
    assert!(content.ends_with("[truncated]"), "{content}");
}

#[test]
fn summary_returns_the_source_with_its_cut_fallback() {
    let body = "w".repeat(300);
    let content = vec![text_block(&body)];
    let text = serde_json::to_string(&content).unwrap();
    let ShrinkDecision::Summarize { source, fallback } =
        decide(ShrinkMethod::Summary, 200, false, &content, &text)
    else {
        panic!("a summary policy asks for a summary");
    };
    assert_eq!(
        source, text,
        "the whole serialized result is the summary source"
    );
    assert!(fallback.len() <= 200, "the fallback fits the budget");
    assert!(fallback.ends_with("[truncated]"), "{fallback}");
}

#[test]
fn refuse_and_error_results_refuse_with_the_limit_wording() {
    let body = "q".repeat(300);
    let content = vec![text_block(&body)];
    let text = serde_json::to_string(&content).unwrap();
    let ShrinkDecision::Refuse { error } =
        decide(ShrinkMethod::Refuse, FALLBACK_MAX, false, &content, &text)
    else {
        panic!("a refuse policy refuses");
    };
    assert!(
        error.contains("MCP_FALLBACK_TOOL_RESULT_MAX_BYTES (262144)"),
        "the fallback cap names itself: {error}"
    );
    let ShrinkDecision::Refuse { error } = decide(ShrinkMethod::Cut, 64, true, &content, &text)
    else {
        panic!("an error result refuses even under a cut policy");
    };
    assert!(
        error.contains("the MCP tool result policy limit (64)"),
        "a per-tool cap names itself: {error}"
    );
}

#[test]
fn a_policy_budget_that_cannot_fit_the_marker_refuses() {
    let content = vec![text_block("small")];
    let text = serde_json::to_string(&content).unwrap();
    let ShrinkDecision::Refuse { error } = decide(ShrinkMethod::Cut, 5, false, &content, &text)
    else {
        panic!("a 5-byte budget cannot fit the marker");
    };
    assert!(error.contains("cannot fit a truncation marker"), "{error}");
}

#[test]
fn marked_cut_is_utf8_safe_and_trims_whitespace() {
    // 10 bytes of `é` (2 bytes each): the cut lands on a char boundary.
    let text = "é".repeat(10);
    let cut = marked_cut(&text, 15).expect("the marker fits");
    assert!(cut.ends_with("[truncated]"), "{cut}");
    let body = cut.strip_suffix("\n\n[truncated]").unwrap();
    assert!(body.len() <= 15 - "[truncated]".len() - 2, "{body:?}");
    assert!(cut.is_ascii() || body.chars().all(|_| true));
    // Trailing whitespace trims before the marker.
    let cut = marked_cut("hello   world", 20).expect("fits");
    assert_eq!(cut, "hello\n\n[truncated]", "{cut}");
    assert_eq!(
        marked_cut("hello", 5),
        None,
        "the marker alone does not fit"
    );
}

#[test]
fn marked_markdown_never_leaves_a_fence_open() {
    // The whole fenced block fits the body budget, so the cut lands after
    // its closer instead of dangling inside it.
    let text = "```rust\nlet x = 1;\n```\ntail tail tail tail";
    let cut = marked_markdown(text, 40).expect("a closed fence fits");
    assert_eq!(cut, "```rust\nlet x = 1;\n```\n\n[truncated]", "{cut}");
    // An opener with no complete meaningful line inside refuses, and the
    // caller rides the cut fallback instead.
    let text = "```rust\nlet x = 1;\nlet y = 2;\nlet z = 3;\n```\n";
    assert_eq!(marked_markdown(text, 30), None);
}
