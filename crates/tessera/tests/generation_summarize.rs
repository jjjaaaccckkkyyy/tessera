//! Bounded auxiliary-model summaries for over-cap tool results:
//! the summarizer answers within its caps and budget, and degrades to
//! `None` on empty input, zero caps, or over-cap text — so the caller
//! falls back to the cut preview.

mod support;

use support::mock_openai;
use tessera::generation::{Generator, SummaryRoute, ToolResultSummarizer};
use tessera::generation::{ProviderRouting, RouteService};

fn summarizer(base_url: &str) -> ToolResultSummarizer {
    ToolResultSummarizer::new(
        Generator::openrouter(
            tessera::generation::OpenRouterConfig::new("sk-or-test").with_base_url(base_url),
        ),
        SummaryRoute {
            service: RouteService::OpenRouter,
            model: "mock/text".into(),
            routing: ProviderRouting::default(),
            temperature: Some(0.9),
        },
    )
}

#[tokio::test]
async fn a_summary_answers_within_its_caps() {
    let server = mock_openai::start().await;
    let summary = summarizer(&server.base_url)
        .summarize("a very long tool result", None, None)
        .await
        .expect("the mock answers text");
    assert_eq!(summary, "Hello world");
    let (_, body) = server.recorded.last().await;
    let messages = body["messages"].as_array().expect("chat messages ride");
    assert_eq!(
        messages.len(),
        2,
        "system instruction plus human input: {body}"
    );
    let system = &messages[0]["content"];
    let system_text = system
        .as_str()
        .or_else(|| {
            system
                .as_array()?
                .iter()
                .find_map(|part| part.get("text")?.as_str())
        })
        .expect("system instruction rides as text");
    assert_eq!(system_text, tessera::generation::SUMMARY_INSTRUCTIONS);
    assert!(
        messages[1]["content"]
            .as_str()
            .is_some_and(|input| input.contains("a very long tool result")),
        "the source rides the human message: {body}"
    );
    assert_eq!(
        body["max_tokens"], 384,
        "the output cap rides max_tokens: {body}"
    );
}

#[tokio::test]
async fn empty_and_zero_capped_summaries_degrade_to_none() {
    let server = mock_openai::start().await;
    let summarizer = summarizer(&server.base_url);
    assert_eq!(summarizer.summarize("", None, None).await, None);
    assert_eq!(
        summarizer
            .summarize("a very long tool result", Some(0), None)
            .await,
        None
    );
    assert_eq!(
        summarizer
            .summarize("a very long tool result", None, Some(0))
            .await,
        None
    );
}

#[tokio::test]
async fn an_over_cap_summary_text_degrades_to_none() {
    let server = mock_openai::start().await;
    // The mock always answers "Hello world" (11 bytes): a cap under that
    // refuses the text so the caller rides the cut fallback.
    assert_eq!(
        summarizer(&server.base_url)
            .summarize("a very long tool result", Some(10), None)
            .await,
        None
    );
}

#[tokio::test]
async fn an_overlong_source_is_cut_to_the_input_cap() {
    let server = mock_openai::start().await;
    let source = "x".repeat(20_000);
    let summary = summarizer(&server.base_url)
        .summarize(&source, None, None)
        .await
        .expect("the cut input still summarizes");
    assert_eq!(summary, "Hello world");
    let (_, body) = server.recorded.last().await;
    let input = body["messages"][1]["content"]
        .as_str()
        .expect("human input rides");
    assert!(
        input.len() <= 16_384 && input.ends_with("[truncated]"),
        "the 20 KiB source is cut to the 16 KiB input cap: {} bytes",
        input.len()
    );
}
