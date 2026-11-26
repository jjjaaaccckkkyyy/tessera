//! L2: production tool-loop behavior at the `Generator` seam (the real loop
//! against the mock model): a terminal turn runs nothing and answers its
//! truncated text. Hermetic: the mock model stands in for OpenRouter.

mod support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use serde_json::json;
use support::mock_openai;
use tessera::generation::{
    BetweenTurns, Effort, GenSpec, Generator, OpenRouterConfig, ProviderRouting, ToolCall,
    ToolExecutor, ToolOutcome, ToolSpec,
};
fn generator(base_url: String) -> Generator {
    Generator::openrouter(OpenRouterConfig::new("sk-or-test").with_base_url(base_url))
}

fn spec(model: &str) -> GenSpec {
    GenSpec {
        model: model.into(),
        messages: vec![],
        prompt: "go".into(),
        temperature: 0.9,
        max_output_tokens: 3500,
        effort: Some(Effort::High),
        routing: ProviderRouting::default(),
        idle: Duration::from_secs(35),
    }
}

fn lookup_tool() -> Vec<ToolSpec> {
    vec![ToolSpec {
        name: "lookup".into(),
        description: "look things up".into(),
        parameters: json!({"type": "object"}),
    }]
}

/// Counts executions so the tests observe exactly how many calls ran.
struct Counting {
    count: Arc<AtomicUsize>,
    answer: String,
    sleep: Duration,
}

impl ToolExecutor for Counting {
    async fn execute(&self, call: &ToolCall) -> ToolOutcome {
        self.count.fetch_add(1, Ordering::SeqCst);
        if !self.sleep.is_zero() {
            tokio::time::sleep(self.sleep).await;
        }
        ToolOutcome::ok(format!("{}:{}", self.answer, call.name))
    }
}

struct NoBoundary;

impl BetweenTurns for NoBoundary {
    async fn between_turns(&mut self) -> Vec<tessera::generation::Turn> {
        Vec::new()
    }
}

/// L2: a turn cut off with finish `length` drops its tool calls and answers
/// the truncated text.
#[tokio::test]
async fn a_length_finish_runs_no_tool_calls_and_answers_truncated_text() {
    let server = mock_openai::start().await;
    let count = Arc::new(AtomicUsize::new(0));
    let outcome = generator(server.base_url)
        .generate_with_tools(
            &spec("mock/length-with-calls"),
            &lookup_tool(),
            &Counting {
                count: count.clone(),
                answer: "ran".into(),
                sleep: Duration::ZERO,
            },
            6,
            None::<&mut NoBoundary>,
            |_| {},
        )
        .await
        .expect("the terminal turn delivers");
    assert_eq!(outcome.text, "Partial answer, cut short");
    assert!(
        outcome.tool_calls.is_empty(),
        "no call executes on a terminal turn: {:?}",
        outcome.tool_calls
    );
    assert_eq!(outcome.tool_turns, 0);
    assert_eq!(count.load(Ordering::SeqCst), 0, "zero executions");
}
