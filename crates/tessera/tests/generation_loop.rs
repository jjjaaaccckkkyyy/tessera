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
            &tessera::generation::plan::NoopPlanHook,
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

/// L3: tool output past the 1 MiB per-attempt budget clamps into a
/// budget-naming error observation and taints the call report.
#[tokio::test]
async fn oversized_tool_output_clamps_into_a_budget_error() {
    let server = mock_openai::start().await;
    struct Huge;
    impl ToolExecutor for Huge {
        async fn execute(&self, _call: &ToolCall) -> ToolOutcome {
            ToolOutcome::ok("x".repeat(2 * 1024 * 1024))
        }
    }
    let outcome = generator(server.base_url)
        .generate_with_tools(
            &spec("mock/register-then-answer"),
            &vec![ToolSpec {
                name: "register_task".into(),
                description: "register".into(),
                parameters: json!({"type": "object"}),
            }],
            &Huge,
            6,
            None::<&mut NoBoundary>,
            &tessera::generation::plan::NoopPlanHook,
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(outcome.tool_calls.len(), 1);
    assert!(
        outcome.tool_calls[0].is_error,
        "the oversized call taints its report: {:?}",
        outcome.tool_calls
    );
    let bodies = server.recorded.bodies().await;
    assert!(
        bodies.len() >= 2,
        "the clamped observation replays to the model: {bodies:?}"
    );
    let replay = bodies[1].to_string();
    assert!(
        replay.contains("tool_context_budget") || replay.contains("tool context budget"),
        "the model sees the budget error, not the 2 MiB blob: {}",
        &replay[..replay.len().min(400)]
    );
    assert!(
        !replay.contains(&"x".repeat(1024)),
        "the blob itself never replays"
    );
}

/// L4: one turn's calls dispatch concurrently, preserving order: the peak
/// in-flight count proves overlap, and the staggered sleeps prove the
/// reports still settle in declaration order.
#[tokio::test]
async fn a_batch_dispatches_concurrently_in_order() {
    let server = mock_openai::start().await;
    let count = Arc::new(AtomicUsize::new(0));
    let in_flight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    struct EchoId {
        count: Arc<AtomicUsize>,
        in_flight: Arc<AtomicUsize>,
        peak: Arc<AtomicUsize>,
    }
    impl ToolExecutor for EchoId {
        async fn execute(&self, call: &ToolCall) -> ToolOutcome {
            self.count.fetch_add(1, Ordering::SeqCst);
            // Peak overlap is the concurrency proof: wall clocks flake under
            // suite load, an in-flight counter does not. Staggered so the
            // second call finishes first; only order-preserving settlement
            // replays call_1 first.
            let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(cur, Ordering::SeqCst);
            if call.id == "call_1" {
                tokio::time::sleep(Duration::from_millis(400)).await;
            } else {
                tokio::time::sleep(Duration::from_millis(350)).await;
            }
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            ToolOutcome::ok(call.id.clone())
        }
    }
    let outcome = generator(server.base_url)
        .generate_with_tools(
            &spec("mock/two-calls-then-answer"),
            &lookup_tool(),
            &EchoId {
                count: count.clone(),
                in_flight: in_flight.clone(),
                peak: peak.clone(),
            },
            6,
            None::<&mut NoBoundary>,
            &tessera::generation::plan::NoopPlanHook,
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(outcome.text, "Both lookups done.");
    assert_eq!(count.load(Ordering::SeqCst), 2);
    assert_eq!(outcome.tool_calls.len(), 2);
    assert_eq!(
        peak.load(Ordering::SeqCst),
        2,
        "both calls overlap in flight"
    );
    let bodies = server.recorded.bodies().await;
    assert!(bodies.len() >= 2, "the batch replays to the model");
    let replay = bodies[1].to_string();
    let first = replay.find("call_1").expect("call_1 replays");
    let second = replay.find("call_2").expect("call_2 replays");
    assert!(first < second, "results settle in declaration order");
}

/// L5: the second request carries the turn hint with the completed count.
#[tokio::test]
async fn the_second_request_carries_the_turn_hint() {
    let server = mock_openai::start().await;
    let outcome = generator(server.base_url.clone())
        .generate_with_tools(
            &GenSpec {
                messages: vec![tessera::generation::Turn::system(
                    "Today is Friday, 2026-11-20.",
                )],
                ..spec("mock/register-then-answer")
            },
            &vec![ToolSpec {
                name: "register_task".into(),
                description: "register".into(),
                parameters: json!({"type": "object"}),
            }],
            &Counting {
                count: Arc::new(AtomicUsize::new(0)),
                answer: "ran".into(),
                sleep: Duration::ZERO,
            },
            6,
            None::<&mut NoBoundary>,
            &tessera::generation::plan::NoopPlanHook,
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(outcome.tool_turns, 1);
    let bodies = server.recorded.bodies().await;
    assert!(bodies.len() >= 2);
    let second = bodies[1].to_string();
    assert!(
        second.contains("Completed tool turns: 1") && second.contains("Suggested total: 6"),
        "request 2 carries the hint with correct counts: {}",
        &second[..second.len().min(600)]
    );
}

/// Plan hook: the loop fires the hook once per executed tool round with the
/// round's 1-based iteration and calls, and never on tool-free turns.
#[tokio::test]
async fn the_hook_fires_once_per_executed_round_with_its_calls() {
    use std::sync::Mutex;
    use tessera::generation::plan::{PlanHook, ToolRound};

    struct Recording {
        rounds: Mutex<Vec<(u64, Vec<(String, bool)>)>>,
    }
    impl PlanHook for Recording {
        fn on_tool_round(&self, round: &ToolRound<'_>) {
            self.rounds.lock().unwrap().push((
                round.iteration,
                round
                    .calls
                    .iter()
                    .map(|call| (call.name.to_owned(), call.arguments.is_some()))
                    .collect(),
            ));
        }
    }

    let server = mock_openai::start().await;
    let recording = Recording {
        rounds: Mutex::new(Vec::new()),
    };
    let outcome = generator(server.base_url.clone())
        .generate_with_tools(
            &spec("mock/calls-twice-then-answer"),
            &lookup_tool(),
            &Counting {
                count: Arc::new(AtomicUsize::new(0)),
                answer: "ran".into(),
                sleep: Duration::ZERO,
            },
            6,
            None::<&mut NoBoundary>,
            &recording,
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(outcome.text, "Done twice.");
    assert_eq!(
        *recording.rounds.lock().unwrap(),
        vec![
            (1, vec![("lookup".to_owned(), true)]),
            (2, vec![("lookup".to_owned(), true)]),
        ],
        "one hook call per executed round, in order"
    );

    let quiet = Recording {
        rounds: Mutex::new(Vec::new()),
    };
    generator(server.base_url)
        .generate_with_tools(
            &spec("mock/text"),
            &lookup_tool(),
            &Counting {
                count: Arc::new(AtomicUsize::new(0)),
                answer: "ran".into(),
                sleep: Duration::ZERO,
            },
            6,
            None::<&mut NoBoundary>,
            &quiet,
            |_| {},
        )
        .await
        .expect("a tool-free turn delivers");
    assert!(
        quiet.rounds.lock().unwrap().is_empty(),
        "tool-free turns never fire the hook"
    );
}
