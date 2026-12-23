//! L2: production tool-loop behavior at the `Generator` seam (the real loop
//! against the mock model): a terminal turn runs nothing and answers its
//! truncated text. Hermetic: the mock model stands in for OpenRouter.

use crate::support;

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
    BetweenTurns, Effort, GenSpec, Generator, OpenRouterConfig, ProviderRouting, RouteService,
    ToolCall, ToolExecutor, ToolOutcome, ToolSpec,
};
fn generator(base_url: String) -> Generator {
    Generator::openrouter(OpenRouterConfig::new("sk-or-test").with_base_url(base_url))
}

fn spec(model: &str) -> GenSpec {
    GenSpec {
        service: RouteService::OpenRouter,
        model: model.into(),
        messages: vec![],
        prompt: "go".into(),
        prompt_parts: Vec::new(),
        temperature: Some(0.9),
        max_output_tokens: Some(3500),
        effort: Some(Effort::High),
        routing: ProviderRouting::default(),
        idle: Duration::from_secs(35),
        session_id: None,
        cache_anchors: None,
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
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/length-with-calls"),

                tools: &lookup_tool(),

                executor: &Counting {
                    count: count.clone(),

                    answer: "ran".into(),

                    sleep: Duration::ZERO,
                },

                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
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
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/calls-twice-then-answer"),

                tools: &[ToolSpec {
                    name: "lookup".into(),

                    description: "look things up".into(),

                    parameters: json!({"type": "object"}),
                }],

                executor: &Huge,

                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(outcome.tool_calls.len(), 2);
    assert!(
        outcome.tool_calls.iter().all(|call| !call.ok),
        "the oversized calls taint their reports: {:?}",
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
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/two-calls-then-answer"),

                tools: &lookup_tool(),

                executor: &EchoId {
                    count: count.clone(),

                    in_flight: in_flight.clone(),

                    peak: peak.clone(),
                },

                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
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
            tessera::generation::GenerateWithToolsParams {
                spec: &GenSpec {
                    messages: vec![tessera::generation::Turn::system(
                        "Current time (UTC): 2026-11-20T00:00:00.000Z.",
                    )],

                    ..spec("mock/register-then-answer")
                },

                tools: &[
                    ToolSpec {
                        name: "register_task".into(),

                        description: "register".into(),

                        parameters: json!({"type": "object"}),
                    },
                    ToolSpec {
                        name: "web_search".into(),

                        description: "search".into(),

                        parameters: json!({"type": "object"}),
                    },
                ],

                executor: &Counting {
                    count: Arc::new(AtomicUsize::new(0)),

                    answer: "ran".into(),

                    sleep: Duration::ZERO,
                },

                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(
        outcome.tool_turns, 1,
        "the first batch with registration plus work counts one turn"
    );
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

    type RecordedRounds = Vec<(u64, Vec<(String, bool)>)>;
    struct Recording {
        rounds: Mutex<RecordedRounds>,
        executed: Arc<AtomicUsize>,
    }
    impl PlanHook for Recording {
        fn on_tool_round(&self, round: &ToolRound<'_>) {
            assert_eq!(
                self.executed.load(Ordering::SeqCst) as u64,
                round.iteration - 1,
                "submit progress before dispatching this round"
            );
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
        executed: Arc::new(AtomicUsize::new(0)),
    };
    let outcome = generator(server.base_url.clone())
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/calls-twice-then-answer"),

                tools: &lookup_tool(),

                executor: &Counting {
                    count: recording.executed.clone(),

                    answer: "ran".into(),

                    sleep: Duration::ZERO,
                },

                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &recording,
            },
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
        executed: Arc::new(AtomicUsize::new(0)),
    };
    generator(server.base_url)
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/text"),

                tools: &lookup_tool(),

                executor: &Counting {
                    count: Arc::new(AtomicUsize::new(0)),

                    answer: "ran".into(),

                    sleep: Duration::ZERO,
                },

                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &quiet,
            },
            |_| {},
        )
        .await
        .expect("a tool-free turn delivers");
    assert!(
        quiet.rounds.lock().unwrap().is_empty(),
        "tool-free turns never fire the hook"
    );
}

/// The per-turn hint lands after the ambient time header with the
/// place/facts suffix kept behind it, and only when tools are offered:
/// tool-free requests carry the ambient block untouched.
#[tokio::test]
async fn the_hint_rides_on_the_human_message_only_when_tools_are_offered() {
    let server = mock_openai::start().await;
    let mut offered = spec("mock/text");
    offered.messages = vec![tessera::generation::Turn::system("core")];
    generator(server.base_url.clone())
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &offered,
                tools: &lookup_tool(),
                executor: &Counting {
                    count: Arc::new(AtomicUsize::new(0)),
                    answer: "ran".into(),
                    sleep: Duration::ZERO,
                },
                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,
                    max_steps: 17,
                    compaction_enabled: false,
                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },
                boundary: None::<&mut NoBoundary>,
                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the tool-bound turn delivers");
    let (_, with_tools) = server.recorded.last().await;
    let messages = with_tools["messages"].as_array().unwrap();
    assert_eq!(messages[0]["role"], "system");
    assert_eq!(
        messages[0]["content"],
        json!([{"type": "text", "text": "core"}])
    );
    let last = messages.last().unwrap();
    assert_eq!(last["role"], "user");
    let parts = last["content"]
        .as_array()
        .expect("user content becomes parts with hint");
    assert_eq!(
        parts.last().unwrap(),
        &json!({
            "type": "text",
            "text": r#"<system-reminder type="runtime-turn-hint">Completed tool turns: 0. Suggested total: 6.</system-reminder>"#
        })
    );

    let mut bare = spec("mock/text");
    bare.messages = vec![tessera::generation::Turn::system("core")];
    generator(server.base_url)
        .generate(&bare, |_| {})
        .await
        .expect("the tool-free turn delivers");
    let (_, tool_free) = server.recorded.last().await;
    assert!(
        !tool_free.to_string().contains("runtime-turn-hint"),
        "tool-free requests carry no turn hint"
    );
}

/// The advisory suggestion never stops the loop, but the recursion step
/// bound fails it permanent: two tool rounds with one allowed step errors.
#[tokio::test]
async fn the_step_bound_fails_past_it_while_the_hint_alone_never_stops() {
    let server = mock_openai::start().await;
    let err = generator(server.base_url.clone())
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/calls-twice-then-answer"),

                tools: &lookup_tool(),

                executor: &Counting {
                    count: Arc::new(AtomicUsize::new(0)),

                    answer: "ran".into(),

                    sleep: Duration::ZERO,
                },

                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 1,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect_err("the second round exceeds the step bound");
    assert!(
        err.to_string().contains("recursion limit exceeded"),
        "the bound fails the attempt: {err}"
    );
    assert!(
        !err.is_retryable(),
        "the bound is permanent, not a fallback leg"
    );
}

/// Registration-only batches never advance the reported turn count.
#[tokio::test]
async fn a_registration_only_batch_consumes_no_turn() {
    let server = mock_openai::start().await;
    let outcome = generator(server.base_url)
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/register-then-answer"),

                tools: &[ToolSpec {
                    name: "register_task".into(),

                    description: "register".into(),

                    parameters: json!({"type": "object"}),
                }],

                executor: &Counting {
                    count: Arc::new(AtomicUsize::new(0)),

                    answer: "ran".into(),

                    sleep: Duration::ZERO,
                },

                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(
        outcome.tool_turns, 0,
        "registration-only batches do not count: {:?}",
        outcome.tool_calls
    );
}

/// An expired attempt deadline mid-batch fails the attempt retryable with
/// the pre-round progress, instead of reporting an error observation.
#[tokio::test]
async fn a_mid_batch_deadline_resumes_instead_of_reporting() {
    struct Wedged;
    impl ToolExecutor for Wedged {
        async fn execute(&self, _call: &ToolCall) -> ToolOutcome {
            ToolOutcome::deadline("the attempt deadline expired during the call")
        }
    }
    let server = mock_openai::start().await;
    let err = generator(server.base_url)
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/calls-twice-then-answer"),

                tools: &lookup_tool(),

                executor: &Wedged,

                task_gate: None,
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect_err("the deadline fails the attempt");
    assert!(err.is_retryable(), "the deadline is retryable: {err}");
    assert!(
        err.to_string().contains("after 0 tool turns"),
        "the failed round never counted: {err}"
    );
}

/// The first-batch gate is batch-atomic: a registration plus work executes
/// together, a lone registration skips, a repeat registration errors alone,
/// and unregistered work holds with the batch error until acceptance.
#[tokio::test]
async fn the_first_batch_gate_holds_and_releases_atomically() {
    use std::sync::Mutex;
    use tessera::generation::ToolCall;

    struct GateStub {
        accepted: AtomicUsize,
        ran: Mutex<Vec<String>>,
    }
    impl tessera::generation::TaskGate for GateStub {
        fn registration_available(&self) -> bool {
            true
        }
        fn task_accepted(&self) -> bool {
            self.accepted.load(Ordering::SeqCst) > 0
        }
    }
    impl tessera::generation::ToolExecutor for GateStub {
        async fn execute(&self, call: &ToolCall) -> ToolOutcome {
            self.ran.lock().unwrap().push(call.name.clone());
            if call.name == "register_task" {
                let valid = call
                    .arguments
                    .get("description")
                    .and_then(|text| text.as_str())
                    .is_some_and(|text| !text.trim().is_empty())
                    && call
                        .arguments
                        .get("estimatedTurns")
                        .and_then(|turns| turns.as_u64())
                        .is_some_and(|turns| turns > 0);
                if valid {
                    self.accepted.store(1, Ordering::SeqCst);
                    return ToolOutcome::ok(r#"{"registered":true}"#);
                }
                return ToolOutcome::error("invalid register_task arguments");
            }
            ToolOutcome::ok("done")
        }
    }

    let server = mock_openai::start().await;
    let stub = GateStub {
        accepted: AtomicUsize::new(0),
        ran: Mutex::new(Vec::new()),
    };
    let tools = vec![
        tessera::generation::plan::report_plan_tool_spec(),
        ToolSpec {
            name: "register_task".into(),
            description: "register".into(),
            parameters: json!({"type": "object"}),
        },
        ToolSpec {
            name: "web_search".into(),
            description: "search".into(),
            parameters: json!({"type": "object"}),
        },
    ];
    let outcome = generator(server.base_url)
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/gate-probe"),

                tools: &tools,

                executor: &stub,

                task_gate: Some(&stub),
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(outcome.text, "Gated and done.");
    for (index, body) in server.recorded.bodies().await.iter().enumerate() {
        let offered: Vec<_> = body["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["function"]["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            offered.contains(&"register_task"),
            index == 0,
            "{offered:?}"
        );
        assert_eq!(offered.contains(&"report_plan"), index > 0, "{offered:?}");
        assert!(offered.contains(&"web_search"));
    }
    // Round one ran registration plus work together; round two's repeat
    // registration errored alone; round three's accepted work ran.
    assert_eq!(
        *stub.ran.lock().unwrap(),
        vec!["register_task", "web_search", "web_search"],
        "re-registration never executes, accepted work does"
    );
    assert_eq!(outcome.tool_turns, 2, "both substantive rounds count");
    let repeat = &outcome.tool_calls[2];
    assert_eq!(repeat.tool, "register_task");
    assert!(!repeat.ok, "the repeat registration errors: {repeat:?}");
}

/// Unregistered work holds: with the seam wired and nothing accepted, the
/// whole batch takes the batch error and nothing executes.
#[tokio::test]
async fn unregistered_batches_take_the_batch_error_and_run_nothing() {
    use tessera::generation::ToolCall;

    struct Closed;
    impl tessera::generation::TaskGate for Closed {
        fn registration_available(&self) -> bool {
            true
        }
        fn task_accepted(&self) -> bool {
            false
        }
    }
    impl tessera::generation::ToolExecutor for Closed {
        async fn execute(&self, _call: &ToolCall) -> ToolOutcome {
            panic!("blocked batches execute nothing")
        }
    }
    let server = mock_openai::start().await;
    let outcome = generator(server.base_url)
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/search-then-answer"),

                tools: &[ToolSpec {
                    name: "web_search".into(),

                    description: "search".into(),

                    parameters: json!({"type": "object"}),
                }],

                executor: &Closed,

                task_gate: Some(&Closed),
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the loop answers after the held batch");
    assert_eq!(outcome.tool_turns, 0, "held batches do not count");
    assert!(
        outcome.tool_calls.iter().all(|call| !call.ok),
        "every held call takes the batch error: {:?}",
        outcome.tool_calls
    );
}

/// A registration-only batch executes nothing: its call takes the skipped
/// observation and the accompanying text answers the attempt.
#[tokio::test]
async fn lone_registration_with_text_answers_without_executing() {
    use tessera::generation::ToolCall;

    struct Closed;
    impl tessera::generation::TaskGate for Closed {
        fn registration_available(&self) -> bool {
            true
        }
        fn task_accepted(&self) -> bool {
            false
        }
    }
    impl tessera::generation::ToolExecutor for Closed {
        async fn execute(&self, _call: &ToolCall) -> ToolOutcome {
            panic!("lone registrations execute nothing")
        }
    }
    let server = mock_openai::start().await;
    let outcome = generator(server.base_url)
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/register-only-then-answer"),

                tools: &[ToolSpec {
                    name: "register_task".into(),

                    description: "register".into(),

                    parameters: json!({"type": "object"}),
                }],

                executor: &Closed,

                task_gate: Some(&Closed),
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the loop answers");
    assert_eq!(outcome.text, "Registering first.");
    assert_eq!(outcome.tool_turns, 0, "skipped work counts no turn");
    assert_eq!(outcome.tool_calls.len(), 1);
    assert!(
        outcome.tool_calls[0].ok,
        "the skipped registration is not an error: {:?}",
        outcome.tool_calls[0]
    );
}

/// An empty registration-only turn re-prompts with no tools bound, and a
/// recovery that calls tools anyway fails the attempt permanent.
#[tokio::test]
async fn empty_lone_registration_recovers_without_tools() {
    use tessera::generation::ToolCall;

    struct Closed;
    impl tessera::generation::TaskGate for Closed {
        fn registration_available(&self) -> bool {
            true
        }
        fn task_accepted(&self) -> bool {
            false
        }
    }
    impl tessera::generation::ToolExecutor for Closed {
        async fn execute(&self, _call: &ToolCall) -> ToolOutcome {
            panic!("lone registrations execute nothing")
        }
    }
    let server = mock_openai::start().await;
    let outcome = generator(server.base_url)
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/register-only-empty-then-answer"),

                tools: &[ToolSpec {
                    name: "register_task".into(),

                    description: "register".into(),

                    parameters: json!({"type": "object"}),
                }],

                executor: &Closed,

                task_gate: Some(&Closed),
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the recovery answers");
    assert_eq!(outcome.text, "Recovered and done.");
    let bodies = server.recorded.bodies().await;
    assert!(bodies.len() >= 2, "the recovery re-prompts: {bodies:?}");
    let second = bodies[1].to_string();
    assert!(
        !second.contains("\"tools\""),
        "the recovery binds no tools: {second:?}"
    );
}

/// A recovery that calls tools anyway fails the attempt permanent.
#[tokio::test]
async fn recovery_tool_calls_fail_permanent() {
    use tessera::generation::ToolCall;

    struct Closed;
    impl tessera::generation::TaskGate for Closed {
        fn registration_available(&self) -> bool {
            true
        }
        fn task_accepted(&self) -> bool {
            false
        }
    }
    impl tessera::generation::ToolExecutor for Closed {
        async fn execute(&self, _call: &ToolCall) -> ToolOutcome {
            panic!("recovery calls fail before executing anything")
        }
    }
    let server = mock_openai::start().await;
    let error = generator(server.base_url)
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/answer-only-violation"),

                tools: &[
                    ToolSpec {
                        name: "register_task".into(),

                        description: "register".into(),

                        parameters: json!({"type": "object"}),
                    },
                    ToolSpec {
                        name: "web_search".into(),

                        description: "search".into(),

                        parameters: json!({"type": "object"}),
                    },
                ],

                executor: &Closed,

                task_gate: Some(&Closed),
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect_err("recovery tool calls fail the attempt");
    assert!(
        matches!(
            error.as_ref(),
            tessera::generation::GenError::Provider {
                retryable: false,
                ..
            }
        ),
        "the violation is permanent: {error:?}"
    );
    assert!(
        error
            .to_string()
            .contains("answer-only recovery must not call tools"),
        "the violation carries the source message: {error:?}"
    );
}

/// An explicit `report_plan` line is accepted only for backed MCP-only
/// rounds: the first valid call reports accepted while the working tool
/// runs beside it.
#[tokio::test]
async fn explicit_report_lines_accept_for_backed_mcp_only_rounds() {
    use tessera::generation::ToolCall;

    struct Backed;
    impl tessera::generation::TaskGate for Backed {
        fn registration_available(&self) -> bool {
            true
        }
        fn task_accepted(&self) -> bool {
            true
        }
    }
    impl tessera::generation::ToolExecutor for Backed {
        async fn execute(&self, call: &ToolCall) -> ToolOutcome {
            if call.name == "report_plan" {
                return ToolOutcome::ok(
                    r#"{"status":"skipped","reason":"no MCP-only work requiring a working line"}"#,
                );
            }
            ToolOutcome::ok("widget ran")
        }
    }
    let server = mock_openai::start().await;
    let outcome = generator(server.base_url)
        .generate_with_tools(
            tessera::generation::GenerateWithToolsParams {
                spec: &spec("mock/mcp-report-then-answer"),

                tools: &[
                    ToolSpec {
                        name: "mcp_widget".into(),

                        description: "work".into(),

                        parameters: json!({"type": "object"}),
                    },
                    tessera::generation::plan::report_plan_tool_spec(),
                ],

                executor: &Backed,

                task_gate: Some(&Backed),
                limits: tessera::generation::LoopLimits {
                    hint_turns: 6,

                    max_steps: 17,

                    compaction_enabled: false,

                    compaction_token_threshold:
                        tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
                    compaction_keep_messages:
                        tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
                    compaction_summary_target_tokens:
                        tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
                    compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
                    compaction_routes: None,
                },

                boundary: None::<&mut NoBoundary>,

                hook: &tessera::generation::plan::NoopPlanHook,
            },
            |_| {},
        )
        .await
        .expect("the loop delivers");
    assert_eq!(outcome.text, "Reported and done.");
    let line = outcome
        .tool_calls
        .iter()
        .find(|call| call.tool == "report_plan")
        .expect("report_plan reports");
    assert!(line.ok, "the explicit line accepts: {line:?}");
    // The accepted observation replays to the model on the next request.
    let bodies = server.recorded.bodies().await;
    assert!(bodies.len() >= 2, "the round replays: {bodies:?}");
    let replay = bodies[1].to_string();
    assert!(
        replay.contains("{\\\"status\\\":\\\"accepted\\\"}"),
        "the accepted observation rides the replay: {replay:?}"
    );
}
