//! S1: working-line plan reporting. A reporter resolved from a `reportPlan`
//! envelope emits digest-proofed plan POSTs to the loopback receiver via
//! `OutletEmitter` after a registration round; the killed switch or
//! `reportPlan: false` yields none, and a repeated iteration submits once.

use crate::support;

use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use support::outlet_receiver::OutletReceiver;
use tessera::envelope::{Envelope, InferenceRoute, validate_envelope};
use tessera::generation::plan::{PlanHook, PlanReporter, RoundCall, ToolRound};
use tessera::outlet::{
    CallbackService, OutletRegistry, OutletStream, OutletTarget, StreamKnobs, StreamOpen,
};
use tokio_util::sync::CancellationToken;

const SECRET: &str = "plan-loopback-secret-0123456789";

async fn open_stream(
    url: &str,
    report_plan_enabled: bool,
    envelope_report_plan: Option<bool>,
) -> OutletStream {
    let mut registry = OutletRegistry::new(StreamKnobs {
        report_plan_enabled,
        attempts: 1,
        attempt_timeout: Duration::from_secs(2),
        backoff_base: Duration::from_millis(10),
        ..StreamKnobs::default()
    });
    registry.register(Arc::new(
        CallbackService::new(url, SECRET, true).with_plan_timeout(Duration::from_secs(2)),
    ));
    registry
        .open_stream(
            StreamOpen {
                user_id: "agent-1".into(),
                session_id: "web".into(),
                interface_id: "web".into(),
                attempt_id: "attempt-1".into(),
                target: OutletTarget::callback(),
                envelope_report_plan,
            },
            CancellationToken::new(),
        )
        .await
        .unwrap()
}

fn envelope(report_plan: Option<bool>) -> Envelope {
    let mut wire = json!({
        "v": 1,
        "userId": "agent-1",
        "interfaceId": "web",
        "outlet": {"service": "callback"},
        "prompt": "do the work",
        "generationId": "m-plan-1",
        "queuedAt": "2026-11-20T00:00:00.000Z"
    });
    if let Some(flag) = report_plan {
        wire["reportPlan"] = json!(flag);
    }
    validate_envelope(&wire, &[InferenceRoute::openrouter("a/b")]).unwrap()
}

fn reporter_for(stream: &OutletStream, envelope: &Envelope) -> PlanReporter {
    PlanReporter::new(
        stream.emitter(),
        envelope.user_id(),
        envelope.interface_id(),
        envelope.generation_id(),
        "attempt-1",
    )
}

/// One registration round: the model registered its working line.
fn register<'a>(args: &'a serde_json::Value, iteration: u64) -> (Vec<RoundCall<'a>>, u64) {
    (
        vec![RoundCall {
            name: "register_task",
            arguments: Some(args),
        }],
        iteration,
    )
}

fn round<'a>(
    calls: &'a [RoundCall<'a>],
    iteration: u64,
    blocked: bool,
    registered: bool,
    mcp_only: bool,
) -> ToolRound<'a> {
    ToolRound {
        iteration,
        calls,
        blocked,
        registered,
        registered_now: calls.iter().any(|call| call.name == "register_task"),
        mcp_only,
    }
}

fn submit(reporter: &PlanReporter, calls: &[RoundCall<'_>], iteration: u64) {
    reporter.on_tool_round(&round(calls, iteration, false, true, false));
}

fn submit_gated(
    reporter: &PlanReporter,
    calls: &[RoundCall<'_>],
    iteration: u64,
    blocked: bool,
    registered: bool,
    mcp_only: bool,
) {
    reporter.on_tool_round(&round(calls, iteration, blocked, registered, mcp_only));
}

#[tokio::test]
async fn report_plan_envelope_yields_plan_posts_at_the_loopback_receiver() {
    let receiver = OutletReceiver::start(SECRET).await;
    let env = envelope(None);
    let stream = open_stream(&receiver.url(), true, env.report_plan()).await;
    let reporter = reporter_for(&stream, &env);
    let args = json!({"description": "index the docs", "estimatedTurns": 5});
    let (calls, iteration) = register(&args, 1);
    submit(&reporter, &calls, iteration);
    let got = receiver.wait_for(1, Duration::from_secs(5)).await;
    assert_eq!(got.len(), 1, "one plan POST per reporting round");
    assert!(
        got[0].verified,
        "the plan POST carries a valid Digest proof"
    );
    assert_eq!(
        got[0].body,
        json!({
            "v": 1,
            "event": "working-lines",
            "ephemeral": true,
            "userId": "agent-1",
            "interfaceId": "web",
            "generationId": "m-plan-1",
            "attemptId": "attempt-1",
            "iteration": 1,
            "nextIteration": 2,
            "emittedAt": got[0].body["emittedAt"],
            "text": "index the docs",
            "sources": ["register_task"],
        })
    );
}

#[tokio::test]
async fn the_killed_switch_yields_no_plan_posts() {
    let receiver = OutletReceiver::start(SECRET).await;
    let env = envelope(None);
    let stream = open_stream(&receiver.url(), false, env.report_plan()).await;
    let reporter = reporter_for(&stream, &env);
    let args = json!({"description": "index the docs", "estimatedTurns": 5});
    let (calls, iteration) = register(&args, 1);
    submit(&reporter, &calls, iteration);
    let got = receiver.settle_quietly(Duration::from_millis(400)).await;
    assert!(got.is_empty(), "killed switch posts nothing: {got:?}");
}

#[tokio::test]
async fn report_plan_false_yields_no_plan_posts() {
    let receiver = OutletReceiver::start(SECRET).await;
    let env = envelope(Some(false));
    assert_eq!(env.report_plan(), Some(false));
    let stream = open_stream(&receiver.url(), true, env.report_plan()).await;
    let reporter = reporter_for(&stream, &env);
    let args = json!({"description": "index the docs", "estimatedTurns": 5});
    let (calls, iteration) = register(&args, 1);
    submit(&reporter, &calls, iteration);
    let got = receiver.settle_quietly(Duration::from_millis(400)).await;
    assert!(got.is_empty(), "opted-out push posts nothing: {got:?}");
}

#[tokio::test]
async fn a_repeated_iteration_submits_once() {
    let receiver = OutletReceiver::start(SECRET).await;
    let env = envelope(Some(true));
    let stream = open_stream(&receiver.url(), true, env.report_plan()).await;
    let reporter = reporter_for(&stream, &env);
    let args = json!({"description": "index the docs", "estimatedTurns": 5});
    let (calls, _) = register(&args, 1);
    submit(&reporter, &calls, 1);
    submit(&reporter, &calls, 1);
    submit(&reporter, &calls, 2);
    let got = receiver.wait_for(2, Duration::from_secs(5)).await;
    assert_eq!(got.len(), 2, "redelivered rounds resubmit nothing");
    let iterations: Vec<u64> = got
        .iter()
        .map(|callback| callback.body["iteration"].as_u64().unwrap_or_default())
        .collect();
    assert_eq!(iterations, vec![1, 2]);
}

#[tokio::test]
async fn a_long_tool_turn_emits_a_working_line_plan_event() {
    let receiver = OutletReceiver::start(SECRET).await;
    let env = envelope(Some(true));
    let stream = open_stream(&receiver.url(), true, env.report_plan()).await;
    let reporter = reporter_for(&stream, &env);
    let search = json!({"query": "rust async runtimes"});
    let fetch = json!({
        "method": "GET",
        "url": "https://x.test/changelog",
        "workingLines": "reading the changelog",
    });
    let calls = [
        RoundCall {
            name: "web_search",
            arguments: Some(&search),
        },
        RoundCall {
            name: "web_fetch",
            arguments: Some(&fetch),
        },
    ];
    submit(&reporter, &calls, 2);
    let got = receiver.wait_for(1, Duration::from_secs(5)).await;
    assert_eq!(got.len(), 1);
    assert!(
        got[0].verified,
        "the plan POST carries a valid Digest proof"
    );
    assert_eq!(got[0].body["iteration"], json!(2));
    assert_eq!(got[0].body["nextIteration"], json!(3));
    assert_eq!(
        got[0].body["text"],
        json!("Searching the web: rust async runtimes; reading the changelog")
    );
    assert_eq!(got[0].body["sources"], json!(["web_search", "web_fetch"]));
}

#[tokio::test]
async fn a_blocked_round_submits_nothing() {
    let receiver = OutletReceiver::start(SECRET).await;
    let env = envelope(None);
    let stream = open_stream(&receiver.url(), true, env.report_plan()).await;
    let reporter = reporter_for(&stream, &env);
    let search = json!({"query": "rust async runtimes"});
    let calls = [RoundCall {
        name: "web_search",
        arguments: Some(&search),
    }];
    submit_gated(&reporter, &calls, 1, true, false, false);
    let got = receiver.settle_quietly(Duration::from_millis(400)).await;
    assert!(got.is_empty(), "held rounds report no line: {got:?}");
}

#[tokio::test]
async fn an_unregistered_push_submits_nothing() {
    let receiver = OutletReceiver::start(SECRET).await;
    let env = envelope(None);
    let stream = open_stream(&receiver.url(), true, env.report_plan()).await;
    let reporter = reporter_for(&stream, &env);
    let args = json!({"description": "index the docs", "estimatedTurns": 5});
    let (calls, iteration) = register(&args, 1);
    submit_gated(&reporter, &calls, iteration, false, false, false);
    let got = receiver.settle_quietly(Duration::from_millis(400)).await;
    assert!(got.is_empty(), "no estimate backs the round: {got:?}");
}

#[tokio::test]
async fn unregistered_web_search_still_emits_working_line() {
    let receiver = OutletReceiver::start(SECRET).await;
    let env = envelope(None);
    let stream = open_stream(&receiver.url(), true, env.report_plan()).await;
    let reporter = reporter_for(&stream, &env);
    let search = json!({"query": "rust async runtimes"});
    let calls = [RoundCall {
        name: "web_search",
        arguments: Some(&search),
    }];
    submit_gated(&reporter, &calls, 1, false, false, false);
    let got = receiver.wait_for(1, Duration::from_secs(5)).await;
    assert_eq!(got.len(), 1);
    assert_eq!(
        got[0].body["text"],
        json!("Searching the web: rust async runtimes")
    );
    assert_eq!(got[0].body["sources"], json!(["web_search"]));
}

#[tokio::test]
async fn an_explicit_line_submits_only_for_mcp_only_rounds() {
    let receiver = OutletReceiver::start(SECRET).await;
    let env = envelope(None);
    let stream = open_stream(&receiver.url(), true, env.report_plan()).await;
    let reporter = reporter_for(&stream, &env);
    let text = json!({"text": "triaging the inbox now"});
    let calls = [
        RoundCall {
            name: "mcp_widget",
            arguments: Some(&json!({})),
        },
        RoundCall {
            name: "report_plan",
            arguments: Some(&text),
        },
    ];
    submit_gated(&reporter, &calls, 2, false, true, true);
    let got = receiver.wait_for(1, Duration::from_secs(5)).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].body["text"], json!("triaging the inbox now"));
    assert_eq!(got[0].body["sources"], json!(["report_plan"]));
}

#[tokio::test]
async fn an_explicit_line_stays_home_when_search_sourced_it() {
    let receiver = OutletReceiver::start(SECRET).await;
    let env = envelope(None);
    let stream = open_stream(&receiver.url(), true, env.report_plan()).await;
    let reporter = reporter_for(&stream, &env);
    let search = json!({"query": "rust async runtimes"});
    let text = json!({"text": "triaging the inbox now"});
    let calls = [
        RoundCall {
            name: "web_search",
            arguments: Some(&search),
        },
        RoundCall {
            name: "report_plan",
            arguments: Some(&text),
        },
    ];
    submit_gated(&reporter, &calls, 2, false, true, false);
    let got = receiver.wait_for(1, Duration::from_secs(5)).await;
    assert_eq!(got.len(), 1);
    assert_eq!(
        got[0].body["text"],
        json!("Searching the web: rust async runtimes")
    );
    assert_eq!(got[0].body["sources"], json!(["web_search"]));
}
