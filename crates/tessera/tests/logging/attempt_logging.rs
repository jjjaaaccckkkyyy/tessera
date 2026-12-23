//! The attempt-start ambient line. Kept in its own test binary because `log`
//! installs one global logger per process.

use crate::support;

use serde_json::json;
use tessera::observability::{AttemptStart, LogFormat, Tracer};

fn start(ambient: Option<&serde_json::Value>) -> AttemptStart<'_> {
    AttemptStart {
        agent_id: "agent-ambient",
        session_id: "web",
        interface_id: "web",
        outlet_service: "sse",
        agent_name: None,
        generation_id: "m-ambient-1",
        prompt: "hello",
        ambient,
        system_message: None,
        attachments: None,
        model: "operator/default",
        routing: None,
        inference: None,
        attempt: 1,
        parent: None,
    }
}

#[test]
fn an_attempt_with_ambient_logs_the_carried_facts_at_start() {
    let capture = support::log_capture::LogCapture::start_sync("debug", LogFormat::Text);

    let tracer = Tracer::disabled();
    let ambient = json!({"timezone": "Europe/Paris", "locale": "fr-FR"});
    let _attempt = tracer.begin_attempt(&start(Some(&ambient)));

    let log = capture.snapshot();
    let line = log
        .lines()
        .find(|l| l.contains("ambient-facts"))
        .unwrap_or_else(|| panic!("no ambient-facts line in:\n{log}"));
    assert!(line.contains("m-ambient-1"), "{line}");
    assert!(line.contains("agent-ambient"), "{line}");
    assert!(line.contains("Europe/Paris"), "{line}");
}

#[test]
fn an_attempt_without_ambient_logs_no_facts_line() {
    let capture = support::log_capture::LogCapture::start_sync("debug", LogFormat::Text);

    let tracer = Tracer::disabled();
    let _attempt = tracer.begin_attempt(&start(None));

    let log = capture.snapshot();
    assert!(
        !log.contains("ambient-facts"),
        "ambient-free attempts stay silent, got:\n{log}"
    );
}
