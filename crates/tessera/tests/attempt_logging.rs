//! The attempt-start ambient line. Kept in its own test binary: tracing
//! caches callsite interest per process, and a thread-local subscriber set
//! while other tests hit the same callsites concurrently can miss events.

use std::io::Write;
use std::sync::{Arc, Mutex};

use serde_json::json;
use tessera::observability::{AttemptStart, Tracer};

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn start(ambient: Option<&serde_json::Value>) -> AttemptStart<'_> {
    AttemptStart {
        agent_id: "agent-ambient",
        interface_id: "web",
        agent_name: None,
        message_id: "m-ambient-1",
        message_text: "hello",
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
    let captured = Captured::default();
    let sink = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || sink.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let tracer = Tracer::disabled();
    let ambient = json!({"timezone": "Europe/Paris", "locale": "fr-FR"});
    let _attempt = tracer.begin_attempt(&start(Some(&ambient)));

    let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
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
    let captured = Captured::default();
    let sink = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || sink.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);

    let tracer = Tracer::disabled();
    let _attempt = tracer.begin_attempt(&start(None));

    let log = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    assert!(
        !log.contains("ambient-facts"),
        "ambient-free attempts stay silent, got:\n{log}"
    );
}
