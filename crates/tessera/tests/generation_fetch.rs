//! T12: the fetch ring — `off` unbinds, unset follows the operator
//! default, methods narrow with a WARN, and over-cap asks clamp with one WARN.
//! Failing first: `bind_fetch`, limits, HTML extraction, and the engine.

mod support;

use serde_json::{Value, json};
use tessera::envelope::{InferenceRoute, validate_envelope};
use tessera::generation::fetch::{
    FetchConfig, bind_fetch, extract_html_text, normalize_hostname, valid_working_lines,
};

fn fetch_config() -> FetchConfig {
    FetchConfig {
        bundle_enabled: true,
        methods: vec!["POST".into(), "PUT".into(), "DELETE".into()],
        max_hops: 8,
        timeout_ms: 8_000,
        max_response_bytes: 5_242_880,
        domain_blocklist: vec![],
        domain_allowlist: vec![],
        domain_allowlist_mode: false,
        skip_ssrf_check_for_allowed_hosts: false,
        signer: "none".into(),
        signer_key_ref: None,
    }
}

fn envelope(wire: Value) -> tessera::envelope::Envelope {
    validate_envelope(&wire, &[InferenceRoute::openrouter("operator/default")]).unwrap()
}

fn base(message_id: &str) -> Value {
    json!({
        "v": 1, "agentId": "agent-t12", "agentName": "Atlas", "interfaceId": "web",
        "messageText": "read this page", "messageId": message_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
    })
}

fn with_fetch(message_id: &str, fetch: Value) -> tessera::envelope::Envelope {
    let mut wire = base(message_id);
    wire["fetch"] = fetch;
    envelope(wire)
}

#[test]
fn off_unbinds_even_with_methods_set() {
    let env = with_fetch("m-off", json!({"off": true, "methods": ["POST"]}));
    let (bound, _) = bind_fetch(&fetch_config(), &env);
    assert!(bound.is_none(), "off:true unbinds, methods or not");
}

#[test]
fn an_unset_fetch_follows_the_operator_default() {
    let (bound, warnings) = bind_fetch(&fetch_config(), &envelope(base("m-bundle-on")));
    let bound = bound.expect("bundle on binds the default fetch");
    assert_eq!(bound.methods, vec!["GET", "HEAD", "POST", "PUT", "DELETE"]);
    assert_eq!(
        (bound.max_hops, bound.timeout_ms, bound.max_response_bytes),
        (8, 8_000, 5_242_880)
    );
    assert!(warnings.is_empty());
    let mut closed = fetch_config();
    closed.bundle_enabled = false;
    let (bound, _) = bind_fetch(&closed, &envelope(base("m-bundle-off")));
    assert!(bound.is_none(), "bundle off suppresses implicit fetch");

    let env = with_fetch("m-explicit", json!({}));
    let (bound, _) = bind_fetch(&closed, &env);
    assert!(bound.is_some(), "an explicit fetch field still binds");
}

#[test]
fn explicit_methods_narrow_and_unauthorized_verbs_warn_and_drop() {
    let env = with_fetch("m-methods", json!({"methods": ["post", "BREW", "GET"]}));
    let (bound, warnings) = bind_fetch(&fetch_config(), &env);
    let bound = bound.expect("the floor survives");
    assert_eq!(bound.methods, vec!["GET", "HEAD", "POST"]);
    assert_eq!(warnings.len(), 1, "one WARN for the refused verb");
    assert!(warnings[0].message.contains("BREW"));
}

#[test]
fn over_cap_asks_log_one_warning_and_clamp() {
    let env = with_fetch(
        "m-over",
        json!({"maxHops": 99, "timeoutMs": 99_000, "maxResponseBytes": 99_999_999}),
    );
    let (bound, warnings) = bind_fetch(&fetch_config(), &env);
    let bound = bound.expect("over-cap clamps, never fails");
    assert_eq!(
        (bound.max_hops, bound.timeout_ms, bound.max_response_bytes),
        (8, 8_000, 5_242_880)
    );
    assert_eq!(warnings.len(), 1, "one WARN covers every clamped knob");
}

#[test]
fn under_cap_overrides_ride_and_silent_pushes_take_operator_caps() {
    let env = with_fetch(
        "m-under",
        json!({"maxHops": 2, "timeoutMs": 500, "maxResponseBytes": 2048}),
    );
    let (bound, warnings) = bind_fetch(&fetch_config(), &env);
    let bound = bound.unwrap();
    assert_eq!(
        (bound.max_hops, bound.timeout_ms, bound.max_response_bytes),
        (2, 500, 2048)
    );
    assert!(warnings.is_empty());

    let (silent, _) = bind_fetch(&fetch_config(), &envelope(base("m-silent")));
    let silent = silent.unwrap();
    assert_eq!(
        (
            silent.max_hops,
            silent.timeout_ms,
            silent.max_response_bytes
        ),
        (8, 8_000, 5_242_880)
    );
}

#[test]
fn a_lowered_operator_knob_re_caps_the_push() {
    let mut config = fetch_config();
    config.max_hops = 2;
    let env = with_fetch("m-recap", json!({"maxHops": 5}));
    let (bound, warnings) = bind_fetch(&config, &env);
    assert_eq!(bound.unwrap().max_hops, 2);
    assert_eq!(warnings.len(), 1);
}

#[test]
fn hostnames_normalize_case_and_trailing_dots_away() {
    assert_eq!(normalize_hostname("  Example.COM... "), "example.com");
    assert_eq!(normalize_hostname("localhost"), "localhost");
    assert_eq!(normalize_hostname(""), "");
}

#[test]
fn html_extraction_strips_chrome_and_decodes_entities() {
    let text = extract_html_text(
        "<html><head><title>t</title><style>.x{}</style></head><body>\
         <!-- gone --><h1>Fish &amp; Chips</h1>\
         <p>First&#32;line<br>second &mdash; &#x41;</p>\
         <script>alert(1)</script></body></html>",
    );
    assert!(text.contains("Fish & Chips"), "entities decode: {text}");
    assert!(text.contains("First line"), "blocks break: {text}");
    assert!(text.contains("second — A"), "mdash and hex decode: {text}");
    assert!(!text.contains("alert"), "scripts strip");
    assert!(!text.contains("gone"), "comments strip");
    assert!(!text.contains('<'), "no tags survive");
}

#[test]
fn working_lines_require_short_user_facing_text() {
    assert!(valid_working_lines("Reading the cited page"));
    assert!(!valid_working_lines(""));
    assert!(!valid_working_lines("   "));
    assert!(!valid_working_lines(&"word ".repeat(16)));
    assert!(valid_working_lines(&"word ".repeat(15)));
    assert!(!valid_working_lines(&"x".repeat(1025)));
    assert!(valid_working_lines(&"x".repeat(1024)));
}

#[test]
fn the_tool_definition_names_the_single_request_contract() {
    let definition = tessera::generation::fetch::fetch_tool_definition();
    assert_eq!(definition["function"]["name"], json!("web_fetch"));
    let required = definition["function"]["parameters"]["required"].clone();
    assert!(required.as_array().unwrap().contains(&json!("method")));
    assert!(required.as_array().unwrap().contains(&json!("url")));
    assert!(
        required
            .as_array()
            .unwrap()
            .contains(&json!("workingLines"))
    );
    assert!(
        !definition["function"]["description"]
            .as_str()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn search_tool_definitions_flip_on_the_content_ask() {
    let snippet = tessera::generation::search::search_tool_definition(false);
    let content = tessera::generation::search::search_tool_definition(true);
    assert_eq!(snippet["function"]["name"], json!("web_search"));
    assert_eq!(content["function"]["name"], json!("web_search"));
    assert_ne!(
        snippet["function"]["description"], content["function"]["description"],
        "the content variant teaches page bodies"
    );
}

/// U1: the production path binds the push's fetch ask and executes through
/// the guarded engine. Loopback targets refuse at the SSRF chain, so no
/// request touches the network.
mod production {
    use super::{FetchConfig, base, envelope};
    use serde_json::{Value, json};
    use tessera::drain::{GenerationResponder, Responder};
    use tessera::generation::{Effort, GenerationConfig, Generator, OpenRouterConfig};

    fn test_fetch_config() -> FetchConfig {
        FetchConfig {
            bundle_enabled: true,
            methods: vec!["GET".into(), "HEAD".into()],
            max_hops: 3,
            timeout_ms: 2_000,
            max_response_bytes: 65_536,
            domain_blocklist: vec![],
            domain_allowlist: vec![],
            domain_allowlist_mode: false,
            skip_ssrf_check_for_allowed_hosts: false,
            signer: "none".into(),
            signer_key_ref: None,
        }
    }

    fn generation_config() -> GenerationConfig {
        GenerationConfig {
            effort_default: Effort::High,
            effort_max: Effort::Max,
            max_output_tokens: 3500,
            temperature: 0.9,
            timeout_ms: 60_000,
            idle_timeout_ms: 35_000,
            total_ceiling_ms: 115_000,
            recursion_limit: 17,
            has_openrouter_key: true,
        }
    }

    fn fetch_push(message_id: &str) -> tessera::envelope::Envelope {
        let mut wire = base(message_id);
        wire["fetch"] = json!({});
        wire["inference"] = json!([{"service": "openrouter", "model": "mock/fetch-then-answer"}]);
        envelope(wire)
    }

    #[tokio::test]
    async fn a_fetch_ask_gets_web_fetch_on_the_production_path() {
        let server = super::support::mock_openai::start().await;
        let responder = GenerationResponder::new(
            Generator::openrouter(
                OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url.clone()),
            ),
            generation_config(),
        )
        .with_fetch(test_fetch_config());
        let reply = responder
            .respond(
                &fetch_push("m-prod-fetch"),
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .expect("a fetch push delivers");
        assert_eq!(reply.reply_text, "Fetched and done.");
        let bodies = server.recorded.bodies().await;
        assert_eq!(
            bodies.len(),
            2,
            "one tool round, then the answer: {bodies:?}"
        );
        for (index, body) in bodies.iter().enumerate() {
            let names: Vec<String> = body
                .get("tools")
                .and_then(Value::as_array)
                .map(|tools| {
                    tools
                        .iter()
                        .filter_map(|tool| {
                            tool.get("function")?
                                .get("name")?
                                .as_str()
                                .map(str::to_owned)
                        })
                        .collect()
                })
                .unwrap_or_default();
            assert!(
                names.contains(&"web_fetch".to_owned()),
                "turn {index} offers web_fetch: {body}"
            );
        }
        let second = bodies[1].to_string();
        assert!(
            second.contains("127.0.0.1"),
            "the refused fetch rides the next turn as an observation: {second}"
        );
    }
}
