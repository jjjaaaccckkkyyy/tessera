//! T12: the fetch ring — `off` unbinds, unset follows the operator
//! default, methods narrow with a WARN, and over-cap asks clamp with one WARN.
//! Failing first: `bind_fetch`, limits, HTML extraction, and the engine.

use crate::support;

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
        shrink_threshold_bytes: 262_144,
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

fn base(generation_id: &str) -> Value {
    json!({
        "v": 1, "agentId": "agent-t12", "agentName": "Atlas", "interfaceId": "web",
        "prompt": "read this page", "generationId": generation_id,
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
    })
}

fn with_fetch(generation_id: &str, fetch: Value) -> tessera::envelope::Envelope {
    let mut wire = base(generation_id);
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
            shrink_threshold_bytes: 262_144,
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
            recursion_limit: Some(17),
            compaction_enabled: false,
            compaction_token_threshold: tessera::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
            compaction_keep_messages: tessera::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
            compaction_summary_target_tokens:
                tessera::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
            compaction_timeout_ms: tessera::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
            compaction_inference_routing: None,
            has_openrouter_key: true,
            has_isoquant_key: true,
        }
    }

    fn fetch_push(generation_id: &str) -> tessera::envelope::Envelope {
        let mut wire = base(generation_id);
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
        let stream = crate::support::test_stream(false).await;
        let reply = responder
            .respond(
                &fetch_push("m-prod-fetch"),
                tessera::context::LoadedContext::default(),
                stream.emitter(),
                None,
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

/// The automatic single retry (source parity: `fetch-retry.ts`): a
/// positively identified transport failure on GET/HEAD repeats once inside
/// the same call; anything else reports immediately.
mod retry {
    use std::time::Duration;

    use serde_json::json;
    use tessera::generation::fetch::{
        BoundFetch, FetchConfig, FetchEngine, GuardedFetch, execute_fetch_call,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    fn engine_config(timeout_ms: u64) -> (FetchConfig, reqwest::Client) {
        (
            FetchConfig {
                bundle_enabled: true,
                methods: vec!["GET".into(), "HEAD".into(), "POST".into()],
                max_hops: 3,
                timeout_ms,
                max_response_bytes: 65_536,
                shrink_threshold_bytes: 262_144,
                domain_blocklist: vec![],
                // Loopback test servers ride the documented allowlist
                // bypass; the SSRF chain itself is pinned elsewhere.
                domain_allowlist: vec!["127.0.0.1".into()],
                domain_allowlist_mode: true,
                skip_ssrf_check_for_allowed_hosts: true,
                signer: "none".into(),
                signer_key_ref: None,
            },
            reqwest::Client::new(),
        )
    }

    fn bound(max_response_bytes: u64, timeout_ms: u64) -> BoundFetch {
        BoundFetch {
            methods: vec!["GET".into(), "HEAD".into(), "POST".into()],
            max_hops: 3,
            timeout_ms,
            max_response_bytes,
            shrink_threshold_bytes: 262_144,
        }
    }

    fn args(method: &str, url: &str) -> serde_json::Map<String, serde_json::Value> {
        json!({"method": method, "url": url, "workingLines": "read the page"})
            .as_object()
            .unwrap()
            .clone()
    }

    /// The first connection dies unread; later ones serve `body`.
    /// Dropping the accepted stream with the request unread resets the
    /// client's read — the transfer-interrupted shape.
    async fn flaky_once_server(body: String, content_type: &'static str) -> (String, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let served = format!("{url}/page");
        tokio::spawn(async move {
            let mut first = true;
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                if first {
                    first = false;
                    drop(stream);
                    continue;
                }
                let mut buf = [0u8; 4096];
                let _ = stream.read(&mut buf).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: {content_type}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        (url, served)
    }

    /// Accepts connections and never answers: every attempt times out.
    async fn hang_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    return;
                };
                std::mem::forget(stream);
            }
        });
        url
    }

    #[tokio::test]
    async fn a_reset_first_attempt_recovers_inside_the_same_call() {
        let (_base, url) = flaky_once_server("recovered body".to_owned(), "text/plain").await;
        let (config, client) = engine_config(8_000);
        let engine = GuardedFetch::new(&config, &client);
        let outcome = execute_fetch_call(
            &args("GET", &url),
            &bound(65_536, 8_000),
            &engine,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        match outcome {
            tessera::generation::CallOutcome::Answered(text) => {
                assert!(
                    text.contains("recovered body"),
                    "the retry's response is the observation: {text}"
                );
            }
            other => panic!("a retryable reset must recover, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_timeout_without_remaining_budget_reports_without_retrying() {
        // 100 ms cannot cover the 2 s allowance plus the 5 s reserve, so a
        // transport timeout reports immediately: fast, with the timeout
        // message intact.
        let url = hang_server().await;
        let (config, client) = engine_config(100);
        let engine = GuardedFetch::new(&config, &client);
        let started = std::time::Instant::now();
        let outcome = execute_fetch_call(
            &args("GET", &url),
            &bound(65_536, 100),
            &engine,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "no retry fits, so the call ends with the first timeout"
        );
        match outcome {
            tessera::generation::CallOutcome::Answered(text) => {
                assert!(
                    text.contains("timed out after 100ms"),
                    "the timeout observation survives: {text}"
                );
            }
            other => panic!("a timeout reports as an observation, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_refused_post_reports_without_retrying() {
        // POST is method-ineligible and a refused host is not a transport
        // interruption: no repeat, immediate error observation.
        let url = "http://127.0.0.1:1/unreachable";
        let (config, client) = engine_config(8_000);
        let engine = GuardedFetch::new(&config, &client);
        let outcome = execute_fetch_call(
            &args("POST", url),
            &bound(65_536, 8_000),
            &engine,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        match outcome {
            tessera::generation::CallOutcome::Answered(text) => {
                assert!(
                    text.contains("the request failed"),
                    "the refusal is the observation: {text}"
                );
            }
            other => panic!("a refused POST reports, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_recovered_retry_reports_two_chains_and_recovery() {
        let (_base, url) = flaky_once_server("recovered body".to_owned(), "text/plain").await;
        let (config, client) = engine_config(8_000);
        let engine = GuardedFetch::new(&config, &client);
        let outcome = execute_fetch_call(
            &args("GET", &url),
            &bound(65_536, 8_000),
            &engine,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        assert!(
            matches!(outcome, tessera::generation::CallOutcome::Answered(_)),
            "the retry recovers: {outcome:?}"
        );
        let stats = engine.last_stats().expect("the guarded engine records");
        assert_eq!((stats.chains, stats.ok, stats.error), (2, 1, 1));
        assert!(stats.retried, "the retry ran");
        assert_eq!(stats.retry_outcome, Some("recovered"));
        assert!(
            stats
                .retry_note
                .is_some_and(|note| note.ends_with("interrupted") || note.ends_with("timeout")),
            "the first failure class rides the note: {:?}",
            stats.retry_note
        );
        assert_eq!(
            stats.statuses,
            [("200".to_owned(), 1)].into_iter().collect()
        );
    }

    #[tokio::test]
    async fn a_timeout_without_retry_reports_zero_chains_past_the_first() {
        let url = hang_server().await;
        let (config, client) = engine_config(100);
        let engine = GuardedFetch::new(&config, &client);
        let outcome = execute_fetch_call(
            &args("GET", &url),
            &bound(65_536, 100),
            &engine,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        assert!(
            matches!(outcome, tessera::generation::CallOutcome::Answered(_)),
            "the timeout reports: {outcome:?}"
        );
        let stats = engine.last_stats().expect("the guarded engine records");
        assert_eq!((stats.chains, stats.ok, stats.error), (1, 0, 1));
        assert!(!stats.retried, "no budget remains for a retry");
        assert_eq!(stats.retry_note, Some("insufficient-time"));
    }

    #[tokio::test]
    async fn oversize_html_renders_bounded_markdown() {
        // Above the shrink threshold the body renders as Markdown cut at a
        // blank-line boundary instead of byte-cut text. The first
        // connection resets, so the retry path runs before the shrink.
        let filler = "word ".repeat(60_000);
        let page = format!(
            "<html><body><h1>Title</h1><p>intro text here</p><p>{filler}</p></body></html>"
        );
        let (_base, url) = flaky_once_server(page, "text/html").await;
        let (config, client) = engine_config(8_000);
        let engine = GuardedFetch::new(&config, &client);
        let outcome = execute_fetch_call(
            &args("GET", &url),
            &bound(5_242_880, 8_000),
            &engine,
            &tokio_util::sync::CancellationToken::new(),
        )
        .await;
        match outcome {
            tessera::generation::CallOutcome::Answered(text) => {
                let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                assert_eq!(value["body"], "# Title\n\nintro text here\n\n[truncated]",);
            }
            other => panic!("a served page delivers, got {other:?}"),
        }
    }
}
