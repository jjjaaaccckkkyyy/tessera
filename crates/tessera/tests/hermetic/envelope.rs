//! The Envelope schema, replayed against the checked-in reference table in
//! `fixtures/envelope_cases.json`. The fixture pins Envelope v1 validation
//! cases with Tessera's identity changes, including exact 400 detail strings
//! and normalized payloads.

use serde_json::{Value, json};
use tessera::claim_check::claim_check_key;
use tessera::envelope::{
    InferenceRoute, RouteService, incompatible_effort, missing_route_credential, openrouter_only,
    parse_inference_policy, parse_routing_identifier, validate_envelope,
};
use tessera::generation::Effort;

fn fixture() -> Value {
    serde_json::from_str(include_str!("../fixtures/envelope_cases.json")).expect("fixture parses")
}

#[test]
fn every_reference_case_matches_detail_or_normalized_bytes() {
    let fixture = fixture();
    let route = parse_inference_policy(&fixture["defaultRoute"]).expect("default route parses");
    let cases = fixture["cases"].as_array().expect("cases array");
    assert!(
        cases.len() >= 150,
        "the reference table shrank to {}",
        cases.len()
    );
    let mut failures = Vec::new();
    for case in cases {
        let name = case["name"].as_str().unwrap();
        let wire: Value = serde_json::from_str(case["body"].as_str().unwrap()).unwrap();
        let got = validate_envelope(&wire, &route);
        match (case.get("detail").and_then(Value::as_str), got) {
            (Some(want), Err(detail)) if want == detail => {}
            (None, Ok(envelope)) => {
                let want = serde_json::to_string(&case["normalized"]).unwrap();
                if envelope.to_json() != want {
                    failures.push(format!(
                        "{name}\n  want {want}\n  got  {}",
                        envelope.to_json()
                    ));
                }
            }
            (Some(want), Err(detail)) => failures.push(format!(
                "{name}\n  want 400 {want:?}\n  got  400 {detail:?}"
            )),
            (Some(want), Ok(envelope)) => failures.push(format!(
                "{name}\n  want 400 {want:?}\n  got  ok {}",
                envelope.to_json()
            )),
            (None, Err(detail)) => {
                failures.push(format!("{name}\n  want ok\n  got  400 {detail:?}"))
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} cases differ:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

fn base() -> Value {
    json!({
        "v": 1, "agentId": "agent-1", "interfaceId": "web", "prompt": "hi",
        "generationId": "m-1", "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T12:00:00.000Z"
    })
}

#[test]
fn ids_are_exposed_for_the_inlet() {
    let route = vec![InferenceRoute::openrouter("a/b")];
    let envelope = validate_envelope(&base(), &route).unwrap();
    assert_eq!(envelope.generation_id(), "m-1");
    assert_eq!(envelope.agent_id(), "agent-1");
    assert_eq!(envelope.interface_id(), "web");
    assert_eq!(envelope.queued_at(), "2026-11-20T12:00:00.000Z");
    assert_eq!(
        envelope.json()["inference"],
        json!([{"service": "openrouter", "model": "a/b"}])
    );
}

#[test]
fn an_explicit_policy_replaces_the_operator_default() {
    let route = vec![InferenceRoute::openrouter("operator/default")];
    let mut wire = base();
    wire["inference"] =
        json!([{"service": "openrouter", "model": "caller/pick", "variant": "nitro"}]);
    let envelope = validate_envelope(&wire, &route).unwrap();
    assert_eq!(
        envelope.json()["inference"],
        json!([{"service": "openrouter", "model": "caller/pick", "variant": "nitro"}])
    );
}

#[test]
fn integral_floats_normalize_like_javascript_numbers() {
    let route = vec![InferenceRoute::openrouter("a/b")];
    let wire: Value = serde_json::from_str(
        r#"{"v":1.0,"agentId":"a","interfaceId":"web","prompt":"","generationId":"m",
            "triage":{"confidence":1.0,"gate":-0.0,"questions":[2.0]},"retries":3.0,
            "queuedAt":"2026-11-20T12:00:00Z","temperature":0.5}"#,
    )
    .unwrap();
    let json = validate_envelope(&wire, &route).unwrap().to_json();
    assert!(json.contains(r#""v":1,"#), "{json}");
    assert!(
        json.contains(r#""triage":{"confidence":1,"gate":0,"questions":[2]}"#),
        "{json}"
    );
    assert!(json.contains(r#""retries":3,"#), "{json}");
    assert!(json.contains(r#""temperature":0.5"#), "{json}");
}

#[test]
fn inference_policy_option_rejects_non_policies() {
    assert!(parse_inference_policy(&json!([])).is_err());
    // Isoquant rides ordered and legacy policies beside OpenRouter legs.
    assert_eq!(
        parse_inference_policy(&json!([{"service": "isoquant", "model": "x"}])).unwrap(),
        vec![InferenceRoute::isoquant("x")]
    );
    assert_eq!(
        parse_inference_policy(&json!([
            {"service": "isoquant", "model": "glm-5.3-flash"},
            {"service": "openrouter", "model": "a", "variant": "nitro"},
        ]))
        .unwrap(),
        vec![
            InferenceRoute::isoquant("glm-5.3-flash"),
            InferenceRoute {
                service: RouteService::OpenRouter,
                model: "a".into(),
                variant: Some("nitro".into()),
                temperature: tessera::envelope::RouteOverride::Inherit,
                effort: tessera::envelope::RouteOverride::Inherit,
                max_output_tokens: tessera::envelope::RouteOverride::Inherit,
            },
        ]
    );
    // The legacy object keeps an OpenRouter fallback behind an Isoquant
    // primary; a bare variant suffix never reaches an Isoquant model.
    assert_eq!(
        parse_inference_policy(&json!({
            "primary": {"service": "isoquant", "model": "x"},
            "fallback": {"service": "openrouter", "model": "y"},
        }))
        .unwrap(),
        vec![
            InferenceRoute::isoquant("x"),
            InferenceRoute::openrouter("y")
        ]
    );
    assert!(parse_inference_policy(&json!([{"service": "isoquant", "model": "x:nitro"}])).is_err());
    assert_eq!(
        parse_inference_policy(&json!([{"service": "openrouter", "model": "x"}])).unwrap(),
        vec![InferenceRoute::openrouter("x")]
    );
}

#[test]
fn routing_identifiers_split_openrouter_variants_and_credence_per_service() {
    assert_eq!(
        parse_routing_identifier("a/b:nitro"),
        ("a/b".to_owned(), Some("nitro".to_owned()))
    );
    assert_eq!(parse_routing_identifier("a/b"), ("a/b".to_owned(), None));
    assert_eq!(
        parse_routing_identifier("a/b:floor"),
        ("a/b".to_owned(), Some("floor".to_owned()))
    );
    assert_eq!(
        openrouter_only("a/b:nitro"),
        vec![InferenceRoute {
            service: RouteService::OpenRouter,
            model: "a/b".into(),
            variant: Some("nitro".into()),
            temperature: tessera::envelope::RouteOverride::Inherit,
            effort: tessera::envelope::RouteOverride::Inherit,
            max_output_tokens: tessera::envelope::RouteOverride::Inherit,
        }]
    );
    let policy = vec![
        InferenceRoute::openrouter("a"),
        InferenceRoute::isoquant("glm-5.3-flash"),
    ];
    assert_eq!(
        missing_route_credential(&policy, Some("or"), None),
        Some("ISOQUANT_API_KEY is required by the inference policy".to_owned())
    );
    assert_eq!(
        missing_route_credential(&policy, Some("or"), Some("iq")),
        None
    );
    assert_eq!(
        incompatible_effort(&policy, Effort::Minimal),
        Some("effort: effective effort 'minimal' is not supported by the selected Isoquant model (use low, high, max)".to_owned())
    );
    assert_eq!(incompatible_effort(&policy, Effort::Low), None);
    assert_eq!(
        incompatible_effort(&[InferenceRoute::openrouter("a")], Effort::Minimal),
        None
    );
}

#[test]
fn per_route_overrides_null_omissions_and_inline_compact_validate() {
    use tessera::envelope::{
        InferenceSettingsDefaults, RouteOverride, compaction_output_budget_issue,
        resolve_compaction_route_settings, resolve_route_settings,
    };
    let policy = parse_inference_policy(&json!([
        {
            "service": "openrouter",
            "model": "anthropic/claude-sonnet-4.5",
            "temperature": null,
            "effort": "high",
            "maxOutputTokens": 12000
        },
        {
            "service": "isoquant",
            "model": "glm-5.3-flash",
            "temperature": 0.2,
            "effort": null,
            "maxOutputTokens": null
        }
    ]))
    .expect("per-route overrides parse");
    assert_eq!(policy[0].temperature, RouteOverride::Omit);
    assert_eq!(policy[0].effort, RouteOverride::Set("high".into()));
    assert_eq!(policy[0].max_output_tokens, RouteOverride::Set(12000));
    assert_eq!(policy[1].temperature, RouteOverride::Set(0.2));
    assert_eq!(policy[1].effort, RouteOverride::Omit);
    assert_eq!(policy[1].max_output_tokens, RouteOverride::Omit);

    let defaults = InferenceSettingsDefaults {
        effort_default: Effort::Low,
        effort_max: Effort::Medium,
        max_output_tokens: 4096,
        temperature: 0.9,
    };
    let s0 = resolve_route_settings(&policy[0], None, None, None, defaults);
    assert_eq!(s0.temperature, None);
    assert_eq!(
        s0.effort,
        Some(Effort::Medium),
        "route effort clamps to effort_max"
    );
    assert_eq!(
        s0.max_output_tokens,
        Some(4096),
        "route maxOutputTokens clamps to daemon ceiling"
    );
    let s1_ask = resolve_route_settings(
        &policy[1],
        Some(Effort::High),
        Some(2000),
        Some(0.5),
        defaults,
    );
    assert_eq!(
        s1_ask.temperature,
        Some(0.5),
        "envelope ask wins over route override"
    );
    assert_eq!(
        s1_ask.effort,
        Some(Effort::Medium),
        "envelope ask wins over route null and clamps"
    );
    assert_eq!(
        s1_ask.max_output_tokens,
        Some(2000),
        "envelope ask wins over route null"
    );
    let s1_route = resolve_route_settings(&policy[1], None, None, None, defaults);
    assert_eq!(s1_route.temperature, Some(0.2));
    assert_eq!(s1_route.effort, None, "route null omits effort");
    assert_eq!(
        s1_route.max_output_tokens, None,
        "route null omits maxOutputTokens"
    );

    let c_default = resolve_compaction_route_settings(&InferenceRoute::openrouter("a/b"));
    assert_eq!(c_default.max_output_tokens, Some(8_000));
    assert_eq!(c_default.effort, Some(Effort::Low));
    assert_eq!(c_default.temperature, Some(0.9));
    assert!(
        compaction_output_budget_issue("INLINE", &policy, 10_000, "TARGET").is_none(),
        "null maxOutputTokens is unconstrained and 12000 >= 10000"
    );
    let tight = parse_inference_policy(&json!([
        {"service": "openrouter", "model": "a/b", "maxOutputTokens": 4000}
    ]))
    .unwrap();
    assert!(compaction_output_budget_issue("INLINE", &tight, 8000, "TARGET").is_some());

    let mut body = json!({
        "v": 1,
        "agentId": "a",
        "interfaceId": "web",
        "prompt": "hi",
        "generationId": "m-1",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "inlineCompact": true,
    });
    let env = validate_envelope(&body, &[InferenceRoute::openrouter("a/b")]).unwrap();
    assert_eq!(env.inline_compact(), Some(true));
    body["inlineCompact"] = json!("on");
    assert!(validate_envelope(&body, &[InferenceRoute::openrouter("a/b")]).is_err());
}

#[test]
fn system_message_validates_non_blank_and_preserves_verbatim_whitespace() {
    let mut body = json!({
        "v": 1,
        "agentId": "a",
        "interfaceId": "web",
        "prompt": "hi",
        "generationId": "m-sysmsg",
        "triage": {"confidence": 1, "gate": 0.5, "questions": []},
        "queuedAt": "2026-11-20T00:00:00.000Z",
        "systemMessage": "  Keep leading/trailing whitespace.  ",
    });
    let env = validate_envelope(&body, &[InferenceRoute::openrouter("a/b")]).unwrap();
    assert_eq!(
        env.system_message(),
        Some("  Keep leading/trailing whitespace.  ")
    );
    body["systemMessage"] = json!("   \n\t  ");
    assert!(validate_envelope(&body, &[InferenceRoute::openrouter("a/b")]).is_err());
    body["systemMessage"] = json!("");
    assert!(validate_envelope(&body, &[InferenceRoute::openrouter("a/b")]).is_err());
}

#[test]
fn claim_check_keys_follow_encode_uri_component_with_a_hashed_fallback() {
    let cases: [(String, &str); 10] = [
        ("msg-1".into(), "tessera-envelopes/msg-1.json"),
        (
            "a/b c?#%".into(),
            "tessera-envelopes/a%2Fb%20c%3F%23%25.json",
        ),
        (
            "é漢🙂".into(),
            "tessera-envelopes/%C3%A9%E6%BC%A2%F0%9F%99%82.json",
        ),
        ("!~*()_.-'".into(), "tessera-envelopes/!~*()_.-'.json"),
        (
            ".".into(),
            "tessera-envelopes/sha256-cdb4ee2aea69cc6a83331bbe96dc2caa9a299d21329efb0336fc02a82e1839a8.json",
        ),
        (
            "..".into(),
            "tessera-envelopes/sha256-5ec1f7e700f37c3d0b2981d04855fc34b94aaa15457b05ca571817442d228f81.json",
        ),
        ("x".repeat(512), ""),
        (
            "x".repeat(513),
            "tessera-envelopes/sha256-35ade0090e64e74d6ad04204009c23a4e34b82bdf0f4f317fbcc5f26f9b10241.json",
        ),
        ("/".repeat(170), ""),
        (
            "/".repeat(171),
            "tessera-envelopes/sha256-f027e607640bebc467f60eb7a5f78b8934efe84796df60152b7b909628157832.json",
        ),
    ];
    for (id, want) in cases {
        let want = match want {
            "" if id.starts_with('x') => format!("tessera-envelopes/{id}.json"),
            "" => format!("tessera-envelopes/{}.json", "%2F".repeat(170)),
            other => other.to_string(),
        };
        assert_eq!(claim_check_key(&id), want, "id of {} bytes", id.len());
    }
}

#[test]
fn report_plan_is_absent_by_default_and_passes_through() {
    use tessera::envelope::{PlanEvent, PlanSource};

    let route = vec![InferenceRoute::openrouter("a/b")];
    assert_eq!(
        validate_envelope(&base(), &route).unwrap().report_plan(),
        None
    );
    let mut wire = base();
    wire["reportPlan"] = json!(true);
    let envelope = validate_envelope(&wire, &route).unwrap();
    assert_eq!(envelope.report_plan(), Some(true));
    // The flag survives normalization: the plan wiring reads it back.
    assert_eq!(envelope.json()["reportPlan"], json!(true));
    let mut wire = base();
    wire["reportPlan"] = json!(false);
    assert_eq!(
        validate_envelope(&wire, &route).unwrap().report_plan(),
        Some(false)
    );
    let mut wire = base();
    wire["reportPlan"] = json!("yes");
    assert!(
        validate_envelope(&wire, &route).is_err(),
        "a non-boolean reportPlan is a 400"
    );

    let event = PlanEvent::new(
        "agent-1",
        "web",
        "m-1",
        "attempt-1",
        3,
        "2026-11-20T00:00:00.000Z",
        "index the docs".into(),
        vec![PlanSource::RegisterTask, PlanSource::WebSearch],
    )
    .unwrap();
    assert_eq!(event.next_iteration, 4);
    // Empty, over-long, over-worded, duplicated, empty-sourced, and
    // zero-iteration lines never build: the hook skips them best-effort.
    let bad = |text: String, sources: Vec<PlanSource>, iteration: u64| {
        PlanEvent::new(
            "agent-1",
            "web",
            "m-1",
            "attempt-1",
            iteration,
            "2026-11-20T00:00:00.000Z",
            text,
            sources,
        )
    };
    assert!(bad("   ".into(), vec![PlanSource::RegisterTask], 1).is_err());
    assert!(
        bad(
            "word ".repeat(tessera::envelope::PLAN_TEXT_MAX_WORDS + 1),
            vec![PlanSource::RegisterTask],
            1
        )
        .is_err()
    );
    assert!(
        bad(
            "x".repeat(tessera::envelope::PLAN_TEXT_MAX_BYTES + 1),
            vec![PlanSource::RegisterTask],
            1
        )
        .is_err()
    );
    assert!(
        bad(
            "ok".into(),
            vec![PlanSource::WebSearch, PlanSource::WebSearch],
            1
        )
        .is_err()
    );
    assert!(bad("ok".into(), vec![], 1).is_err());
    assert!(bad("ok".into(), vec![PlanSource::ReportPlan], 0).is_err());
}

#[test]
fn a_producer_traceparent_survives_validation_and_parses() {
    use tessera::envelope::parse_traceparent;
    let route = vec![InferenceRoute::openrouter("a/b")];
    let mut wire = base();
    wire["traceparent"] = json!("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
    let envelope = validate_envelope(&wire, &route).unwrap();
    assert_eq!(
        envelope.traceparent(),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );
    let parent = parse_traceparent(envelope.traceparent().unwrap()).expect("parses");
    assert!(parent.is_valid());
    assert!(parent.is_remote());
    assert!(parent.trace_flags().is_sampled());
    assert_eq!(format!("{}", parent.trace_id()).len(), 32);
}

#[test]
fn a_malformed_traceparent_is_a_400() {
    let route = vec![InferenceRoute::openrouter("a/b")];
    for bad in [
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
        "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7",
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
        "not-a-traceparent",
    ] {
        let mut wire = base();
        wire["traceparent"] = json!(bad);
        assert!(validate_envelope(&wire, &route).is_err(), "{bad} must 400");
    }
}

#[test]
fn outlet_descriptor_and_session_id_defaults_bounds_and_accessors() {
    use tessera_core::envelope::{DEFAULT_SESSION_ID, SESSION_ID_MAX};
    let route = vec![InferenceRoute::openrouter("a/b")];

    // Defaults when omitted.
    let env = validate_envelope(&base(), &route).unwrap();
    assert_eq!(env.session_id(), DEFAULT_SESSION_ID);
    assert_eq!(env.outlet_service(), "sse");
    assert_eq!(env.outlet().service, "sse");
    assert!(env.outlet().target.is_empty());
    assert_eq!(env.outlet().outlet_id(), None);

    // set_sse_outlet_id stamps outlet.target.outletId for sse only.
    let mut sse_env = env.clone();
    sse_env.set_sse_outlet_id("out-9".into());
    assert_eq!(sse_env.outlet().outlet_id(), Some("out-9"));
    assert_eq!(sse_env.json()["outlet"]["target"]["outletId"], "out-9");

    // Non-sse outlet ignores set_sse_outlet_id and returns None from outlet_id().
    let mut push_wire = base();
    push_wire["outlet"] =
        json!({"service": "push", "target": {"channel": "ops", "outletId": "ignored"}});
    push_wire["sessionId"] = json!("s".repeat(SESSION_ID_MAX));
    let mut push_env = validate_envelope(&push_wire, &route).unwrap();
    assert_eq!(push_env.outlet_service(), "push");
    assert_eq!(push_env.outlet().outlet_id(), None);
    assert_eq!(push_env.session_id().len(), SESSION_ID_MAX);
    push_env.set_sse_outlet_id("should-not-write".into());
    assert_eq!(push_env.json()["outlet"]["target"]["outletId"], "ignored");

    // Overlong and blank sessionId rejected.
    let mut overlong = base();
    overlong["sessionId"] = json!("s".repeat(SESSION_ID_MAX + 1));
    assert!(validate_envelope(&overlong, &route).is_err());

    let mut blank = base();
    blank["sessionId"] = json!("   ");
    assert!(validate_envelope(&blank, &route).is_err());

    // Removed legacy keys fail with pointed messages.
    for key in [
        "messageId",
        "messageText",
        "outletId",
        "PreferredOutlet",
        "preferredOutlet",
        "replyTo",
    ] {
        let mut wire = base();
        wire[key] = json!("legacy");
        let err = validate_envelope(&wire, &route).unwrap_err();
        assert!(
            err.starts_with(&format!("{key}: was removed")),
            "{key}: {err}"
        );
    }
}
