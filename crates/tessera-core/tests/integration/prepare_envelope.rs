use chrono::{SecondsFormat, TimeZone, Utc};
use serde_json::{Map, Value, json};
use tessera_core::envelope::{
    InferenceRoute, PlanEvent, PlanSource, PrepareEnvelopeInput, PromptSelection, UserIdentity,
    prepare_envelope, validate_envelope,
};
use tessera_core::outlet::{CallbackBody, OutletDescriptor};

fn default_route() -> Vec<InferenceRoute> {
    vec![InferenceRoute::openrouter("operator/default")]
}

fn fixed_time() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 21, 3, 45, 12)
        .unwrap()
        .checked_add_signed(chrono::Duration::milliseconds(345))
        .unwrap()
}

fn identity(user_id: &str, user_name: Option<&str>) -> UserIdentity {
    UserIdentity {
        user_id: user_id.to_owned(),
        user_name: user_name.map(str::to_owned),
    }
}

fn minimal_input(prompt: &str) -> PrepareEnvelopeInput {
    PrepareEnvelopeInput {
        prompt: prompt.to_owned(),
        ..Default::default()
    }
}

#[test]
fn prepare_envelope_rejects_blank_agent_id_or_prompt() {
    for bad_agent in ["", "   ", "\t\n"] {
        let err = prepare_envelope(
            &identity(bad_agent, None),
            minimal_input("hello"),
            &default_route(),
            fixed_time(),
        )
        .unwrap_err();
        assert!(err.contains("user_id"), "unexpected error: {err}");
    }

    for bad_prompt in ["", "   ", "\n\t "] {
        let err = prepare_envelope(
            &identity("agent-1", None),
            minimal_input(bad_prompt),
            &default_route(),
            fixed_time(),
        )
        .unwrap_err();
        assert!(err.contains("prompt"), "unexpected error: {err}");
    }
}

#[test]
fn prepare_envelope_stamps_identity_and_defaults_strictly() {
    let ts = fixed_time();
    let env = prepare_envelope(
        &identity("sub-user-42", Some("Ada Lovelace")),
        minimal_input("  keep indentation\nline 2"),
        &default_route(),
        ts,
    )
    .unwrap();

    assert_eq!(env.json()["v"], json!(1));
    assert_eq!(env.user_id(), "sub-user-42");
    assert_eq!(env.user_name(), Some("Ada Lovelace"));
    assert_eq!(env.interface_id(), "mcp");
    assert_eq!(env.session_id(), "default");
    assert_eq!(env.prompt(), "  keep indentation\nline 2");
    assert_eq!(
        env.queued_at(),
        ts.to_rfc3339_opts(SecondsFormat::Millis, true)
    );
    assert_eq!(env.retries(), 0);
    assert!(env.json().get("triage").is_none());
    assert_eq!(env.outlet_service(), "sse");
    assert_eq!(
        env.json()["inference"],
        json!([{ "service": "openrouter", "model": "operator/default" }])
    );

    // Wire emits new keys only, not legacy messageId/messageText.
    assert!(env.json().get("generationId").is_some());
    assert!(env.json().get("messageId").is_none());
    assert!(env.json().get("messageText").is_none());

    // Generated generationId is a lowercase 32-hex UUID v4.
    assert_eq!(env.generation_id().len(), 32);
    assert!(
        env.generation_id()
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    let parsed = uuid::Uuid::parse_str(env.generation_id()).expect("uuid parses");
    assert_eq!(parsed.get_version(), Some(uuid::Version::Random));
}

#[test]
fn prepare_envelope_omits_absent_or_blank_agent_name() {
    for name in [None, Some(""), Some("   ")] {
        let env = prepare_envelope(
            &identity("agent-no-name", name),
            minimal_input("hello"),
            &default_route(),
            fixed_time(),
        )
        .unwrap();
        assert_eq!(env.user_name(), None);
        assert!(env.json().get("userName").is_none());
    }
}

#[test]
fn prepare_envelope_preserves_explicit_generation_id_and_rejects_blank() {
    let explicit = prepare_envelope(
        &identity("agent-1", None),
        PrepareEnvelopeInput {
            prompt: "retry me".into(),
            generation_id: Some("caller-gen-123".into()),
            ..Default::default()
        },
        &default_route(),
        fixed_time(),
    )
    .unwrap();
    assert_eq!(explicit.generation_id(), "caller-gen-123");

    for blank_id in ["", "   ", "\t\n"] {
        let err = prepare_envelope(
            &identity("agent-1", None),
            PrepareEnvelopeInput {
                prompt: "fresh id".into(),
                generation_id: Some(blank_id.into()),
                ..Default::default()
            },
            &default_route(),
            fixed_time(),
        )
        .unwrap_err();
        assert_eq!(err, "generationId: must be a non-empty string");
    }
}

#[test]
fn prepare_envelope_preserves_non_sse_outlet_and_system_prompt_template() {
    let mut target = Map::new();
    target.insert("topic".into(), Value::String("alerts".into()));
    let outlet = OutletDescriptor {
        service: "webhook_relay".into(),
        target,
    };

    let env = prepare_envelope(
        &identity("agent-1", Some("Grace")),
        PrepareEnvelopeInput {
            prompt: "status report".into(),
            interface_id: Some("cli".into()),
            session_id: Some("ops-1".into()),
            outlet: Some(outlet.clone()),
            system_prompt_template: Some(PromptSelection {
                name: "tessera-ops".into(),
                label: Some("production".into()),
            }),
            ..Default::default()
        },
        &default_route(),
        fixed_time(),
    )
    .unwrap();

    assert_eq!(env.interface_id(), "cli");
    assert_eq!(env.session_id(), "ops-1");
    assert_eq!(env.outlet(), outlet);
    assert_eq!(env.outlet_service(), "webhook_relay");
    assert_eq!(
        env.system_prompt_template(),
        Some(PromptSelection {
            name: "tessera-ops".into(),
            label: Some("production".into()),
        })
    );
    assert_eq!(
        env.json()["systemPromptTemplate"],
        json!({ "name": "tessera-ops", "label": "production" })
    );
}

#[test]
fn prepare_envelope_preserves_generation_knobs_and_validates_bounds() {
    let env = prepare_envelope(
        &identity("agent-1", None),
        PrepareEnvelopeInput {
            prompt: "analyze".into(),
            report_plan: Some(true),
            inference: Some(json!([{ "service": "openrouter", "model": "custom/model" }])),
            effort: Some("high".into()),
            max_output_tokens: Some(4096),
            temperature: Some(0.0),
            agent_id: Some("bot-analyst".into()),
            allow_agent_prompt_setup: Some(false),
            system_message: Some("Be concise.".into()),
            generation: Some(json!({ "totalMs": 30000, "idleMs": 10000, "maxTurn": 4 })),
            inline_compact: Some(false),
            traceparent: Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".into()),
            ..Default::default()
        },
        &default_route(),
        fixed_time(),
    )
    .unwrap();

    assert_eq!(env.report_plan(), Some(true));
    assert_eq!(env.inference_policy()[0].model, "custom/model");
    assert_eq!(env.effort(), Some("high"));
    assert_eq!(env.max_output_tokens(), Some(4096));
    assert_eq!(env.temperature(), Some(0.0));
    assert_eq!(env.agent_id(), Some("bot-analyst"));
    assert!(!env.allow_agent_prompt_setup());
    assert_eq!(env.system_message(), Some("Be concise."));
    assert_eq!(env.generation_bounds().total_ms, Some(30000));
    assert_eq!(env.generation_bounds().idle_ms, Some(10000));
    assert_eq!(env.generation_bounds().max_turn, Some(4));
    assert_eq!(env.inline_compact(), Some(false));
    assert_eq!(
        env.traceparent(),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
    );

    let err = prepare_envelope(
        &identity("agent-1", None),
        PrepareEnvelopeInput {
            prompt: "bad temp".into(),
            temperature: Some(3.0),
            ..Default::default()
        },
        &default_route(),
        fixed_time(),
    )
    .unwrap_err();
    assert!(err.contains("temperature"), "unexpected error: {err}");

    let empty_iface_err = prepare_envelope(
        &identity("agent-1", None),
        PrepareEnvelopeInput {
            prompt: "empty interface".into(),
            interface_id: Some(String::new()),
            ..Default::default()
        },
        &default_route(),
        fixed_time(),
    )
    .unwrap_err();
    assert!(
        empty_iface_err.contains("interfaceId"),
        "unexpected error: {empty_iface_err}"
    );
}

#[test]
fn validate_envelope_accepts_canonical_shape_and_rejects_legacy_wire_keys() {
    let route = default_route();

    // Canonical shape: generationId, string prompt, object systemPromptTemplate.
    let new_wire = json!({
        "v": 1,
        "userId": "a-1",
        "interfaceId": "mcp",
        "generationId": "gen-1",
        "prompt": "hello world",
        "systemPromptTemplate": { "name": "core-v2", "label": "staging" },
        "queuedAt": "2026-12-21T03:45:12.000Z"
    });
    let new_env = validate_envelope(&new_wire, &route).unwrap();
    assert_eq!(new_env.generation_id(), "gen-1");
    assert_eq!(new_env.prompt(), "hello world");
    assert_eq!(
        new_env.system_prompt_template(),
        Some(PromptSelection {
            name: "core-v2".into(),
            label: Some("staging".into()),
        })
    );

    // Legacy shape: messageId, messageText, object prompt are rejected.
    let legacy_wire = json!({
        "v": 1,
        "userId": "a-1",
        "interfaceId": "web",
        "messageId": "msg-1",
        "messageText": "legacy hello",
        "prompt": { "name": "core-v1", "label": "production" },
        "queuedAt": "2026-12-21T03:45:12.000Z"
    });
    let err = validate_envelope(&legacy_wire, &route).unwrap_err();
    assert_eq!(err, "messageId: was removed; use generationId");

    let mut legacy_msg_id = new_wire.clone();
    legacy_msg_id
        .as_object_mut()
        .unwrap()
        .remove("generationId");
    legacy_msg_id["messageId"] = json!("msg-1");
    let err = validate_envelope(&legacy_msg_id, &route).unwrap_err();
    assert_eq!(err, "messageId: was removed; use generationId");

    let mut legacy_msg_text = new_wire.clone();
    legacy_msg_text.as_object_mut().unwrap().remove("prompt");
    legacy_msg_text["messageText"] = json!("legacy hello");
    let err = validate_envelope(&legacy_msg_text, &route).unwrap_err();
    assert_eq!(err, "messageText: was removed; use prompt");

    let mut legacy_triage = new_wire.clone();
    legacy_triage["triage"] = json!({ "confidence": 1, "gate": 0.5, "questions": [] });
    let err = validate_envelope(&legacy_triage, &route).unwrap_err();
    assert_eq!(err, "triage: was removed");

    let mut object_prompt = new_wire.clone();
    object_prompt["prompt"] = json!({ "name": "core-v1", "label": "production" });
    let err = validate_envelope(&object_prompt, &route).unwrap_err();
    assert!(err.contains("prompt"), "unexpected error: {err}");

    // Invalid empty generationId rejected.
    let mut bad_gen = new_wire.clone();
    bad_gen["generationId"] = json!("");
    let err = validate_envelope(&bad_gen, &route).unwrap_err();
    assert!(err.contains("generationId"), "unexpected error: {err}");

    // Empty string prompt allowed at validate_envelope seam.
    let mut empty_prompt = new_wire.clone();
    empty_prompt["prompt"] = json!("");
    assert_eq!(
        validate_envelope(&empty_prompt, &route).unwrap().prompt(),
        ""
    );

    // Non-object systemPromptTemplate rejected.
    let mut bad_tmpl = new_wire;
    bad_tmpl["systemPromptTemplate"] = json!("not-an-object");
    let err = validate_envelope(&bad_tmpl, &route).unwrap_err();
    assert!(
        err.contains("systemPromptTemplate"),
        "unexpected error: {err}"
    );
}

#[test]
fn callback_body_and_plan_event_require_generation_id() {
    let env = prepare_envelope(
        &identity("agent-1", None),
        PrepareEnvelopeInput {
            prompt: "hi".into(),
            generation_id: Some("gen-cb-1".into()),
            ..Default::default()
        },
        &default_route(),
        fixed_time(),
    )
    .unwrap();

    let delivered = CallbackBody::delivered(&env, "ok".into(), Map::new());
    assert_eq!(delivered.generation_id, "gen-cb-1");
    let delivered_json = serde_json::to_value(&delivered).unwrap();
    assert_eq!(delivered_json["generationId"], "gen-cb-1");
    assert!(delivered_json.get("messageId").is_none());

    let failed = CallbackBody::failed(&env, "boom");
    assert_eq!(failed.generation_id, "gen-cb-1");

    let cb_from_gen_id: CallbackBody = serde_json::from_value(json!({
        "v": 1,
        "userId": "agent-1",
        "interfaceId": "mcp",
        "generationId": "gen-from-wire",
        "providerGenerationId": "gen-mock-1",
        "outcome": "delivered",
        "replyText": "done"
    }))
    .unwrap();
    assert_eq!(cb_from_gen_id.generation_id, "gen-from-wire");
    assert_eq!(
        cb_from_gen_id.extra.get("providerGenerationId"),
        Some(&json!("gen-mock-1"))
    );

    // Legacy messageId-only callback payload is rejected.
    assert!(
        serde_json::from_value::<CallbackBody>(json!({
            "v": 1,
            "userId": "agent-1",
            "interfaceId": "web",
            "messageId": "msg-push-1",
            "providerGenerationId": "gen-mock-1",
            "outcome": "delivered",
            "replyText": "done"
        }))
        .is_err()
    );

    let plan = PlanEvent::new(
        "agent-1",
        "mcp",
        "gen-plan-1",
        "att-1",
        1,
        "2026-12-21T03:45:12.000Z",
        "Working on it".into(),
        vec![PlanSource::ReportPlan],
    )
    .unwrap();
    assert_eq!(plan.generation_id, "gen-plan-1");
    let plan_json = serde_json::to_value(&plan).unwrap();
    assert_eq!(plan_json["generationId"], "gen-plan-1");
    assert!(plan_json.get("messageId").is_none());

    let plan_from_gen_id: PlanEvent = serde_json::from_value(json!({
        "v": 1,
        "event": "working-lines",
        "ephemeral": true,
        "userId": "agent-1",
        "interfaceId": "mcp",
        "generationId": "gen-plan-wire",
        "attemptId": "att-1",
        "iteration": 1,
        "nextIteration": 2,
        "emittedAt": "2026-12-21T03:45:12.000Z",
        "text": "Working on it",
        "sources": ["report_plan"]
    }))
    .unwrap();
    assert_eq!(plan_from_gen_id.generation_id, "gen-plan-wire");

    // Legacy messageId-only plan event payload is rejected.
    assert!(
        serde_json::from_value::<PlanEvent>(json!({
            "v": 1,
            "event": "working-lines",
            "ephemeral": true,
            "userId": "agent-1",
            "interfaceId": "mcp",
            "messageId": "msg-plan-wire",
            "attemptId": "att-1",
            "iteration": 1,
            "nextIteration": 2,
            "emittedAt": "2026-12-21T03:45:12.000Z",
            "text": "Working on it",
            "sources": ["report_plan"]
        }))
        .is_err()
    );
}
