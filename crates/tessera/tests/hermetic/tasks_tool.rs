//! The `register_task` built-in tool: definition shape and argument parsing.
//! Hermetic: no Redis, no model, no queue.

use serde_json::json;
use tessera::task::{
    REGISTER_TASK_TOOL_NAME, parse_register_task_arguments, register_task_tool_spec,
};

#[test]
fn the_tool_is_named_register_task_with_model_supplied_estimate_fields() {
    let spec = register_task_tool_spec();
    assert_eq!(spec.name, REGISTER_TASK_TOOL_NAME);
    assert_eq!(spec.name, "register_task");
    let params = &spec.parameters;
    assert_eq!(params["type"], json!("object"));
    for field in ["description", "estimatedTurns"] {
        assert!(
            params["properties"].get(field).is_some(),
            "missing property {field}: {params}"
        );
    }
    assert!(spec.description.contains("first batch"));
}

#[test]
fn valid_arguments_parse_to_a_model_sourced_registration() {
    let registration = parse_register_task_arguments(&json!({
        "description": "triage the inbox, then draft replies",
        "estimatedTurns": 5,
    }))
    .expect("valid arguments parse");
    assert_eq!(
        registration.description,
        "triage the inbox, then draft replies"
    );
    assert_eq!(registration.estimated_turns, 5);
    assert_eq!(
        registration.estimate_source,
        tessera::task::EstimateSource::Model
    );
}

#[test]
fn missing_or_blank_descriptions_are_refused() {
    for args in [
        json!({"estimatedTurns": 5}),
        json!({"description": "", "estimatedTurns": 5}),
        json!({"description": "   ", "estimatedTurns": 5}),
        json!({"description": 7, "estimatedTurns": 5}),
    ] {
        assert!(
            parse_register_task_arguments(&args).is_err(),
            "accepted: {args}"
        );
    }
}

#[test]
fn missing_or_non_positive_turn_estimates_are_refused() {
    for args in [
        json!({"description": "triage the inbox"}),
        json!({"description": "triage the inbox", "estimatedTurns": 0}),
        json!({"description": "triage the inbox", "estimatedTurns": -2}),
        json!({"description": "triage the inbox", "estimatedTurns": "many"}),
        json!({"description": "triage the inbox", "estimatedTurns": 1.5}),
    ] {
        assert!(
            parse_register_task_arguments(&args).is_err(),
            "accepted: {args}"
        );
    }
}
