//! T10: the ambient mask. Failing first: `tessera::observability` does not
//! exist yet.
//!
//! Ports the pure composer-grammar and processor-seam rows of the source
//! `test/observability/tracing.ambient.test.ts`: the text mask redacts fact
//! values and whole places with member names surviving and fails closed to
//! `[masked]`, and the export mask scrubs the observation input/output lanes
//! without touching anything else.

use opentelemetry::Value as Attr;
use serde_json::json;
use tessera::observability::{mask_ambient_block_text, mask_attribute_value};

fn masked(input: &str) -> String {
    match mask_attribute_value(&Attr::String(input.to_owned().into())) {
        Some(Attr::String(out)) => out.into(),
        Some(_) => panic!("the mask writes strings"),
        None => input.to_owned(),
    }
}

#[test]
fn mask_redacts_fact_values_with_member_names_surviving() {
    assert_eq!(
        mask_ambient_block_text(
            "Today is Saturday, 2026-11-07. The human is in Paris (timezone: Europe/Paris; locale: fr-FR)."
        ),
        "Today is Saturday, 2026-11-07. The human is in [masked] (timezone: [masked]; locale: [masked])."
    );
    assert_eq!(
        mask_ambient_block_text(
            "Today is Saturday, 2026-11-07. The human is in HQ (timezone: Europe/Paris)."
        ),
        "Today is Saturday, 2026-11-07. The human is in [masked] (timezone: [masked])."
    );
    assert_eq!(
        mask_ambient_block_text(
            "Today is Saturday, 2026-11-07. (timezone: Europe/Paris; locale: fr-FR)"
        ),
        "Today is Saturday, 2026-11-07. (timezone: [masked]; locale: [masked])"
    );
    assert_eq!(
        mask_ambient_block_text("Today is Saturday, 2026-11-07. (locale: fr-FR)"),
        "Today is Saturday, 2026-11-07. (locale: [masked])"
    );
}

#[test]
fn mask_redacts_the_place_whole_and_keeps_the_date_sentence() {
    assert_eq!(
        mask_ambient_block_text("Today is Saturday, 2026-11-07. The human is in Paris, France."),
        "Today is Saturday, 2026-11-07. The human is in [masked]."
    );
    assert_eq!(
        mask_ambient_block_text("Today is Saturday, 2026-11-07. The human is in the office."),
        "Today is Saturday, 2026-11-07. The human is in [masked]."
    );
}

#[test]
fn mask_anchors_the_fact_parenthetical_on_its_known_openers() {
    assert_eq!(
        mask_ambient_block_text(
            "Today is Saturday, 2026-11-07. The human is in Soho (London) (timezone: Europe/Paris; locale: en-GB)."
        ),
        "Today is Saturday, 2026-11-07. The human is in [masked] (timezone: [masked]; locale: [masked])."
    );
    assert_eq!(
        mask_ambient_block_text(
            "Today is Saturday, 2026-11-07. The human is in Soho (London) (timezone: Europe/Paris)."
        ),
        "Today is Saturday, 2026-11-07. The human is in [masked] (timezone: [masked])."
    );
}

#[test]
fn mask_keeps_the_date_only_block_and_every_non_block_byte_verbatim() {
    assert_eq!(
        mask_ambient_block_text("Today is Saturday, 2026-11-07."),
        "Today is Saturday, 2026-11-07."
    );
    assert_eq!(
        mask_ambient_block_text("You are Atlas. Answer as Atlas."),
        "You are Atlas. Answer as Atlas."
    );
    assert_eq!(mask_ambient_block_text("hello"), "hello");
}

#[test]
fn mask_never_interprets_a_dollar_pattern_inside_a_fact_value() {
    assert_eq!(
        mask_ambient_block_text("Today is Saturday, 2026-11-07. (timezone: $&$1$`)"),
        "Today is Saturday, 2026-11-07. (timezone: [masked])"
    );
}

#[test]
fn mask_fails_closed_on_blocks_the_shared_anchors_do_not_recognize() {
    assert_eq!(
        mask_ambient_block_text("Today is Festivus, 2026-11-07."),
        "[masked]"
    );
    assert_eq!(
        mask_ambient_block_text("Today is Saturday, 2026-11-07! The human is in Paris."),
        "[masked]"
    );
    assert_eq!(
        mask_ambient_block_text("Today is Saturday, 2026-11-07. What time is it there?"),
        "[masked]"
    );
    assert_eq!(
        mask_ambient_block_text(
            "Today is Saturday, 2026-11-07. (note: hi; timezone: Europe/Paris)"
        ),
        "[masked]"
    );
    assert_eq!(
        mask_ambient_block_text(
            "Today is Saturday, 2026-11-07. The human is in Paris (timezone: Europe/Paris). Trailing sentence."
        ),
        "[masked]"
    );
    assert_eq!(
        mask_ambient_block_text("Today is Saturday, 2026-11-07. (locale: fr-FR) more"),
        "[masked]"
    );
}

#[test]
fn mask_redacts_an_unparseable_observation_input_wholesale() {
    assert_eq!(
        masked(r#"{"message":"hi","ambient":{"timezone":"Europe/Paris"#),
        "\"[masked]\""
    );
}

#[test]
fn mask_redacts_non_string_observation_lanes_wholesale() {
    assert_eq!(
        mask_attribute_value(&Attr::I64(42)),
        Some(Attr::String("\"[masked]\"".into()))
    );
}

#[test]
fn mask_shapes_a_parseable_input_with_member_names_surviving() {
    let out: serde_json::Value = serde_json::from_str(&masked(
        r#"{"message":"hi","ambient":{"timezone":"Europe/Paris","locale":"fr-FR","location":{"city":"Paris","region":"Île-de-France","country":"France"}}}"#,
    ))
    .unwrap();
    assert_eq!(
        out,
        json!({
            "message": "hi",
            "ambient": {"timezone": "[masked]", "locale": "[masked]", "location": "[masked]"}
        })
    );
}

#[test]
fn mask_masks_nested_message_shapes_and_keeps_untouched_bytes_verbatim() {
    let text = "Today is Saturday, 2026-11-07. The human is in Paris (timezone: Europe/Paris).";
    let masked_text =
        "Today is Saturday, 2026-11-07. The human is in [masked] (timezone: [masked]).";
    let encoded = serde_json::to_string(&json!({
        "messages": [text, {"kwargs": {"content": text}}, {"content": [{"type": "text", "text": text}]}],
        "untouched": "plain text",
    }))
    .unwrap();
    let out: serde_json::Value = serde_json::from_str(&masked(&encoded)).unwrap();
    assert_eq!(
        out,
        json!({
            "messages": [masked_text, {"kwargs": {"content": masked_text}}, {"content": [{"type": "text", "text": masked_text}]}],
            "untouched": "plain text",
        })
    );
    let clean = r#"{"value":[1,null]}"#;
    assert_eq!(masked(clean), clean);
}

#[test]
fn mask_takes_a_bare_text_lane_through_the_block_grammar() {
    assert_eq!(
        masked("Today is Saturday, 2026-11-07. The human is in Paris (timezone: Europe/Paris)."),
        "Today is Saturday, 2026-11-07. The human is in [masked] (timezone: [masked])."
    );
    assert_eq!(
        masked("Today is Saturday, 2026-11-07. (note: hi)"),
        "[masked]"
    );
    assert_eq!(masked("hello"), "hello");
}
