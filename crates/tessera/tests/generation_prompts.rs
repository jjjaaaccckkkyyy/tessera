//! T4: bundled prompts, identity rendering, ambient text, assembly order.
//! Failing first: `tessera::generation::prompts` does not exist yet.

use serde_json::json;
use tessera::generation::prompts::{
    BUNDLED_CORE_TEMPLATE, BUNDLED_IDENTITY_TEMPLATE, BUNDLED_PERSONA_TEMPLATE,
    TOOL_GUIDANCE_BLOCK, ambient_block, assemble, render_identity,
};

#[test]
fn bundled_bodies_match_the_source_contract() {
    assert!(BUNDLED_CORE_TEMPLATE.starts_with("## Who you are\n"));
    assert!(BUNDLED_CORE_TEMPLATE.contains("made with Minds by Animoca Brands"));
    assert!(BUNDLED_CORE_TEMPLATE.contains("## How to answer"));
    assert!(BUNDLED_CORE_TEMPLATE.contains("## Careful topics"));
    assert!(BUNDLED_CORE_TEMPLATE.contains("## About Minds"));
    assert_eq!(BUNDLED_PERSONA_TEMPLATE, "");
    assert!(BUNDLED_IDENTITY_TEMPLATE.contains("{{agentName}}"));
    assert!(!BUNDLED_IDENTITY_TEMPLATE.contains("mindName"));
    assert!(!BUNDLED_IDENTITY_TEMPLATE.contains("archetype"));
    assert!(TOOL_GUIDANCE_BLOCK.contains("parallel"));
}

#[test]
fn identity_renders_with_a_name_and_bare_without_one() {
    assert_eq!(
        render_identity(BUNDLED_IDENTITY_TEMPLATE, Some("Atlas")),
        "You are Atlas, an agent working for the person messaging you."
    );
    assert_eq!(
        render_identity(BUNDLED_IDENTITY_TEMPLATE, None),
        "You are an agent working for the person messaging you."
    );
    assert_eq!(
        render_identity(BUNDLED_IDENTITY_TEMPLATE, Some("  ")),
        "You are an agent working for the person messaging you.",
        "a blank name renders bare, never as empty words"
    );
}

#[test]
fn identity_stays_compatible_with_served_mind_templates() {
    // Langfuse-served bodies may still carry the old variables (prompts.md);
    // they render against agentName with archetype always empty.
    assert_eq!(
        render_identity(
            "You are {{mindName}}{{#archetype}}, a {{archetype}}{{/archetype}}.",
            Some("Atlas")
        ),
        "You are Atlas."
    );
    assert_eq!(
        render_identity(
            "You are {{mindName}}{{#archetype}}, a {{archetype}}{{/archetype}}.",
            None
        ),
        "You are ."
    );
    assert_eq!(
        render_identity("Hello {{unknown}}!", Some("Atlas")),
        "Hello {{unknown}}!",
        "placeholders outside the vocabulary stay literal"
    );
}

#[test]
fn ambient_always_carries_the_utc_date_sentence() {
    let monday = chrono::DateTime::parse_from_rfc3339("2026-11-16T10:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    assert_eq!(ambient_block(monday, None), "Today is Monday, 2026-11-16.");
    let friday = chrono::DateTime::parse_from_rfc3339("2026-11-20T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let ambient = json!({"timezone": "Asia/Hong_Kong", "locale": "en-HK"});
    assert_eq!(
        ambient_block(friday, Some(&ambient)),
        "Today is Friday, 2026-11-20. (timezone: Asia/Hong_Kong; locale: en-HK)"
    );
    let placed = json!({
        "location": {"city": "Paris", "country": "France"},
        "timezone": "Europe/Paris",
    });
    assert_eq!(
        ambient_block(friday, Some(&placed)),
        "Today is Friday, 2026-11-20. The human is in Paris, France (timezone: Europe/Paris)."
    );
    let labelled = json!({"location": {"label": "home"}});
    assert_eq!(
        ambient_block(friday, Some(&labelled)),
        "Today is Friday, 2026-11-20. The human is in home."
    );
}

#[test]
fn assembly_keeps_the_source_order_and_omits_blank_levels() {
    let messages = assemble(
        "CORE",
        None,
        None,
        "",
        &[],
        "IDENTITY",
        "AMBIENT",
        "hi",
        false,
    );
    let texts: Vec<(&str, &str)> = messages
        .iter()
        .map(|m| (m.role.as_str(), m.text.as_str()))
        .collect();
    assert_eq!(
        texts,
        vec![
            ("system", "CORE"),
            ("system", "IDENTITY"),
            ("system", "AMBIENT"),
            ("human", "hi"),
        ]
    );

    // Blank persona and dynamic omit; a whitespace summary omits.
    let messages = assemble(
        "CORE",
        Some(""),
        Some("   "),
        "  \n ",
        &[],
        "IDENTITY",
        "AMBIENT",
        "hi",
        false,
    );
    assert_eq!(messages.len(), 4);

    // Full stack with replayed exchanges in order.
    let messages = assemble(
        "CORE",
        Some("PERSONA"),
        Some("DYNAMIC"),
        "  SUMMARY  ",
        &[("human", "first"), ("ai", "second")],
        "IDENTITY",
        "AMBIENT",
        "third",
        false,
    );
    let texts: Vec<(&str, &str)> = messages
        .iter()
        .map(|m| (m.role.as_str(), m.text.as_str()))
        .collect();
    assert_eq!(
        texts,
        vec![
            ("system", "CORE"),
            ("system", "PERSONA"),
            ("system", "DYNAMIC"),
            ("system", "SUMMARY"),
            ("human", "first"),
            ("ai", "second"),
            ("system", "IDENTITY"),
            ("system", "AMBIENT"),
            ("human", "third"),
        ]
    );
}

#[test]
fn tool_guidance_appends_to_the_core_only_when_tools_are_bound() {
    let plain = assemble("CORE", None, None, "", &[], "ID", "AMB", "hi", false);
    assert_eq!(plain[0].text, "CORE");
    let bound = assemble("CORE", None, None, "", &[], "ID", "AMB", "hi", true);
    assert_eq!(
        bound[0].text,
        format!("CORE {TOOL_GUIDANCE_BLOCK}"),
        "one space joins the block to the core"
    );
}
