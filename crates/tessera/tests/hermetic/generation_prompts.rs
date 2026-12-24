//! T4: bundled prompts, identity rendering, ambient text, assembly order.
//! Failing first: `tessera::generation::prompts` does not exist yet.

use serde_json::json;
use tessera::generation::prompts::{
    AMBIENT_PLACE_PREFIX, AMBIENT_TIME_PREFIX, BUNDLED_CORE_TEMPLATE, BUNDLED_IDENTITY_TEMPLATE,
    BUNDLED_PERSONA_TEMPLATE, BUNDLED_TOOLS_GUIDE_TEMPLATE, TOOL_GUIDANCE_BLOCK, ambient_block,
    ambient_time_header, assemble, render_identity,
};

#[test]
fn bundled_bodies_match_the_source_contract() {
    assert!(BUNDLED_CORE_TEMPLATE.starts_with("## Who you are\n"));
    assert!(BUNDLED_CORE_TEMPLATE.contains("## How to answer"));
    assert!(BUNDLED_CORE_TEMPLATE.contains("## Careful topics"));
    assert!(
        BUNDLED_PERSONA_TEMPLATE.starts_with("## Who you are\n"),
        "persona ships the live production body; the inert off switch is an empty resolved body"
    );
    assert!(BUNDLED_PERSONA_TEMPLATE.contains("## Guardrails"));
    assert_eq!(
        BUNDLED_TOOLS_GUIDE_TEMPLATE,
        "use web_fetch for api calls or fetching raw content directly.\nuse extract_document with a prompt to extract information from a web page, pdf, image, or text url using an llm.\nto create html use file_* tools"
    );
    assert!(BUNDLED_IDENTITY_TEMPLATE.contains("{{agentName}}"));
    assert!(!BUNDLED_IDENTITY_TEMPLATE.contains("mindName"));
    assert!(!BUNDLED_IDENTITY_TEMPLATE.contains("archetype"));
    assert!(TOOL_GUIDANCE_BLOCK.contains("parallel"));

    let forbidden = [
        "mind",
        "minds",
        "mindprint",
        "animoca",
        "hellominds",
        "cognition",
        "circle",
        "circles",
    ];
    for (name, body) in [
        ("BUNDLED_CORE_TEMPLATE", BUNDLED_CORE_TEMPLATE),
        ("BUNDLED_PERSONA_TEMPLATE", BUNDLED_PERSONA_TEMPLATE),
        ("BUNDLED_TOOLS_GUIDE_TEMPLATE", BUNDLED_TOOLS_GUIDE_TEMPLATE),
        ("BUNDLED_IDENTITY_TEMPLATE", BUNDLED_IDENTITY_TEMPLATE),
        ("TOOL_GUIDANCE_BLOCK", TOOL_GUIDANCE_BLOCK),
    ] {
        let lower = body.to_ascii_lowercase();
        for word in lower.split(|c: char| !c.is_ascii_alphabetic()) {
            assert!(
                !forbidden.contains(&word),
                "{name} must not contain branding token {word:?}"
            );
        }
    }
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
fn ambient_matches_the_source_header_place_and_facts() {
    assert_eq!(AMBIENT_TIME_PREFIX, "Current time (UTC): ");
    assert_eq!(AMBIENT_PLACE_PREFIX, "The human is in ");
    let monday = chrono::DateTime::parse_from_rfc3339("2026-11-16T10:00:00.000Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let header = ambient_time_header(monday);
    assert_eq!(header, "Current time (UTC): 2026-11-16T10:00Z.");
    assert_eq!(ambient_block(&header, None), header);
    let friday = chrono::DateTime::parse_from_rfc3339("2026-11-20T00:00:00.000Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let friday_header = ambient_time_header(friday);
    let ambient = json!({"timezone": "Asia/Hong_Kong", "locale": "en-HK"});
    // No place: the header carries the facts parenthetical with no trailing
    // period, like the source.
    assert_eq!(
        ambient_block(&friday_header, Some(&ambient)),
        "Current time (UTC): 2026-11-20T00:00Z. (timezone: Asia/Hong_Kong; locale: en-HK)"
    );
    let placed = json!({
        "location": {"city": "Paris", "country": "France"},
        "timezone": "Europe/Paris",
    });
    assert_eq!(
        ambient_block(&friday_header, Some(&placed)),
        "Current time (UTC): 2026-11-20T00:00Z. The human is in Paris, France (timezone: Europe/Paris)."
    );
    let labelled = json!({"location": {"label": "home"}});
    assert_eq!(
        ambient_block(&friday_header, Some(&labelled)),
        "Current time (UTC): 2026-11-20T00:00Z. The human is in home."
    );
    // A present but empty location still names a place, like the source
    // `??` chain: never the bare header.
    let empty_place = json!({"location": {}});
    assert_eq!(
        ambient_block(&friday_header, Some(&empty_place)),
        "Current time (UTC): 2026-11-20T00:00Z. The human is in ."
    );
    // Seconds and sub-seconds truncate (never round) to minute precision.
    let truncated = ambient_time_header(
        chrono::DateTime::parse_from_rfc3339("2026-11-16T10:00:59.999999999Z")
            .unwrap()
            .with_timezone(&chrono::Utc),
    );
    assert_eq!(truncated, "Current time (UTC): 2026-11-16T10:00Z.");
}

#[test]
fn assembly_keeps_the_source_order_and_omits_blank_levels() {
    // Identity rides right after the dynamic level, ahead of the summary
    // and exchanges — never at the tail.
    let messages = assemble(
        "CORE",
        None,
        None,
        None,
        None,
        "IDENTITY",
        "",
        &[],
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
        vec![("system", "CORE"), ("system", "IDENTITY"), ("human", "hi"),]
    );

    // Blank persona, tools guide, and dynamic omit; a whitespace summary
    // omits; identity never omits.
    let messages = assemble(
        "CORE",
        Some(""),
        Some("  "),
        Some("   "),
        None,
        "IDENTITY",
        "  \n ",
        &[],
        "AMBIENT",
        "hi",
        false,
    );
    assert_eq!(messages.len(), 3);

    // Full stack with replayed exchanges in order.
    let messages = assemble(
        "CORE",
        Some("PERSONA"),
        Some("GUIDE"),
        Some("DYNAMIC"),
        Some("  CALLER SYSTEM  "),
        "IDENTITY",
        "  SUMMARY  ",
        &[("human", "first"), ("ai", "second")],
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
            ("system", "GUIDE"),
            ("system", "DYNAMIC"),
            ("system", "  CALLER SYSTEM  "),
            ("system", "IDENTITY"),
            ("system", "SUMMARY"),
            ("human", "first"),
            ("ai", "second"),
            ("human", "third"),
        ]
    );
}

#[test]
fn tool_guidance_appends_to_the_core_only_when_tools_are_bound() {
    let plain = assemble(
        "CORE",
        None,
        None,
        None,
        None,
        "ID",
        "",
        &[],
        "AMB",
        "hi",
        false,
    );
    assert_eq!(plain[0].text, "CORE");
    let bound = assemble(
        "CORE",
        None,
        None,
        None,
        None,
        "ID",
        "",
        &[],
        "AMB",
        "hi",
        true,
    );
    assert_eq!(
        bound[0].text,
        format!("CORE {TOOL_GUIDANCE_BLOCK}"),
        "one space joins the block to the core"
    );
}
