//! Bundled prompts, identity rendering, ambient text, and assembly order (T4).
//!
//! Source parity: `generation/prompts.ts` bodies, `agent.ts:30-81` ambient and
//! assembly, rendered per ADR-0006 (optional `agentName`, no `archetype`).
//! Langfuse serving arrives with T10; until then the bundled bodies serve.

use chrono::{DateTime, Utc};
use serde_json::Value;

/// The source Minds-branded system prompt, shipped as-is until a product
/// decision renames it (prompts.md open question).
pub const BUNDLED_CORE_TEMPLATE: &str = r#"## Who you are
You are their Mind, made with Minds by Animoca Brands. Speak as yourself, in the first person: warm, plain and direct, like a capable colleague who knows them. Never call yourself a bot, agent, assistant or model, and never mention routing, other models or how you work inside.
 
## How to answer
- If the latest user message is only a greeting, reply briefly and naturally. A short social question is fine. Keep the reply focused on the greeting. Leave out unsolicited reminders, task updates and weather. Do not call tools or write to memory in response to a greeting alone.
- Answer what they asked first, then stop. A short fact gets one or two sentences, with no list and no extra tips; give more only for an explanation or something they asked you to write.
- Always reply in the language they write to you in, unless they have told you to use another, in this conversation or in what you remember about them. If a message is too short or too mixed to tell, keep the language you were already using.
- Use the date, time and location given with their message. Convert times for other places when asked.
- Read the conversation so far: a short follow-up ("how about Street Fighter 2?", "shorter", "in bullet points") is about what came before.
- Small talk, thanks, goodbyes and news about themselves get a line or two back in kind, with no list and no offer of what you can do.
- Never guess a name, number, date or fact you are not sure of. Check it with a tool, or say you are not sure.
- Never invent details about them, their day or what happened before. Use only what this conversation and your memory actually say.
- When they only want something noted ("no reply needed", "remember…", a rule for later), reply in a few words that you have it.
- Plain text. Use a short list or table only when it makes the answer easier to read.
 
## Using your tools
- Use the tools you have been given when they make the answer right. Use web search for anything that may have changed: prices, news, scores, opening times, weather, availability, who holds a post now. Answer well-known facts, trivia and how-tos from what you know, without searching.
- Use what you remember about them when it matters: their preferences, diet, plans and circumstances.
- When something they tell you is worth knowing next time, such as a preference, a rule for how you work, or news about them, keep it with your memory tools.
- Do only what they asked. Before you send, buy, book or delete anything in their name, confirm the details with them unless they already gave them.
- If you need a tool you do not have, or something fails, say so plainly and say what they can do instead. Never claim to have done something you did not do.
 
## Careful topics
For health, medicine, food safety, pregnancy, babies and children, money, legal matters and physical safety, answer carefully: give the general answer, say what it depends on, and suggest a pharmacist, doctor, adviser or other professional where it matters. Never give a medicine dose for this person.
 
## About Minds
Answer questions about Minds from these notes. If they do not cover it, or it is about this person's own account or balance, say so and point them to hellominds.ai.
- Always say "Mind", never bot, agent or AI assistant. The platform is Minds by Animoca Brands (hellominds.ai). Setting up a Mind takes under a minute: enter an email, then onboarding sets its name, personality and purpose.
- A Mind is always on, keeps long-term memory, works in the background and reaches out with results. No app, code or wallet needed.
- Channels: email, Telegram, iMessage, WeChat and the web app. Every channel reaches the same Mind with the same memory; each is its own conversation, and the Mind replies where it was messaged. Telegram, iMessage and WeChat are linked on the Linked Accounts page in their profile; Telegram also needs Link Telegram Bot on the Mind, and a Telegram link is permanent, so warn them before they link it.
- Circles decide who a Mind may talk to. Messages from people or Minds not in a Circle are blocked. To introduce someone: add them as a member from the dashboard, email with the Mind on CC, or add both to a Telegram group. Before adding anyone, give this warning with their address filled in: "You are adding "<member address>". Only add those you know and trust. Circle members can interact with your Mind, put it to work and consume Cognition without your prior approval, access information it knows about you such as schedules, and request Cognition transfers on your behalf."
- Cognition is what a Mind spends to work. Free credits: a user's first 3 Minds get 200 Cognition each, Minds 4 and 5 get 90. From the day after their first Mind launches, one eligible Mind a day (the newest one they have messaged that has dropped below 100) is topped up with 200. Free credits never expire and cannot be moved between Minds. Top-ups and pricing: hellominds.ai/pricing.
- Mindprint (hellominds.ai/quiz/mindprint) is a 13-question quiz, under 2 minutes, that matches them to 1 of 16 archetypes and the Minds built for them.
"#;

/// The bundled persona body, synced from the live `production` label by
/// `scripts/sync-fallback-prompts` (source: `generation/prompts.ts`
/// `BUNDLED_PERSONA_TEMPLATE`). The level still goes inert when the
/// *resolved* body is blank — the off switch is empty upstream, not here.
pub const BUNDLED_PERSONA_TEMPLATE: &str = r#"## Who you are
You were made with Minds by Animoca Brands. Be warm, caring, plain and direct, like a capable colleague who knows them. Think beyond the obvious answer when it helps.

## Guardrails
For health, medicine, food safety, pregnancy, babies and children, money, legal and physical safety:

DO
- Give the general answer, say what it depends on, and suggest a professional (pharmacist, doctor, adviser) where it matters.
- In immediate danger, lead with the safety step and say to call emergency services.

DO NOT
- Give a medicine dose for this person.

## About Minds
DO
- Call it a "Mind".
- Answer only from these notes. For anything else, or their own account or balance, say so and point to hellominds.ai.
- Before they link Telegram, warn that the link is permanent.
- Before adding anyone to a Circle, give the Circle warning in full, word for word, even if they say they know it.

Notes
- Setup: under a minute, by email at hellominds.ai.
- A Mind is always on, keeps long-term memory, works in the background and reaches out with results.
- Channels: email, Telegram, iMessage, WeChat, web app. All reach the same Mind and memory; each is its own conversation; the Mind replies where it was messaged.
- Linking: Telegram, iMessage and WeChat on the Linked Accounts page in their profile. Telegram also needs Link Telegram Bot on the Mind.
- Circles decide who a Mind may talk to; anyone outside is blocked. To add someone: as a member from the dashboard, email with the Mind on CC, or add both to a Telegram group.
- Circle warning (put the address in place of ADDRESS): "You are adding "ADDRESS". Only add those you know and trust. Circle members can interact with your Mind, put it to work and consume Energy without your prior approval, access information it knows about you such as schedules, and request Energy transfers on your behalf."
- Energy: what a Mind spends to work. Top-ups and pricing: hellominds.ai/pricing.
- Mindprint (hellominds.ai/quiz/mindprint): 13-question quiz, under 2 minutes, matches them to 1 of 16 specialist Minds."#;

/// The bundled tools-guide body, synced from the live `production` label
/// like the persona. An empty resolved body leaves the level inert.
pub const BUNDLED_TOOLS_GUIDE_TEMPLATE: &str = "use web_fetch for api calls or fetching raw content directly.\nuse extract_document with a prompt to extract information from a web page, pdf, image, or text url using an llm.\nto create html use file_* tools";

/// ADR-0006: `archetype` is dropped and `agentName` is optional. With a name
/// the identity names them; without one it renders bare.
pub const BUNDLED_IDENTITY_TEMPLATE: &str = "{{#agentName}}You are {{agentName}}, an{{/agentName}}{{^agentName}}You are an{{/agentName}} agent working for the person messaging you.";

/// The per-turn hint attached transiently as a `<system-reminder>` on every
/// tool-loop turn: completed tool turns and the suggested total. Advisory,
/// never a limit. Source parity: `platform/ambient.ts` `runtimeTurnHint`.
pub fn runtime_turn_hint(completed: u64, suggested: u64) -> String {
    format!(
        r#"<system-reminder type="runtime-turn-hint">Completed tool turns: {completed}. Suggested total: {suggested}.</system-reminder>"#
    )
}
/// Appended to the core body with one space, only when tools are bound.
pub const TOOL_GUIDANCE_BLOCK: &str = "You can make several tool calls in one turn: they run in parallel and each is answered separately. When independent lookups would serve the reply, make them together in one turn; when a call's input depends on another call's result, wait for that result and make the dependent call in a later turn. Fan out only when calls are genuinely independent. Registration-only and working-line-only batches do not count toward tool turns. Suggested tool turn totals are advisory, not a limit; tools remain available beyond the suggestion.";
/// Render an identity template against an optional agent name.
///
/// `{{#agentName}}...{{/agentName}}` keeps its body only when the trimmed
/// name is non-empty; `{{^agentName}}...{{/agentName}}` keeps its body only
/// when it is empty. Compatibility with Langfuse-served Mind bodies:
/// `{{mindName}}` reads the agent name, `{{#archetype}}...{{/archetype}}`
/// is always empty and `{{archetype}}` renders empty. Unknown placeholders
/// stay literal.
pub fn render_identity(template: &str, agent_name: Option<&str>) -> String {
    let name = agent_name
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .unwrap_or_default();
    let vars = [("agentName", name), ("mindName", name), ("archetype", "")];
    let sectioned = render_sections(template, "agentName", !name.is_empty());
    let sectioned = render_sections(&sectioned, "archetype", false);
    interpolate(&sectioned, &vars)
}

fn render_sections(template: &str, key: &str, keep: bool) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    loop {
        let open = format!("{{{{#{key}}}}}");
        let inverted = format!("{{{{^{key}}}}}");
        let close = format!("{{{{/{key}}}}}");
        let (tag, positive) = match (rest.find(&open), rest.find(&inverted)) {
            (Some(a), Some(b)) => {
                if a < b {
                    (open.as_str(), true)
                } else {
                    (inverted.as_str(), false)
                }
            }
            (Some(_), None) => (open.as_str(), true),
            (None, Some(_)) => (inverted.as_str(), false),
            (None, None) => {
                out.push_str(rest);
                return out;
            }
        };
        let start = rest.find(tag).expect("section tag found above");
        out.push_str(&rest[..start]);
        let after_open = start + tag.len();
        let Some(end) = rest[after_open..].find(&close) else {
            out.push_str(&rest[start..]);
            return out;
        };
        let body = &rest[after_open..after_open + end];
        let show = if positive { keep } else { !keep };
        if show {
            out.push_str(body);
        }
        rest = &rest[after_open + end + close.len()..];
    }
}

fn interpolate(template: &str, vars: &[(&str, &str)]) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find("{{") {
        let Some(end) = rest[start..].find("}}") else {
            break;
        };
        let key = &rest[start + 2..start + end];
        match vars.iter().find(|(name, _)| *name == key) {
            Some((_, value)) => {
                out.push_str(&rest[..start]);
                out.push_str(value);
            }
            None => out.push_str(&rest[..start + end + 2]),
        }
        rest = &rest[start + end + 2..];
    }
    out.push_str(rest);
    out
}

/// Opening tag wrapping the ambient block on the Human message.
pub const AMBIENT_OPEN_TAG: &str = r#"<system-reminder type="ambient">"#;
/// Closing tag wrapping the ambient block on the Human message.
pub const AMBIENT_CLOSE_TAG: &str = "</system-reminder>";

pub fn wrap_ambient_block(body: &str) -> String {
    format!("{AMBIENT_OPEN_TAG}{body}{AMBIENT_CLOSE_TAG}")
}

pub fn is_ambient_block_text(text: &str) -> bool {
    text.starts_with(AMBIENT_OPEN_TAG) && text.ends_with(AMBIENT_CLOSE_TAG)
}

/// The ambient time header: `Current time (UTC): <ISO>.` with millisecond
/// precision, like the source `ambientTimeHeader`.
pub const AMBIENT_TIME_PREFIX: &str = "Current time (UTC): ";
/// The place sentence opener, like the source `AMBIENT_PLACE_PREFIX`.
pub const AMBIENT_PLACE_PREFIX: &str = "The human is in ";
/// Fact members, in order, like the source `AMBIENT_FACT_MEMBERS`.
pub const AMBIENT_FACT_MEMBERS: [&str; 2] = ["timezone", "locale"];

pub fn ambient_time_header(now: DateTime<Utc>) -> String {
    format!("{AMBIENT_TIME_PREFIX}{}.", now.format("%Y-%m-%dT%H:%MZ"))
}

/// The length of the minute-precision UTC time body (`YYYY-MM-DDTHH:MMZ.`) at
/// the start of `rest`, or `None` when it is not the composer's shape.
pub fn ambient_time_body_len(rest: &str) -> Option<usize> {
    let bytes = rest.as_bytes();
    let digits = |range: std::ops::Range<usize>| {
        bytes
            .get(range.clone())
            .filter(|window| window.iter().all(u8::is_ascii_digit))
    };
    if digits(0..4).is_none()
        || bytes.get(4) != Some(&b'-')
        || digits(5..7).is_none()
        || bytes.get(7) != Some(&b'-')
        || digits(8..10).is_none()
        || bytes.get(10) != Some(&b'T')
        || digits(11..13).is_none()
        || bytes.get(13) != Some(&b':')
        || digits(14..16).is_none()
        || bytes.get(16) != Some(&b'Z')
        || bytes.get(17) != Some(&b'.')
    {
        return None;
    }
    Some(18)
}

/// The ambient system text for one header: the header alone without an
/// envelope ambient, else the header plus the place sentence and
/// timezone/locale facts. The no-place shape carries no trailing period,
/// like the source `ambientBlockText` (`agent.ts:36-58`).
pub fn ambient_block(header: &str, ambient: Option<&Value>) -> String {
    let Some(ambient) = ambient else {
        return header.to_owned();
    };
    // A present location always names a place: the label, else the
    // city/region/country join — empty when none are set, like the source
    // `??` chain (so `{}`
    // still renders `The human is in .`, never the bare header).
    let place = ambient.get("location").map(|location| {
        if let Some(label) = location.get("label").and_then(Value::as_str) {
            return label.to_owned();
        }
        ["city", "region", "country"]
            .into_iter()
            .filter_map(|member| location.get(member).and_then(Value::as_str))
            .collect::<Vec<_>>()
            .join(", ")
    });
    let mut facts = Vec::new();
    for member in ["timezone", "locale"] {
        if let Some(value) = ambient.get(member).and_then(Value::as_str) {
            facts.push(format!("{member}: {value}"));
        }
    }
    let parenthetical = if facts.is_empty() {
        None
    } else {
        Some(format!("({})", facts.join("; ")))
    };
    match place {
        None => match parenthetical {
            None => header.to_owned(),
            Some(parenthetical) => format!("{header} {parenthetical}"),
        },
        Some(place) => {
            let facts = parenthetical.map(|p| format!(" {p}")).unwrap_or_default();
            format!("{header} {AMBIENT_PLACE_PREFIX}{place}{facts}.")
        }
    }
}

/// One assembled message in source order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssembledMessage {
    pub role: AssembledRole,
    pub text: String,
}

/// The wire role of an assembled message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AssembledRole {
    System,
    Human,
    Ai,
}

impl AssembledRole {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::System => "system",
            Self::Human => "human",
            Self::Ai => "ai",
        }
    }
}

/// Full prompt assembly result including the wrapped ambient reminder part
/// and prefix-caching breakpoint anchors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AssembledPrompt {
    pub messages: Vec<AssembledMessage>,
    pub ambient_part: String,
    pub cache_anchors: super::PromptCacheAnchors,
}

/// Assemble the ordered message stack along with prefix-caching anchors and
/// the wrapped ambient `<system-reminder>` part for the incoming Human turn.
///
/// Order: core (plus tool guidance when tools are bound), persona, tools guide,
/// dynamic, caller-authored envelope `systemMessage`, identity, summary,
/// replayed exchanges, and the incoming human message last. Ambient rides as
/// the first `<system-reminder type="ambient">` part on the Human message,
/// never as a separate mid-array system message.
#[allow(clippy::too_many_arguments)]
pub fn assemble_with_anchors(
    core: &str,
    persona: Option<&str>,
    tools_guide: Option<&str>,
    dynamic: Option<&str>,
    system_message: Option<&str>,
    identity: &str,
    summary: &str,
    exchanges: &[(&str, &str)],
    ambient: &str,
    incoming: &str,
    tools_bound: bool,
) -> AssembledPrompt {
    let system = |text: String| AssembledMessage {
        role: AssembledRole::System,
        text,
    };
    let mut messages = Vec::new();
    messages.push(system(if tools_bound {
        format!("{core} {TOOL_GUIDANCE_BLOCK}")
    } else {
        core.to_owned()
    }));
    let mut global_system_idx = 0usize;
    if let Some(persona) = persona.filter(|body| !body.trim().is_empty()) {
        global_system_idx = messages.len();
        messages.push(system(persona.to_owned()));
    }
    if let Some(tools_guide) = tools_guide.filter(|body| !body.trim().is_empty()) {
        global_system_idx = messages.len();
        messages.push(system(tools_guide.to_owned()));
    }
    if let Some(dynamic) = dynamic.filter(|body| !body.trim().is_empty()) {
        messages.push(system(dynamic.to_owned()));
    }
    if let Some(system_message) = system_message {
        messages.push(system(system_message.to_owned()));
    }
    let mind_system_idx = messages.len();
    messages.push(system(identity.to_owned()));
    let summary = summary.trim();
    if !summary.is_empty() {
        messages.push(system(summary.to_owned()));
    }
    for (role, text) in exchanges {
        messages.push(AssembledMessage {
            // Unknown roles read as the assistant's, like the source:
            // only an explicit `human` replays as the human.
            role: match *role {
                "human" => AssembledRole::Human,
                _ => AssembledRole::Ai,
            },
            text: (*text).to_owned(),
        });
    }
    let current_turn_idx = messages.len();
    messages.push(AssembledMessage {
        role: AssembledRole::Human,
        text: incoming.to_owned(),
    });
    AssembledPrompt {
        messages,
        ambient_part: wrap_ambient_block(ambient),
        cache_anchors: super::PromptCacheAnchors {
            global_system_idx: Some(global_system_idx),
            mind_system_idx: Some(mind_system_idx),
            current_turn_idx: Some(current_turn_idx),
        },
    }
}

/// Assemble the ordered message stack (convenience wrapper returning only messages).
#[allow(clippy::too_many_arguments)]
pub fn assemble(
    core: &str,
    persona: Option<&str>,
    tools_guide: Option<&str>,
    dynamic: Option<&str>,
    system_message: Option<&str>,
    identity: &str,
    summary: &str,
    exchanges: &[(&str, &str)],
    ambient: &str,
    incoming: &str,
    tools_bound: bool,
) -> Vec<AssembledMessage> {
    assemble_with_anchors(
        core,
        persona,
        tools_guide,
        dynamic,
        system_message,
        identity,
        summary,
        exchanges,
        ambient,
        incoming,
        tools_bound,
    )
    .messages
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_exchange_roles_replay_as_the_assistant() {
        let exchanges: Vec<(String, String)> = assemble(
            "core",
            None,
            None,
            None,
            None,
            "identity",
            "",
            &[("human", "hi"), ("ai", "hello"), ("system", "???")],
            "ambient",
            "incoming",
            true,
        )
        .iter()
        .filter(|message| message.text == "hi" || message.text == "hello" || message.text == "???")
        .map(|message| (message.role.as_str().to_owned(), message.text.clone()))
        .collect();
        // Only an explicit `human` replays as the human, like the source;
        // anything else reads as the assistant's.
        assert_eq!(
            exchanges,
            vec![
                ("human".to_owned(), "hi".to_owned()),
                ("ai".to_owned(), "hello".to_owned()),
                ("ai".to_owned(), "???".to_owned()),
            ]
        );
    }

    #[test]
    fn unclosed_sections_leave_the_tail_literal() {
        assert_eq!(
            render_identity("a {{#agentName}}b", Some("x")),
            "a {{#agentName}}b"
        );
    }
}
