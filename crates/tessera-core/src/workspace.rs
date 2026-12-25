//! Workspace domain types, boundary validators, and group mention routing.
//!
//! Shared across `tessera-store`, `tessera-http`, and `tessera-worker`.

use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::envelope::RouteService;

/// Maximum byte length of a normalized agent handle.
pub const MAX_AGENT_HANDLE_LEN: usize = 32;
/// Minimum number of agents in a group thread.
pub const MIN_GROUP_AGENTS: usize = 2;
/// Maximum number of agents in a group thread.
pub const MAX_GROUP_AGENTS: usize = 6;
/// Default agent-to-agent handoff hop limit for a thread.
pub const DEFAULT_HANDOFF_HOPS: u8 = 3;
/// Hard ceiling on agent-to-agent handoff hops.
pub const MAX_HANDOFF_HOPS: u8 = 6;
/// Hard cap on total handoff dispatches triggered from a single root turn.
/// Enforced alongside `max_handoff_hops` to prevent `O(N^H)` fan-out.
pub const MAX_HANDOFF_DISPATCHES_PER_ROOT: usize = 12;
/// Maximum allowed routine cadence: 30 days.
pub const MAX_ROUTINE_INTERVAL_SECS: u64 = 30 * 24 * 3600;

mod opt_route_service {
    use serde::{Deserialize, Deserializer, Serializer, de::Error as _};

    use crate::envelope::RouteService;

    pub fn serialize<S>(value: &Option<RouteService>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(service) => serializer.serialize_some(service.as_str()),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<RouteService>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let raw = Option::<String>::deserialize(deserializer)?;
        match raw.as_deref() {
            None => Ok(None),
            Some("openrouter") => Ok(Some(RouteService::OpenRouter)),
            Some("isoquant") => Ok(Some(RouteService::Isoquant)),
            Some(other) => Err(D::Error::custom(format!(
                "invalid route service '{other}': expected 'openrouter' or 'isoquant'"
            ))),
        }
    }
}

/// User-scoped agent persona and optional route override.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AgentRecord {
    pub agent_id: String,
    pub handle: String,
    pub name: String,
    pub role: String,
    #[serde(default, with = "opt_route_service")]
    pub service: Option<RouteService>,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub avatar_color: String,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

/// Whether a thread routes to one agent or a multi-agent group.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ThreadKind {
    Direct,
    Group,
}

/// Workspace conversation thread metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadRecord {
    pub thread_id: String,
    pub title: String,
    pub kind: ThreadKind,
    pub participant_agent_ids: Vec<String>,
    pub max_handoff_hops: u8,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
    pub last_message_at_ms: Option<u64>,
    pub last_preview: Option<String>,
}

/// Lifecycle state of one generation inside a workspace thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GenerationStatus {
    Queued,
    Running,
    Delivered,
    Failed,
}

impl GenerationStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Delivered => "delivered",
            Self::Failed => "failed",
        }
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Delivered | Self::Failed)
    }
}

/// Compact tool execution summary persisted with a thread message.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCallSummary {
    pub name: String,
    pub status: String,
    pub detail: Option<String>,
}

/// Compact token and cost usage persisted with a settled thread message.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub total_tokens: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cached_input_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_usd: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_estimated: Option<bool>,
}

/// Per-generation thread metadata persisted at send time so mid-stream page
/// reloads never orphan an in-flight AI bubble before `ContextStore` commits.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThreadMessageMeta {
    pub generation_id: String,
    pub root_generation_id: String,
    pub thread_id: String,
    pub agent_id: String,
    pub agent_handle: String,
    pub agent_name: String,
    pub prompt: String,
    pub reply_text: Option<String>,
    pub status: GenerationStatus,
    pub error: Option<String>,
    pub hop: u8,
    pub parent_generation_id: Option<String>,
    pub tool_calls: Vec<ToolCallSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<MessageUsage>,
    pub created_at_ms: u64,
    pub settled_at_ms: Option<u64>,
}

/// Scheduled recurring prompt bound to one agent and thread.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoutineRecord {
    pub routine_id: String,
    pub name: String,
    pub agent_id: String,
    pub thread_id: String,
    pub prompt: String,
    pub interval_secs: u64,
    pub enabled: bool,
    pub next_run_at_ms: u64,
    pub last_run_at_ms: Option<u64>,
    pub last_generation_id: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

fn is_reserved_agent_handle(handle: &str) -> bool {
    matches!(handle, "everyone" | "all")
}

/// Normalizes and validates an agent handle.
///
/// Strips one optional leading `@`, ASCII-lowercases the remainder, enforces
/// `[a-z0-9][a-z0-9_-]{0,31}`, and rejects reserved group handles (`everyone`,
/// `all`).
pub fn normalize_agent_handle(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    let stripped = trimmed.strip_prefix('@').unwrap_or(trimmed);
    let normalized = stripped.to_ascii_lowercase();

    if normalized.is_empty() || normalized.len() > MAX_AGENT_HANDLE_LEN {
        return Err(format!(
            "handle must be 1 to {MAX_AGENT_HANDLE_LEN} characters long"
        ));
    }

    let mut bytes = normalized.bytes();
    let first = bytes.next().expect("non-empty handle");
    if !first.is_ascii_alphanumeric() {
        return Err(format!(
            "handle '{normalized}' must start with an ASCII letter or digit"
        ));
    }
    if !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-') {
        return Err(format!(
            "handle '{normalized}' may only contain ASCII letters, digits, '_' or '-'"
        ));
    }

    if is_reserved_agent_handle(&normalized) {
        return Err(format!("handle '{normalized}' is reserved"));
    }

    Ok(normalized)
}

/// Derives a normalized, non-colliding agent handle from `name`.
///
/// Slugifies ASCII alphanumeric runs separated by `-`, falls back to
/// `"teammate"` when `name` contains no ASCII letters or digits, respects
/// [`MAX_AGENT_HANDLE_LEN`] even after appending collision suffixes (`-2`, `-3`,
/// ...), and avoids reserved handles (`everyone`, `all`).
pub fn derive_agent_handle<'a>(
    name: &str,
    existing_handles: impl IntoIterator<Item = &'a str>,
) -> String {
    let mut slug = String::with_capacity(name.len().min(MAX_AGENT_HANDLE_LEN));
    for ch in name.chars() {
        if ch.is_ascii_alphanumeric() {
            slug.push(ch.to_ascii_lowercase());
        } else if !slug.is_empty() && !slug.ends_with('-') {
            slug.push('-');
        }
    }
    let trimmed = slug.trim_matches('-');
    let raw_base = if trimmed.is_empty() {
        "teammate"
    } else {
        trimmed
    };
    let max_len = raw_base.len().min(MAX_AGENT_HANDLE_LEN);
    let base = raw_base[..max_len].trim_end_matches('-');
    let base = if base.is_empty() { "teammate" } else { base };

    let taken: HashSet<String> = existing_handles
        .into_iter()
        .map(|h| {
            let trimmed = h.trim();
            trimmed
                .strip_prefix('@')
                .unwrap_or(trimmed)
                .to_ascii_lowercase()
        })
        .collect();

    if !is_reserved_agent_handle(base) && !taken.contains(base) {
        return base.to_owned();
    }

    let mut suffix_num = 2u64;
    loop {
        let suffix = format!("-{suffix_num}");
        let max_prefix = MAX_AGENT_HANDLE_LEN.saturating_sub(suffix.len());
        let prefix = base[..base.len().min(max_prefix)].trim_end_matches('-');
        let prefix = if prefix.is_empty() {
            "teammate"
        } else {
            prefix
        };
        let candidate = format!("{prefix}{suffix}");
        if !is_reserved_agent_handle(&candidate) && !taken.contains(&candidate) {
            return candidate;
        }
        suffix_num += 1;
    }
}

/// Validates group thread participants: `MIN_GROUP_AGENTS..=MAX_GROUP_AGENTS`
/// non-empty unique agent IDs, preserving order.
pub fn validate_group_participants(ids: &[String]) -> Result<Vec<String>, String> {
    if ids.len() < MIN_GROUP_AGENTS || ids.len() > MAX_GROUP_AGENTS {
        return Err(format!(
            "group threads require between {MIN_GROUP_AGENTS} and {MAX_GROUP_AGENTS} participants (got {})",
            ids.len()
        ));
    }

    let mut seen = HashSet::with_capacity(ids.len());
    let mut out = Vec::with_capacity(ids.len());
    for raw in ids {
        let id = raw.trim();
        if id.is_empty() {
            return Err("participant agent id must not be empty".to_owned());
        }
        if !seen.insert(id.to_owned()) {
            return Err(format!("duplicate participant agent id '{id}'"));
        }
        out.push(id.to_owned());
    }
    Ok(out)
}

/// Clamps an optional handoff hop budget to `1..=MAX_HANDOFF_HOPS`, defaulting
/// to `DEFAULT_HANDOFF_HOPS`.
pub fn clamp_handoff_hops(asked: Option<u8>) -> u8 {
    asked
        .unwrap_or(DEFAULT_HANDOFF_HOPS)
        .clamp(1, MAX_HANDOFF_HOPS)
}

/// Validates a routine interval against the caller's lower bound and
/// `MAX_ROUTINE_INTERVAL_SECS`.
pub fn validate_routine_interval(
    interval_secs: u64,
    min_interval_secs: u64,
) -> Result<u64, String> {
    if interval_secs < min_interval_secs {
        return Err(format!(
            "interval_secs ({interval_secs}) must be at least {min_interval_secs}"
        ));
    }
    if interval_secs > MAX_ROUTINE_INTERVAL_SECS {
        return Err(format!(
            "interval_secs ({interval_secs}) must not exceed {MAX_ROUTINE_INTERVAL_SECS}"
        ));
    }
    Ok(interval_secs)
}

/// Resolves mentioned participant `agent_id`s from a group message.
///
/// Enforces:
/// - empty result once `current_hop >= max_hops`
/// - ignores fenced code blocks (`` ``` `` and `~~~`) and inline code spans
/// - ignores URLs (`http://`, `https://`, `www.`) and email addresses
/// - matches `@handle` case-insensitively with punctuation/possessive boundaries
/// - expands `@everyone` only when `sender_agent_id.is_none()` (human sender)
/// - excludes `sender_agent_id` and deduplicates preserving first-seen order
pub fn resolve_group_mentions(
    text: &str,
    participants: &[AgentRecord],
    sender_agent_id: Option<&str>,
    current_hop: u8,
    max_hops: u8,
) -> Vec<String> {
    if current_hop >= max_hops || participants.is_empty() || text.is_empty() {
        return Vec::new();
    }

    let without_fences = strip_fenced_code_blocks(text);
    let without_code = strip_inline_code_spans(&without_fences);
    let sanitized = mask_urls(&without_code);

    let mut by_handle: HashMap<String, &str> = HashMap::with_capacity(participants.len());
    for agent in participants {
        by_handle.insert(agent.handle.to_ascii_lowercase(), agent.agent_id.as_str());
    }

    let mut seen: HashSet<String> = HashSet::new();
    let mut resolved: Vec<String> = Vec::new();

    let push_agent = |agent_id: &str, seen: &mut HashSet<String>, out: &mut Vec<String>| {
        if Some(agent_id) == sender_agent_id {
            return;
        }
        if seen.insert(agent_id.to_owned()) {
            out.push(agent_id.to_owned());
        }
    };

    let bytes = sanitized.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'@' {
            let ch = sanitized[i..].chars().next().expect("valid utf8 boundary");
            i += ch.len_utf8();
            continue;
        }

        // Skip email local-parts (e.g. `alice@bot.com`, `mailto:bob@coder`).
        if let Some(prev) = sanitized[..i].chars().next_back()
            && is_email_local_char(prev)
        {
            i += 1;
            continue;
        }

        let start = i + 1;
        if start >= bytes.len() || !bytes[start].is_ascii_alphanumeric() {
            i += 1;
            continue;
        }

        let mut end = start + 1;
        while end < bytes.len()
            && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_' || bytes[end] == b'-')
        {
            end += 1;
        }

        let token = sanitized[start..end].to_ascii_lowercase();
        if token == "everyone" {
            // Only human senders may fan out with `@everyone`, preventing
            // agent-triggered `O(N^H)` broadcast storms.
            if sender_agent_id.is_none() {
                for agent in participants {
                    push_agent(&agent.agent_id, &mut seen, &mut resolved);
                }
            }
        } else if let Some(&agent_id) = by_handle.get(&token) {
            push_agent(agent_id, &mut seen, &mut resolved);
        }

        i = end;
    }

    resolved
}

fn is_email_local_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '%' | '+' | '-')
}

fn strip_fenced_code_blocks(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut active_fence: Option<(char, usize)> = None;

    for chunk in text.split_inclusive('\n') {
        let line = chunk.strip_suffix('\n').unwrap_or(chunk);
        let trimmed = line.trim_start_matches([' ', '\t']);
        let leading_indent = line.len() - trimmed.len();

        if let Some((fence_char, fence_len)) = active_fence {
            let count = trimmed.chars().take_while(|&c| c == fence_char).count();
            let rest = &trimmed[count * fence_char.len_utf8()..];
            if leading_indent <= 3 && count >= fence_len && rest.trim().is_empty() {
                active_fence = None;
            }
            out.push('\n');
            continue;
        }

        if leading_indent <= 3 {
            let first = trimmed.chars().next();
            if let Some(ch @ ('`' | '~')) = first {
                let count = trimmed.chars().take_while(|&c| c == ch).count();
                let info = &trimmed[count * ch.len_utf8()..];
                // Per CommonMark, a backtick fence info string cannot contain
                // backticks; such a line is an inline code span instead.
                if count >= 3 && (ch == '~' || !info.contains('`')) {
                    active_fence = Some((ch, count));
                    out.push('\n');
                    continue;
                }
            }
        }

        out.push_str(chunk);
    }

    out
}

fn strip_inline_code_spans(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        if bytes[i] != b'`' {
            let ch = text[i..].chars().next().expect("valid utf8 boundary");
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }

        let tick_start = i;
        while i < bytes.len() && bytes[i] == b'`' {
            i += 1;
        }
        let tick_len = i - tick_start;

        let mut search = i;
        let mut closed_at = None;
        while search < bytes.len() {
            if bytes[search] != b'`' {
                search += 1;
                continue;
            }
            let close_start = search;
            while search < bytes.len() && bytes[search] == b'`' {
                search += 1;
            }
            if search - close_start == tick_len {
                closed_at = Some(search);
                break;
            }
        }

        if let Some(end) = closed_at {
            out.push(' ');
            i = end;
        } else {
            out.push_str(&text[tick_start..i]);
        }
    }

    out
}

fn mask_urls(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let bytes = text.as_bytes();
    let mut i = 0;

    while i < bytes.len() {
        let prev_is_word = out
            .chars()
            .next_back()
            .is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');

        if !prev_is_word && starts_with_url_prefix(&text[i..]) {
            while i < bytes.len() {
                let ch = text[i..].chars().next().expect("valid utf8 boundary");
                if ch.is_whitespace() || matches!(ch, ')' | ']' | '>' | '"' | '\'' | '`') {
                    break;
                }
                i += ch.len_utf8();
            }
            out.push(' ');
            continue;
        }

        let ch = text[i..].chars().next().expect("valid utf8 boundary");
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

fn starts_with_url_prefix(rest: &str) -> bool {
    let len = rest.len();
    (len >= 8 && rest.as_bytes()[..8].eq_ignore_ascii_case(b"https://"))
        || (len >= 7 && rest.as_bytes()[..7].eq_ignore_ascii_case(b"http://"))
        || (len >= 4 && rest.as_bytes()[..4].eq_ignore_ascii_case(b"www."))
}

fn sha256_prefix_32(input: &str) -> String {
    let digest = Sha256::digest(input.as_bytes());
    let full = hex::encode(digest);
    full[..32].to_owned()
}

/// Deterministic generation ID for an agent-to-agent handoff turn.
pub fn handoff_generation_id(parent_generation_id: &str, hop: u8, target_agent_id: &str) -> String {
    let hash = sha256_prefix_32(&format!(
        "handoff:{parent_generation_id}:{hop}:{target_agent_id}"
    ));
    format!("hoff-{hash}")
}

/// Deterministic generation ID for a routine tick execution.
pub fn routine_generation_id(routine_id: &str, tick_bucket: u64) -> String {
    let hash = sha256_prefix_32(&format!("routine:{routine_id}:{tick_bucket}"));
    format!("rt-{hash}")
}

/// Buckets `now_ms` into monotonic intervals of `interval_secs` (floored to 1s).
pub fn routine_tick_bucket(now_ms: u64, interval_secs: u64) -> u64 {
    now_ms / interval_secs.max(1).saturating_mul(1000)
}

/// Returns the 3 default workspace teammates seeded for a new user.
///
/// Route overrides stay unset (`None`) so they inherit the gateway's active
/// default route.
pub fn starter_agents(now_ms: u64) -> Vec<AgentRecord> {
    vec![
        AgentRecord {
            agent_id: "agent-chief".to_owned(),
            handle: "chief".to_owned(),
            name: "Chief of Staff".to_owned(),
            role: "Coordinator & Strategist".to_owned(),
            service: None,
            model: None,
            effort: None,
            avatar_color: "#f59e0b".to_owned(),
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        },
        AgentRecord {
            agent_id: "agent-researcher".to_owned(),
            handle: "researcher".to_owned(),
            name: "Research Analyst".to_owned(),
            role: "Evidence & Synthesis".to_owned(),
            service: None,
            model: None,
            effort: None,
            avatar_color: "#10b981".to_owned(),
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        },
        AgentRecord {
            agent_id: "agent-builder".to_owned(),
            handle: "builder".to_owned(),
            name: "Systems Builder".to_owned(),
            role: "Code & Architecture".to_owned(),
            service: None,
            model: None,
            effort: None,
            avatar_color: "#6366f1".to_owned(),
            created_at_ms: now_ms,
            updated_at_ms: now_ms,
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bot(id: &str, handle: &str) -> AgentRecord {
        AgentRecord {
            agent_id: id.to_owned(),
            handle: handle.to_owned(),
            name: handle.to_owned(),
            role: "test".to_owned(),
            service: None,
            model: None,
            effort: None,
            avatar_color: "#000000".to_owned(),
            created_at_ms: 1,
            updated_at_ms: 1,
        }
    }

    #[test]
    fn normalize_agent_handle_accepts_valid_and_rejects_reserved_or_invalid() {
        assert_eq!(normalize_agent_handle("Chief").unwrap(), "chief");
        assert_eq!(normalize_agent_handle("  @Bot_A-1  ").unwrap(), "bot_a-1");
        assert_eq!(
            normalize_agent_handle(&"a".repeat(32)).unwrap(),
            "a".repeat(32)
        );
        assert_eq!(normalize_agent_handle("9lives").unwrap(), "9lives");

        for bad in [
            "",
            "   ",
            "@",
            "@@chief",
            "-lead",
            "_lead",
            "has space",
            "bad.dot",
            "bad!",
            "everyone",
            "@EVERYONE",
            "all",
            "@All",
        ] {
            assert!(
                normalize_agent_handle(bad).is_err(),
                "expected '{bad}' to be rejected"
            );
        }
        assert!(normalize_agent_handle(&"a".repeat(33)).is_err());
    }

    #[test]
    fn derive_agent_handle_slugifies_falls_back_and_disambiguates() {
        assert_eq!(
            derive_agent_handle("Systems Builder", []),
            "systems-builder"
        );
        assert_eq!(
            derive_agent_handle("  @My  Cool!! Bot_v2  ", []),
            "my-cool-bot-v2"
        );
        assert_eq!(derive_agent_handle("🤖 日本語", []), "teammate");
        assert_eq!(derive_agent_handle("   ", []), "teammate");
        assert_eq!(derive_agent_handle("Everyone", []), "everyone-2");
        assert_eq!(derive_agent_handle("All", ["all-2"]), "all-3");

        assert_eq!(
            derive_agent_handle("Systems Builder", ["@Systems-Builder"]),
            "systems-builder-2"
        );
        assert_eq!(
            derive_agent_handle("Systems Builder", ["systems-builder", "systems-builder-2"]),
            "systems-builder-3"
        );
        assert_eq!(
            derive_agent_handle("🤖", ["teammate", "teammate-2"]),
            "teammate-3"
        );

        let long = "a".repeat(40);
        let first = derive_agent_handle(&long, []);
        assert_eq!(first.len(), MAX_AGENT_HANDLE_LEN);
        assert_eq!(normalize_agent_handle(&first).unwrap(), first);

        let second = derive_agent_handle(&long, [first.as_str()]);
        assert_eq!(second.len(), MAX_AGENT_HANDLE_LEN);
        assert!(second.ends_with("-2"));
        assert_eq!(normalize_agent_handle(&second).unwrap(), second);

        let hyphen_edge = format!("{}-bc", "a".repeat(29));
        let edge_second = derive_agent_handle(&hyphen_edge, [hyphen_edge.as_str()]);
        assert_eq!(edge_second, format!("{}-2", "a".repeat(29)));
        assert_eq!(normalize_agent_handle(&edge_second).unwrap(), edge_second);
    }

    #[test]
    fn validate_group_participants_enforces_bounds_and_uniqueness() {
        let two = vec!["b1".into(), " b2 ".into()];
        assert_eq!(validate_group_participants(&two).unwrap(), vec!["b1", "b2"]);

        let six: Vec<String> = (1..=6).map(|i| format!("b{i}")).collect();
        assert_eq!(validate_group_participants(&six).unwrap(), six);

        assert!(validate_group_participants(&[]).is_err());
        assert!(validate_group_participants(&["b1".into()]).is_err());
        let seven: Vec<String> = (1..=7).map(|i| format!("b{i}")).collect();
        assert!(validate_group_participants(&seven).is_err());
        assert!(validate_group_participants(&["b1".into(), "b1".into()]).is_err());
        assert!(validate_group_participants(&["b1".into(), "   ".into()]).is_err());
    }

    #[test]
    fn clamp_handoff_hops_defaults_and_clamps() {
        assert_eq!(clamp_handoff_hops(None), DEFAULT_HANDOFF_HOPS);
        assert_eq!(clamp_handoff_hops(Some(0)), 1);
        assert_eq!(clamp_handoff_hops(Some(4)), 4);
        assert_eq!(clamp_handoff_hops(Some(99)), MAX_HANDOFF_HOPS);
    }

    #[test]
    fn validate_routine_interval_enforces_min_and_max() {
        assert_eq!(validate_routine_interval(60, 60).unwrap(), 60);
        assert_eq!(
            validate_routine_interval(MAX_ROUTINE_INTERVAL_SECS, 60).unwrap(),
            MAX_ROUTINE_INTERVAL_SECS
        );
        assert!(validate_routine_interval(59, 60).is_err());
        assert!(validate_routine_interval(MAX_ROUTINE_INTERVAL_SECS + 1, 60).is_err());
    }

    #[test]
    fn resolve_group_mentions_handles_boundaries_dedupe_and_case() {
        let bots = vec![
            bot("id-a", "bota"),
            bot("id-b", "botb"),
            bot("id-c", "bot-c"),
            bot("id-r", "reviewer"),
        ];
        let out = resolve_group_mentions(
            "(@BotA), \"@botB\": @botA's note; @bot-c. Also @BOTB and @reviewer!",
            &bots,
            None,
            0,
            3,
        );
        assert_eq!(out, vec!["id-a", "id-b", "id-c", "id-r"]);
    }

    #[test]
    fn resolve_group_mentions_ignores_code_urls_and_emails() {
        let bots = vec![
            bot("id-a", "bota"),
            bot("id-b", "botb"),
            bot("id-c", "coder"),
        ];
        let text = concat!(
            "Email alice@botA.com mailto:bob@coder foo.bar@botB.io\n",
            "URL https://example.com/@botA and http://x.io/@botB and www.x.io/@coder\n",
            "Inline `@botA` and ``nested `@botB` span`` and ```@coder```\n",
            "```rust\nlet x = \"@botA\";\n```\n",
            "~~~\n@botB\n~~~\n",
            "(https://example.com/@botA) ping @coder"
        );
        let out = resolve_group_mentions(text, &bots, None, 0, 3);
        assert_eq!(out, vec!["id-c"]);
    }

    #[test]
    fn resolve_group_mentions_everyone_human_only_and_excludes_sender() {
        let bots = vec![
            bot("id-a", "bota"),
            bot("id-b", "botb"),
            bot("id-c", "botc"),
        ];

        // Human sender expands @everyone in participant order and dedupes explicit mentions.
        let human = resolve_group_mentions("@botC then @everyone", &bots, None, 0, 3);
        assert_eq!(human, vec!["id-c", "id-a", "id-b"]);

        // Bot sender cannot expand @everyone and cannot self-mention.
        let from_bot = resolve_group_mentions("@botA @everyone @botB", &bots, Some("id-a"), 1, 3);
        assert_eq!(from_bot, vec!["id-b"]);
    }

    #[test]
    fn resolve_group_mentions_respects_hop_cap_and_ping_pong_terminates() {
        let bots = vec![bot("id-a", "bota"), bot("id-b", "botb")];
        assert!(resolve_group_mentions("@botA @botB", &bots, None, 3, 3).is_empty());

        let max_hops = 4u8;
        let mut queue = vec![(
            "root".to_owned(),
            None::<String>,
            0u8,
            "@botA @botB".to_owned(),
        )];
        let mut delivered = 0usize;
        while let Some((gen_id, sender, hop, text)) = queue.pop() {
            let targets = resolve_group_mentions(&text, &bots, sender.as_deref(), hop, max_hops);
            for target in targets {
                delivered += 1;
                let next_gen = handoff_generation_id(&gen_id, hop + 1, &target);
                let reply = if target == "id-a" { "@botB" } else { "@botA" };
                queue.push((next_gen, Some(target), hop + 1, reply.to_owned()));
            }
        }
        // Root triggers 2 bots at hop 1, each ping-pongs through hop 4 => 2 * 4 = 8 handoffs.
        assert_eq!(delivered, 8);
    }

    #[test]
    fn deterministic_ids_and_tick_buckets() {
        let g1 = handoff_generation_id("parent-1", 1, "bot-a");
        let g2 = handoff_generation_id("parent-1", 1, "bot-a");
        let g3 = handoff_generation_id("parent-1", 2, "bot-a");
        let g4 = handoff_generation_id("parent-1", 1, "bot-b");
        assert_eq!(g1, g2);
        assert!(g1.starts_with("hoff-") && g1.len() == 5 + 32);
        assert_ne!(g1, g3);
        assert_ne!(g1, g4);

        let r1 = routine_generation_id("rt-1", 42);
        let r2 = routine_generation_id("rt-1", 42);
        let r3 = routine_generation_id("rt-1", 43);
        assert_eq!(r1, r2);
        assert!(r1.starts_with("rt-") && r1.len() == 3 + 32);
        assert_ne!(r1, r3);

        assert_eq!(routine_tick_bucket(125_000, 60), 2);
        assert_eq!(routine_tick_bucket(5_500, 0), 5);
    }

    #[test]
    fn agent_record_serde_camelcase_and_route_service() {
        let mut chief = starter_agents(1_700_000_000_000).remove(0);
        chief.service = Some(RouteService::Isoquant);

        let json = serde_json::to_value(&chief).unwrap();
        assert_eq!(json["agentId"], "agent-chief");
        assert_eq!(json["avatarColor"], "#f59e0b");
        assert_eq!(json["service"], "isoquant");
        assert!(json.get("instructions").is_none());
        assert!(json.get("skills").is_none());

        let round_trip: AgentRecord = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(round_trip, chief);

        let mut legacy = json;
        legacy["skills"] = serde_json::json!([{
            "id": "s1",
            "name": "Legacy",
            "description": "d",
            "promptTemplate": "t"
        }]);
        let legacy_round_trip: AgentRecord = serde_json::from_value(legacy).unwrap();
        assert_eq!(legacy_round_trip, chief);

        let mut bad = serde_json::to_value(&chief).unwrap();
        bad["service"] = serde_json::Value::String("bogus".to_owned());
        assert!(serde_json::from_value::<AgentRecord>(bad).is_err());
    }

    #[test]
    fn starter_agents_have_distinct_valid_handles() {
        let agents = starter_agents(100);
        assert_eq!(agents.len(), 3);
        let mut handles = HashSet::new();
        let mut colors = HashSet::new();
        for agent in &agents {
            assert_eq!(normalize_agent_handle(&agent.handle).unwrap(), agent.handle);
            assert!(!agent.role.trim().is_empty());
            assert!(handles.insert(agent.handle.clone()));
            assert!(colors.insert(agent.avatar_color.clone()));
            assert!(agent.service.is_none());
            assert!(agent.model.is_none());
            assert!(agent.effort.is_none());
        }
    }

    #[test]
    fn enum_serde_is_lowercase() {
        assert_eq!(
            serde_json::to_string(&ThreadKind::Direct).unwrap(),
            "\"direct\""
        );
        assert_eq!(
            serde_json::to_string(&ThreadKind::Group).unwrap(),
            "\"group\""
        );
        assert_eq!(
            serde_json::to_string(&GenerationStatus::Queued).unwrap(),
            "\"queued\""
        );
        assert_eq!(
            serde_json::to_string(&GenerationStatus::Running).unwrap(),
            "\"running\""
        );
        assert_eq!(
            serde_json::to_string(&GenerationStatus::Delivered).unwrap(),
            "\"delivered\""
        );
        assert_eq!(
            serde_json::to_string(&GenerationStatus::Failed).unwrap(),
            "\"failed\""
        );
        assert!(!GenerationStatus::Queued.is_terminal());
        assert!(!GenerationStatus::Running.is_terminal());
        assert!(GenerationStatus::Delivered.is_terminal());
        assert!(GenerationStatus::Failed.is_terminal());
    }
}
