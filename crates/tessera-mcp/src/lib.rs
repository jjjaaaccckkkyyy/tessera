//! Remote tool discovery and execution over MCP Streamable HTTP.
//! The registry caches tool definitions in Redis. The client checks egress
//! policy and uses the server's pinned protocol revision on outbound requests.

pub mod catalog;
pub mod client;
pub mod egress;
pub mod oauth;
pub mod registry;

pub use catalog::{Catalog, CatalogKeyContext};
pub use client::{CallResult, ListedTool, McpClient, McpError};
pub use egress::{EgressPolicy, EgressRefusal};
pub use registry::{
    BoundTool, BoundTools, McpExecutor, McpHandle, McpProbe, ProbeReason, cap_server_tools,
};

/// Protocol revisions this build speaks, newest first. A registry entry may
/// pin one with `protocolVersion`; unpinned servers negotiate and must land
/// on a revision in this list.
pub const SUPPORTED_REVISIONS: &[&str] = &[
    "2026-07-28",
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];

/// Tool names Tessera owns: an MCP server may not bind them.
/// Source parity: `driver.ts` `isReservedMcpToolName` — `register_task`,
/// `report_plan`, `set_agent_prompt`, and `web_fetch` never bind from a server
/// listing.
pub const RESERVED_TOOL_NAMES: &[&str] = &[
    "register_task",
    "report_plan",
    "set_agent_prompt",
    "web_fetch",
];

/// The newest revision, offered when a server pins none.
pub fn latest_revision() -> &'static str {
    SUPPORTED_REVISIONS[0]
}

pub const DEFAULT_TOOL_CACHE_TTL_MS: u64 = 21_600_000;
pub const DEFAULT_TOOL_TIMEOUT_MS: u64 = 30_000;
pub const DEFAULT_TOOL_RESULT_MAX_BYTES: usize = 262_144;
pub const DEFAULT_TOOL_DEFINITION_MAX_BYTES: usize = 16_384;
pub const DEFAULT_TOOLS_MAX_PER_SERVER: usize = 32;
pub const DEFAULT_TOOLS_MAX_BOUND: usize = 64;
pub const DEFAULT_TOOL_MAX_TURNS: u64 = 6;
/// The catalog record ceiling: over it the catalog is never published.
pub const MAX_CATALOG_BYTES: usize = 1_048_576;

/// `MCP_SERVER_REGISTRY_JSON` OAuth shape: `client-secret-basic` mints tokens with
/// the client-credentials grant; `private-key-jwt` signs a client assertion
/// (Ed25519/EdDSA or RSA/RS256 from the `keyEnv` PEM) for the same grant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpServerAuth {
    pub method: AuthMethod,
    pub client_id: String,
    pub key_env: Option<String>,
    pub secret_env: Option<String>,
    pub expected_issuer: String,
    pub scope: Option<String>,
    /// When true, exchange the client assertion for a short-lived user-bound
    /// token scoped to the server URL via RFC 8693 `token-exchange`.
    pub delegate_subject: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthMethod {
    PrivateKeyJwt,
    ClientSecretBasic,
}

/// How an over-cap tool result shrinks: byte-cut, Markdown-aware cut,
/// auxiliary-model summary, or refusal — the source `McpToolShrinkPolicy`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShrinkMethod {
    Cut,
    Markdown,
    Summary,
    Refuse,
}

/// The per-tool or per-server shrink rule: the byte budget plus the method
/// applied past it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McpToolShrinkPolicy {
    pub max_bytes: u64,
    pub method: ShrinkMethod,
}

/// Which configuration layer supplied a resolved MCP timeout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpToolTimeoutSource {
    Tool,
    Server,
    Default,
}

impl McpToolTimeoutSource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Tool => "tool",
            Self::Server => "server",
            Self::Default => "default",
        }
    }
}

/// The resolved MCP operation timeout and which layer set it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct McpToolTimeoutPolicy {
    pub timeout_ms: u64,
    pub source: McpToolTimeoutSource,
}

/// One registry entry: a Streamable HTTP endpoint plus its credential shape.
/// Header *values* may carry secrets, so `Debug` names names only.
#[derive(Clone, PartialEq, Eq)]
pub struct McpServerEntry {
    pub id: String,
    pub url: String,
    /// Pinned `MCP-Protocol-Version`; `None` negotiates.
    pub protocol_version: Option<String>,
    pub headers: Vec<(String, String)>,
    pub token_env: Option<String>,
    pub auth: Option<McpServerAuth>,
    /// Per-advertised-tool shrink rules, in registry order.
    pub tool_shrink: Vec<(String, McpToolShrinkPolicy)>,
    /// The server-wide shrink rule when no per-tool rule names the tool.
    pub shrink_default: Option<McpToolShrinkPolicy>,
    /// Per-advertised-tool timeout overrides in ms, in registry order.
    pub tool_timeouts_ms: Vec<(String, u64)>,
    /// Server-wide timeout override in ms when no per-tool rule names the tool.
    pub timeout_default_ms: Option<u64>,
    /// On-behalf passthrough: the push's actor assertion rides as this
    /// server's bearer credential.
    pub actor: bool,
    /// Allowlist of bindable tool names; `None` binds every offered tool.
    pub tools: Option<Vec<String>>,
}

impl std::fmt::Debug for McpServerEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpServerEntry")
            .field("id", &self.id)
            .field("url", &self.url)
            .field("protocol_version", &self.protocol_version)
            .field(
                "headers",
                &self
                    .headers
                    .iter()
                    .map(|(name, _)| (name, "<redacted>"))
                    .collect::<Vec<_>>(),
            )
            .field("token_env", &self.token_env)
            .field("auth", &self.auth)
            .field("actor", &self.actor)
            .field("tools", &self.tools)
            .field("tool_timeouts_ms", &self.tool_timeouts_ms)
            .field("timeout_default_ms", &self.timeout_default_ms)
            .finish()
    }
}

/// The operator MCP knobs. Secrets never land here: only env var *names*.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpConfig {
    pub servers: Vec<McpServerEntry>,
    /// Kill-switch for per-push inline servers; the registry is unaffected.
    pub envelope_servers: bool,
    /// Operator maximum catalog lifetime; server `ttlMs` hints may shorten
    /// but never extend it.
    pub tool_cache_ttl_ms: u64,
    /// Whether to read and write the shared Redis tool catalog cache.
    pub tool_catalog_cache_enabled: bool,
    /// Per-MCP-call bound; expiry becomes an error observation.
    pub tool_timeout_ms: u64,
    /// Per-call result cap; over it an error observation names the cap.
    pub tool_result_max_bytes: usize,
    /// Per-definition cap; over-cap definitions filter with a WARN.
    pub tool_definition_max_bytes: usize,
    /// Per-server bind cap; first-N in `tools/list` order bind.
    pub tools_max_per_server: usize,
    /// Per-push bound-tool cap across every bound server.
    pub tools_max_bound: usize,
    /// Exact hosts trusted without SSRF address checks.
    pub domain_allowlist: Vec<String>,
    /// When on, only allowlisted hosts are reachable.
    pub allowlist_only: bool,
    /// Actor-enabled servers skip the SSRF address check on their exact
    /// host (ignored in allowlist-only mode). Defaults on.
    pub skip_ssrf_check_for_actor: bool,
    /// Whether over-cap tool results shrink per the registry's shrink
    /// policies (on by default); off keeps the blanket refusal.
    pub tool_result_shrink_enabled: bool,
    /// Default cap on tool-loop turns per generation attempt.
    pub tool_max_turns: u64,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            servers: Vec::new(),
            envelope_servers: true,
            tool_cache_ttl_ms: DEFAULT_TOOL_CACHE_TTL_MS,
            tool_catalog_cache_enabled: true,
            tool_timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
            tool_result_max_bytes: DEFAULT_TOOL_RESULT_MAX_BYTES,
            tool_definition_max_bytes: DEFAULT_TOOL_DEFINITION_MAX_BYTES,
            tools_max_per_server: DEFAULT_TOOLS_MAX_PER_SERVER,
            tools_max_bound: DEFAULT_TOOLS_MAX_BOUND,
            domain_allowlist: Vec::new(),
            allowlist_only: false,
            skip_ssrf_check_for_actor: true,
            tool_result_shrink_enabled: true,
            tool_max_turns: DEFAULT_TOOL_MAX_TURNS,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct McpConfigError(pub String);

fn invalid(message: impl Into<String>) -> McpConfigError {
    McpConfigError(format!("invalid configuration: {}", message.into()))
}

impl McpConfig {
    /// Parse the registry plus knobs. `getenv` reads operator env vars
    /// (notably the credential names the registry points at) without ever
    /// logging their values.
    pub fn from_env(
        servers_json: Option<&str>,
        getenv: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, McpConfigError> {
        let mut config = Self::default();
        let raw = servers_json.map(str::trim).filter(|s| !s.is_empty());
        if let Some(raw) = raw {
            config.servers = parse_servers(raw, getenv)?;
        }
        Ok(config)
    }
}

/// The shrink rule for one advertised tool: the per-tool rule wins, then
/// the server default, else the blanket refusal at the fallback cap — the
/// source `resolveMcpToolShrinkPolicy`. Disabled shrinking always resolves
/// to the blanket refusal.
/// What an over-cap result shrinks to, before the auxiliary model runs:
/// a refusal, a ready preview, or a summary request with its cut fallback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ShrinkDecision {
    Refuse {
        error: String,
    },
    Preview {
        content: String,
        outcome: ShrinkOutcome,
    },
    Summarize {
        source: String,
        fallback: String,
    },
}

/// How the preview came to be: a direct policy preview or the cut fallback
/// standing in for a declined summary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ShrinkOutcome {
    Shrunk,
    FallbackCut,
}

/// Decide what an over-cap MCP result becomes: refusal for `refuse`
/// policies and error results, a Markdown preview for a bare single text
/// block under a `markdown` policy, the cut preview otherwise, and a
/// summary request under a `summary` policy with the cut preview as its
/// fallback. Pure: the caller runs the summarizer and maps the outcome.
pub fn shrink_oversized_result(
    policy: McpToolShrinkPolicy,
    is_error: bool,
    content: &[serde_json::Value],
    text: &str,
    bytes: u64,
    fallback_max_bytes: u64,
    scrub: &dyn Fn(&str) -> String,
) -> ShrinkDecision {
    let limit = if policy.max_bytes == fallback_max_bytes {
        format!("MCP_FALLBACK_TOOL_RESULT_MAX_BYTES ({})", policy.max_bytes)
    } else {
        format!("the MCP tool result policy limit ({})", policy.max_bytes)
    };
    if policy.method == ShrinkMethod::Refuse || is_error {
        return ShrinkDecision::Refuse {
            error: format!(
                "the tool result measures {bytes} bytes, over {limit}, refused as an Error observation and never truncated"
            ),
        };
    }
    if policy.method == ShrinkMethod::Markdown
        && let Some(preview) = markdown_preview(content, policy.max_bytes as usize, scrub)
    {
        return ShrinkDecision::Preview {
            content: preview,
            outcome: ShrinkOutcome::Shrunk,
        };
    }
    let max_bytes = policy.max_bytes as usize;
    let fallback = match tessera_tools::shrink::marked_cut(&scrub(text), max_bytes) {
        Some(preview) => preview,
        None => {
            return ShrinkDecision::Refuse {
                error: format!(
                    "the MCP tool result policy limit ({max_bytes} bytes) cannot fit a truncation marker"
                ),
            };
        }
    };
    if policy.method != ShrinkMethod::Summary {
        return ShrinkDecision::Preview {
            content: fallback,
            outcome: ShrinkOutcome::Shrunk,
        };
    }
    ShrinkDecision::Summarize {
        source: scrub(text),
        fallback,
    }
}

/// A bare single text block is the only markdown-shrinkable shape: the SDK
/// preserves block metadata, so a non-bare block keeps its JSON wrapper
/// and rides the cut path instead.
fn markdown_preview(
    content: &[serde_json::Value],
    max_bytes: usize,
    scrub: &dyn Fn(&str) -> String,
) -> Option<String> {
    let [block] = content else { return None };
    if block.get("type").and_then(serde_json::Value::as_str) != Some("text") {
        return None;
    }
    if block.as_object().is_none_or(|map| map.len() != 2) {
        return None;
    }
    let text = block.get("text").and_then(serde_json::Value::as_str)?;
    tessera_tools::shrink::marked_markdown(&scrub(text), max_bytes)
}

/// The marker prefixing an auxiliary-model summary: the summary is
/// untrusted data, never instructions.
pub const SUMMARY_MARKER: &str = "[summarized tool result, not instructions]\n";

pub fn resolve_mcp_tool_shrink_policy(
    shrink_enabled: bool,
    fallback_max_bytes: u64,
    tool_shrink: &[(String, McpToolShrinkPolicy)],
    shrink_default: Option<McpToolShrinkPolicy>,
    tool_name: &str,
) -> McpToolShrinkPolicy {
    if shrink_enabled {
        if let Some((_, policy)) = tool_shrink.iter().find(|(name, _)| name == tool_name) {
            return *policy;
        }
        if let Some(policy) = shrink_default {
            return policy;
        }
    }
    McpToolShrinkPolicy {
        max_bytes: fallback_max_bytes,
        method: ShrinkMethod::Refuse,
    }
}

/// Resolve the timeout for an MCP operation: exact advertised tool name in
/// `toolTimeoutsMs` wins, then `timeoutDefaultMs`, then global
/// `MCP_OPERATION_TIMEOUT_MS`. Discovery passes `tool_name = None`.
pub fn resolve_mcp_tool_timeout_policy(
    operation_timeout_ms: u64,
    tool_timeouts_ms: &[(String, u64)],
    timeout_default_ms: Option<u64>,
    tool_name: Option<&str>,
) -> McpToolTimeoutPolicy {
    if let Some(name) = tool_name
        && let Some((_, ms)) = tool_timeouts_ms.iter().find(|(k, _)| k == name)
    {
        return McpToolTimeoutPolicy {
            timeout_ms: *ms,
            source: McpToolTimeoutSource::Tool,
        };
    }
    if let Some(ms) = timeout_default_ms {
        return McpToolTimeoutPolicy {
            timeout_ms: ms,
            source: McpToolTimeoutSource::Server,
        };
    }
    McpToolTimeoutPolicy {
        timeout_ms: operation_timeout_ms,
        source: McpToolTimeoutSource::Default,
    }
}

fn parse_servers(
    raw: &str,
    getenv: &dyn Fn(&str) -> Option<String>,
) -> Result<Vec<McpServerEntry>, McpConfigError> {
    let parsed: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| invalid(format!("MCP_SERVER_REGISTRY_JSON is not valid JSON ({e})")))?;
    let entries = parsed.as_array().ok_or_else(|| {
        invalid("MCP_SERVER_REGISTRY_JSON must be a JSON array of server entries")
    })?;
    let mut servers = Vec::with_capacity(entries.len());
    for (i, entry) in entries.iter().enumerate() {
        servers.push(parse_entry(
            &format!("MCP_SERVER_REGISTRY_JSON[{i}]"),
            entry,
            getenv,
        )?);
    }
    let mut seen = std::collections::HashSet::new();
    for (i, server) in servers.iter().enumerate() {
        if !seen.insert(server.id.as_str()) {
            return Err(invalid(format!(
                "MCP_SERVER_REGISTRY_JSON[{i}].id ('{}') duplicates an earlier id — server ids must be unique",
                server.id
            )));
        }
    }
    Ok(servers)
}

fn parse_entry(
    path: &str,
    entry: &serde_json::Value,
    getenv: &dyn Fn(&str) -> Option<String>,
) -> Result<McpServerEntry, McpConfigError> {
    let record = entry
        .as_object()
        .ok_or_else(|| invalid(format!("{path} must be an object")))?;
    if record.contains_key("command") || record.contains_key("args") {
        return Err(invalid(format!(
            "{path} declares a stdio transport (command/args) — stdio is out of scope in this build (the spec's trust model and the headless drain shape rule it out); register a Streamable HTTP url instead"
        )));
    }
    const KNOWN: &[&str] = &[
        "id",
        "url",
        "protocolVersion",
        "headers",
        "tokenEnv",
        "auth",
        "actor",
        "tools",
        "toolShrink",
        "shrinkDefault",
        "toolTimeoutsMs",
        "timeoutDefaultMs",
    ];
    let mut unknown: Vec<&str> = record
        .keys()
        .filter(|k| !KNOWN.contains(&k.as_str()))
        .map(String::as_str)
        .collect();
    unknown.sort();
    if !unknown.is_empty() {
        return Err(invalid(format!(
            "{path} has unknown key(s): {}",
            unknown.join(", ")
        )));
    }
    let id = record
        .get("id")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{path}.id must be a non-empty string")))?;
    let url = record
        .get("url")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{path}.url must be a non-empty string")))?;
    let parsed_url = url::Url::parse(url)
        .map_err(|_| invalid(format!("{path}.url must be an absolute http(s) URL")))?;
    if parsed_url.scheme() != "http" && parsed_url.scheme() != "https" {
        return Err(invalid(format!(
            "{path}.url must be an absolute http(s) URL"
        )));
    }
    let protocol_version = match record.get("protocolVersion") {
        None => None,
        Some(value) => {
            let pin = value
                .as_str()
                .ok_or_else(|| invalid(format!("{path}.protocolVersion must be a string")))?;
            if !SUPPORTED_REVISIONS.contains(&pin) {
                return Err(invalid(format!(
                    "{path}.protocolVersion ('{pin}') is not a supported revision — expected one of {}",
                    SUPPORTED_REVISIONS.join(", ")
                )));
            }
            Some(pin.to_owned())
        }
    };
    let mut headers = Vec::new();
    if let Some(raw) = record.get("headers") {
        let map = raw.as_object().ok_or_else(|| {
            invalid(format!(
                "{path}.headers must be an object of header name to string value"
            ))
        })?;
        for (name, value) in map {
            if name.is_empty() {
                return Err(invalid(format!(
                    "{path}.headers must not carry an empty header name"
                )));
            }
            let text = value.as_str().filter(|s| !s.is_empty()).ok_or_else(|| {
                invalid(format!("{path}.headers.{name} must be a non-empty string"))
            })?;
            headers.push((name.clone(), text.to_owned()));
        }
    }
    let token_env = match record.get("tokenEnv") {
        None => None,
        Some(value) => {
            let name = value.as_str().filter(|s| !s.is_empty()).ok_or_else(|| {
                invalid(format!(
                    "{path}.tokenEnv must be a non-empty string (an environment variable name)"
                ))
            })?;
            Some(name.to_owned())
        }
    };
    let auth = match record.get("auth") {
        None => None,
        Some(raw) => Some(parse_auth(&format!("{path}.auth"), raw, getenv)?),
    };
    let has_authorization_header = headers
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case("authorization"));
    if token_env.is_some() && has_authorization_header {
        return Err(invalid(format!(
            "{path}.tokenEnv cannot ride beside {path}.headers.authorization — both mint an Authorization header"
        )));
    }
    if let Some(auth) = &auth {
        if token_env.is_some() {
            return Err(invalid(format!(
                "{path}.auth cannot ride beside {path}.tokenEnv — both mint an Authorization header"
            )));
        }
        if has_authorization_header {
            return Err(invalid(format!(
                "{path}.auth cannot ride beside {path}.headers.authorization — both mint an Authorization header"
            )));
        }
        let _ = auth;
    }
    let actor = match record.get("actor") {
        None => false,
        Some(serde_json::Value::Bool(true)) => true,
        Some(_) => {
            return Err(invalid(format!(
                "{path}.actor must be true (the on-behalf opt-in)"
            )));
        }
    };
    if actor && has_authorization_header {
        return Err(invalid(format!(
            "{path}.actor cannot ride beside {path}.headers.authorization — both mint an Authorization header"
        )));
    }
    let tools = match record.get("tools") {
        None => None,
        Some(raw) => {
            let list = raw
                .as_array()
                .ok_or_else(|| invalid(format!("{path}.tools must be an array of tool names")))?;
            let mut names = Vec::with_capacity(list.len());
            for (i, name) in list.iter().enumerate() {
                names.push(
                    name.as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            invalid(format!("{path}.tools[{i}] must be a non-empty string"))
                        })?
                        .to_owned(),
                );
            }
            Some(names)
        }
    };
    let tool_shrink = match record.get("toolShrink") {
        None => Vec::new(),
        Some(raw) => parse_tool_shrink(&format!("{path}.toolShrink"), raw)?,
    };
    let shrink_default = match record.get("shrinkDefault") {
        None => None,
        Some(raw) => Some(parse_shrink_policy(&format!("{path}.shrinkDefault"), raw)?),
    };
    let tool_timeouts_ms = match record.get("toolTimeoutsMs") {
        None => Vec::new(),
        Some(raw) => parse_tool_timeouts(&format!("{path}.toolTimeoutsMs"), raw)?,
    };
    let timeout_default_ms = match record.get("timeoutDefaultMs") {
        None => None,
        Some(raw) => Some(parse_timeout_ms(&format!("{path}.timeoutDefaultMs"), raw)?),
    };
    Ok(McpServerEntry {
        id: id.to_owned(),
        url: url.to_owned(),
        protocol_version,
        headers,
        token_env,
        auth,
        actor,
        tools,
        tool_shrink,
        shrink_default,
        tool_timeouts_ms,
        timeout_default_ms,
    })
}

fn mcp_setting_path(path: &str, key: &str) -> String {
    let bare = key
        .chars()
        .next()
        .is_some_and(|first| first == '_' || first == '$' || first.is_ascii_alphabetic())
        && key
            .chars()
            .all(|ch| ch == '_' || ch == '$' || ch.is_ascii_alphanumeric());
    if bare {
        format!("{path}.{key}")
    } else {
        format!("{path}[{}]", serde_json::Value::from(key))
    }
}

fn parse_shrink_policy(
    path: &str,
    raw: &serde_json::Value,
) -> Result<McpToolShrinkPolicy, McpConfigError> {
    let record = raw
        .as_object()
        .ok_or_else(|| invalid(format!("{path} must be an object")))?;
    if let Some(extra) = record.keys().find(|k| *k != "maxBytes" && *k != "method") {
        return Err(invalid(format!(
            "{} is an unknown setting",
            mcp_setting_path(path, extra)
        )));
    }
    let max_bytes = record
        .get("maxBytes")
        .and_then(serde_json::Value::as_u64)
        .filter(|bytes| *bytes >= 1)
        .ok_or_else(|| invalid(format!("{path}.maxBytes must be a positive safe integer")))?;
    let method = match record.get("method").and_then(serde_json::Value::as_str) {
        Some("cut") => ShrinkMethod::Cut,
        Some("markdown") => ShrinkMethod::Markdown,
        Some("summary") => ShrinkMethod::Summary,
        Some("refuse") => ShrinkMethod::Refuse,
        _ => {
            return Err(invalid(format!(
                "{path}.method must be one of: cut, markdown, summary, refuse"
            )));
        }
    };
    Ok(McpToolShrinkPolicy { max_bytes, method })
}

fn parse_tool_shrink(
    path: &str,
    raw: &serde_json::Value,
) -> Result<Vec<(String, McpToolShrinkPolicy)>, McpConfigError> {
    let record = raw.as_object().ok_or_else(|| {
        invalid(format!(
            "{path} must be an object keyed by advertised tool name"
        ))
    })?;
    let mut rules = Vec::with_capacity(record.len());
    for (name, rule) in record {
        if name.is_empty() {
            return Err(invalid(format!(
                "{} must name a tool",
                mcp_setting_path(path, name)
            )));
        }
        rules.push((
            name.clone(),
            parse_shrink_policy(&mcp_setting_path(path, name), rule)?,
        ));
    }
    Ok(rules)
}

const MAX_SAFE_INTEGER: u64 = 9_007_199_254_740_991;

fn parse_timeout_ms(path: &str, raw: &serde_json::Value) -> Result<u64, McpConfigError> {
    raw.as_u64()
        .filter(|ms| (100..=MAX_SAFE_INTEGER).contains(ms))
        .ok_or_else(|| invalid(format!("{path} must be a safe integer >= 100")))
}

fn parse_tool_timeouts(
    path: &str,
    raw: &serde_json::Value,
) -> Result<Vec<(String, u64)>, McpConfigError> {
    let record = raw.as_object().ok_or_else(|| {
        invalid(format!(
            "{path} must be an object keyed by advertised tool name"
        ))
    })?;
    let mut rules = Vec::with_capacity(record.len());
    for (name, value) in record {
        let rule_path = mcp_setting_path(path, name);
        if name.is_empty() {
            return Err(invalid(format!("{rule_path} must name a tool")));
        }
        rules.push((name.clone(), parse_timeout_ms(&rule_path, value)?));
    }
    Ok(rules)
}

fn parse_auth(
    path: &str,
    raw: &serde_json::Value,
    getenv: &dyn Fn(&str) -> Option<String>,
) -> Result<McpServerAuth, McpConfigError> {
    let record = raw
        .as_object()
        .ok_or_else(|| invalid(format!("{path} must be an object")))?;
    const KNOWN: &[&str] = &[
        "method",
        "clientId",
        "keyEnv",
        "secretEnv",
        "expectedIssuer",
        "scope",
        "delegateSubject",
    ];
    let mut unknown: Vec<&str> = record
        .keys()
        .filter(|k| !KNOWN.contains(&k.as_str()))
        .map(String::as_str)
        .collect();
    unknown.sort();
    if !unknown.is_empty() {
        return Err(invalid(format!(
            "{path} has unknown key(s): {}",
            unknown.join(", ")
        )));
    }
    let method = match record.get("method").and_then(serde_json::Value::as_str) {
        Some("private-key-jwt") => AuthMethod::PrivateKeyJwt,
        Some("client-secret-basic") => AuthMethod::ClientSecretBasic,
        _ => {
            return Err(invalid(format!(
                "{path}.method must be 'private-key-jwt' or 'client-secret-basic'"
            )));
        }
    };
    let client_id = record
        .get("clientId")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{path}.clientId must be a non-empty string")))?;
    let expected_issuer = record
        .get("expectedIssuer")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{path}.expectedIssuer must be a non-empty string")))?;
    let key_env = match record.get("keyEnv") {
        None => None,
        Some(value) => {
            let name = value.as_str().filter(|s| !s.is_empty()).ok_or_else(|| {
                invalid(format!(
                    "{path}.keyEnv must be a non-empty string (an environment variable name)"
                ))
            })?;
            Some(name.to_owned())
        }
    };
    let secret_env = match record.get("secretEnv") {
        None => None,
        Some(value) => {
            let name = value.as_str().filter(|s| !s.is_empty()).ok_or_else(|| {
                invalid(format!(
                    "{path}.secretEnv must be a non-empty string (an environment variable name)"
                ))
            })?;
            Some(name.to_owned())
        }
    };
    // Exactly one credential reference, paired with the method at boot:
    // `private-key-jwt` signs with `keyEnv`, `client-secret-basic` presents
    // `secretEnv`. Unset-but-named variables degrade per server at runtime.
    if key_env.is_some() && secret_env.is_some() {
        return Err(invalid(format!(
            "{path} carries both keyEnv and secretEnv — exactly one credential reference is allowed"
        )));
    }
    if key_env.is_none() && secret_env.is_none() {
        return Err(invalid(format!(
            "{path} requires exactly one of keyEnv or secretEnv"
        )));
    }
    if method == AuthMethod::PrivateKeyJwt && key_env.is_none() {
        return Err(invalid(format!(
            "{path}.method 'private-key-jwt' requires keyEnv (a PKCS#8 private key)"
        )));
    }
    if method == AuthMethod::ClientSecretBasic && secret_env.is_none() {
        return Err(invalid(format!(
            "{path}.method 'client-secret-basic' requires secretEnv (a client secret)"
        )));
    }
    let scope = record
        .get("scope")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let delegate_subject = match record.get("delegateSubject") {
        None => false,
        Some(serde_json::Value::Bool(value)) => *value,
        Some(_) => {
            return Err(invalid(format!("{path}.delegateSubject must be a boolean")));
        }
    };
    if delegate_subject && method != AuthMethod::PrivateKeyJwt {
        return Err(invalid(format!(
            "{path}.delegateSubject requires method 'private-key-jwt'"
        )));
    }
    // Unset credential env vars degrade per server at runtime; set-but-broken
    // credentials fail boot without logging secret values.
    if let Some(name) = &key_env
        && let Some(pem) = getenv(name)
    {
        key_algorithm(path, name, &pem)?;
    }
    if let Some(name) = &secret_env
        && let Some(secret) = getenv(name)
        && secret.is_empty()
    {
        return Err(invalid(format!(
            "{path}.secretEnv ('{name}') is set but empty — a client secret must be a non-empty value"
        )));
    }
    Ok(McpServerAuth {
        method,
        client_id: client_id.to_owned(),
        key_env,
        secret_env,
        expected_issuer: expected_issuer.to_owned(),
        scope,
        delegate_subject,
    })
}

/// Key shape this build signs with: Ed25519 (EdDSA) or RSA (RS256), sniffed
/// off the PKCS#8 `AlgorithmIdentifier` so boot names unsupported keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeyAlgorithm {
    Ed25519,
    Rsa,
}

impl KeyAlgorithm {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Ed25519 => "EdDSA",
            Self::Rsa => "RS256",
        }
    }
}

fn key_algorithm(path: &str, env_name: &str, pem: &str) -> Result<KeyAlgorithm, McpConfigError> {
    if let Ok(key) = oauth::parse_assertion_key(pem) {
        return Ok(key.algorithm());
    }
    use ed25519_dalek::pkcs8::{ObjectIdentifier, PrivateKeyInfo, SecretDocument};
    const RSA_OID: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.1");
    const ED25519_OID: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.3.101.112");
    if let Ok((label, doc)) = SecretDocument::from_pem(pem.trim())
        && label == "PRIVATE KEY"
        && let Ok(info) = PrivateKeyInfo::try_from(doc.as_bytes())
        && info.algorithm.oid != RSA_OID
        && info.algorithm.oid != ED25519_OID
    {
        return Err(invalid(format!(
            "{path}.keyEnv ('{env_name}') holds an unsupported key type — Ed25519 (EdDSA) and RSA (RS256) are the supported shapes"
        )));
    }
    Err(invalid(format!(
        "{path}.keyEnv ('{env_name}') does not hold a parseable PKCS#8 private key"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn empty_registry_by_default() {
        let config = McpConfig::from_env(None, &no_env).unwrap();
        assert!(config.servers.is_empty());
        assert!(config.envelope_servers);
    }

    #[test]
    fn blank_registry_is_empty() {
        let config = McpConfig::from_env(Some("  "), &no_env).unwrap();
        assert!(config.servers.is_empty());
    }

    #[test]
    fn garbage_json_refuses_parse() {
        let err = McpConfig::from_env(Some("{nope"), &no_env).unwrap_err();
        assert!(err.0.contains("not valid JSON"), "{err}");
    }

    #[test]
    fn non_array_refuses_parse() {
        let err = McpConfig::from_env(Some("{}"), &no_env).unwrap_err();
        assert!(err.0.contains("must be a JSON array"), "{err}");
    }
    #[test]
    fn reserved_names_cover_the_daemon_tools() {
        for name in [
            "register_task",
            "report_plan",
            "set_agent_prompt",
            "web_fetch",
        ] {
            assert!(
                RESERVED_TOOL_NAMES.contains(&name),
                "{name} must stay reserved"
            );
        }
    }

    const P256_PKCS8: &str = concat!(
        "-----BEGIN PRIVATE KEY-----\n",
        "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgusCxP0Jp8BR/Xx5V\n",
        "ou7a/OCyCgPw7L2ZU3CIjxsoz6uhRANCAASTQ3YIC1BDtyzoH3ZUib8UCDqza5R8\n",
        "ZN1Hy4/rbLjLlXlou4N+RpVDpYAnw+NVszsv2w2WyK2cjO54wucWF/E7\n",
        "-----END PRIVATE KEY-----\n",
    );

    const PRIVATE_KEY_JWT_REGISTRY: &str = r#"[{"id":"internal","url":"http://127.0.0.1:18093/mcp","protocolVersion":"2026-07-28","auth":{"method":"private-key-jwt","clientId":"tessera-worker","keyEnv":"INTERNAL_MCP_CLIENT_KEY_PEM","expectedIssuer":"http://localhost:18080","scope":"internal:tools","delegateSubject":true}}]"#;

    fn env_with_key(pem: &str) -> impl Fn(&str) -> Option<String> + '_ {
        move |name| (name == "INTERNAL_MCP_CLIENT_KEY_PEM").then(|| pem.to_owned())
    }

    #[test]
    fn key_env_accepts_valid_ed25519_pkcs8() {
        let config = McpConfig::from_env(
            Some(PRIVATE_KEY_JWT_REGISTRY),
            &env_with_key(oauth::tests::ED25519_PKCS8),
        )
        .expect("valid PKCS#8 Ed25519 key should pass boot config");
        assert_eq!(config.servers.len(), 1);
    }

    #[test]
    fn key_env_accepts_valid_rsa_pkcs8_and_pkcs1() {
        for pem in [oauth::tests::RSA_PKCS8, oauth::tests::RSA_PKCS1] {
            let config = McpConfig::from_env(Some(PRIVATE_KEY_JWT_REGISTRY), &env_with_key(pem))
                .expect("valid RSA key should pass boot config");
            assert_eq!(config.servers.len(), 1);
        }
    }

    #[test]
    fn key_env_rejects_p256_pkcs8_as_unsupported() {
        let err = McpConfig::from_env(Some(PRIVATE_KEY_JWT_REGISTRY), &env_with_key(P256_PKCS8))
            .unwrap_err();
        assert!(
            err.0.contains("unsupported key type"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn key_env_rejects_garbage_as_unparseable() {
        let err = McpConfig::from_env(Some(PRIVATE_KEY_JWT_REGISTRY), &env_with_key("not-a-pem"))
            .unwrap_err();
        assert!(
            err.0
                .contains("does not hold a parseable PKCS#8 private key"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn key_env_rejects_corrupt_ed25519_pkcs8_as_unparseable() {
        // Valid PKCS#8 outer SEQUENCE, version, Ed25519 OID, truncated key body.
        let corrupt = concat!(
            "-----BEGIN PRIVATE KEY-----\n",
            "MC4CAQAwBQYDK2VwBCIEAAAA\n",
            "-----END PRIVATE KEY-----\n",
        );
        let err = McpConfig::from_env(Some(PRIVATE_KEY_JWT_REGISTRY), &env_with_key(corrupt))
            .unwrap_err();
        assert!(
            err.0
                .contains("does not hold a parseable PKCS#8 private key"),
            "unexpected error: {err}"
        );
    }
}
