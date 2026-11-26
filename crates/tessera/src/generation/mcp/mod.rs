//! MCP toolset ring: a Streamable-HTTP-only registry loaded from the
//! environment, with egress/SSRF gating, per-server protocol revision pins,
//! fresh connections per attempt, and a Redis tool catalog.
//!
//! Only this module (inside `tessera::generation`, the one place that may
//! touch the network for inference) dials MCP servers, so the
//! `rig_isolation` gate stays green: nothing here imports rig or rmcp. The
//! Streamable HTTP client below is hand-rolled over `reqwest` so every hop
//! passes the egress gate, sends the pinned revision, and never shares a
//! connection across attempts.

pub mod catalog;
pub mod client;
pub mod egress;
pub mod oauth;
pub mod registry;

pub use catalog::{Catalog, CatalogKeyContext};
pub use client::{CallResult, ListedTool, McpClient, McpError};
pub use egress::{EgressPolicy, EgressRefusal};
pub use registry::{BoundTool, BoundTools, McpExecutor, McpHandle};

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
pub const RESERVED_TOOL_NAMES: &[&str] = &["register_task", "report_plan"];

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

/// `MCP_SERVERS_JSON` OAuth shape: `client-secret-basic` mints tokens with
/// the client-credentials grant; `private-key-jwt` signs a client assertion
/// (signing is deferred: its servers degrade to unbound with a WARN, see
/// [`oauth`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpServerAuth {
    pub method: AuthMethod,
    pub client_id: String,
    pub key_env: Option<String>,
    pub secret_env: Option<String>,
    pub expected_issuer: String,
    pub scope: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthMethod {
    PrivateKeyJwt,
    ClientSecretBasic,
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
            .finish()
    }
}

/// The operator MCP knobs. Secrets never land here: only env var *names*.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpConfig {
    pub servers: Vec<McpServerEntry>,
    /// Kill-switch for per-push inline servers; the registry is unaffected.
    pub envelope_servers: bool,
    /// Fixed catalog lifetime; always applied, matching the reference
    /// 21.6M default. Server hints never extend or shorten it.
    pub tool_cache_ttl_ms: u64,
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
    /// Default cap on tool-loop turns per generation attempt.
    pub tool_max_turns: u64,
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            servers: Vec::new(),
            envelope_servers: true,
            tool_cache_ttl_ms: DEFAULT_TOOL_CACHE_TTL_MS,
            tool_timeout_ms: DEFAULT_TOOL_TIMEOUT_MS,
            tool_result_max_bytes: DEFAULT_TOOL_RESULT_MAX_BYTES,
            tool_definition_max_bytes: DEFAULT_TOOL_DEFINITION_MAX_BYTES,
            tools_max_per_server: DEFAULT_TOOLS_MAX_PER_SERVER,
            tools_max_bound: DEFAULT_TOOLS_MAX_BOUND,
            domain_allowlist: Vec::new(),
            allowlist_only: false,
            skip_ssrf_check_for_actor: true,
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

fn parse_servers(
    raw: &str,
    getenv: &dyn Fn(&str) -> Option<String>,
) -> Result<Vec<McpServerEntry>, McpConfigError> {
    let parsed: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| invalid(format!("MCP_SERVERS_JSON is not valid JSON ({e})")))?;
    let entries = parsed
        .as_array()
        .ok_or_else(|| invalid("MCP_SERVERS_JSON must be a JSON array of server entries"))?;
    let mut servers = Vec::with_capacity(entries.len());
    for (i, entry) in entries.iter().enumerate() {
        servers.push(parse_entry(
            &format!("MCP_SERVERS_JSON[{i}]"),
            entry,
            getenv,
        )?);
    }
    let mut seen = std::collections::HashSet::new();
    for (i, server) in servers.iter().enumerate() {
        if !seen.insert(server.id.as_str()) {
            return Err(invalid(format!(
                "MCP_SERVERS_JSON[{i}].id ('{}') duplicates an earlier id — server ids must be unique",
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
    Ok(McpServerEntry {
        id: id.to_owned(),
        url: url.to_owned(),
        protocol_version,
        headers,
        token_env,
        auth,
        actor,
        tools,
    })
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
    let scope = record
        .get("scope")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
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
    let der = pem_to_der(pem).ok_or_else(|| {
        invalid(format!(
            "{path}.keyEnv ('{env_name}') does not hold a parseable PKCS#8 private key"
        ))
    })?;
    let oid = pkcs8_algorithm_oid(&der).ok_or_else(|| {
        invalid(format!(
            "{path}.keyEnv ('{env_name}') does not hold a parseable PKCS#8 private key"
        ))
    })?;
    // rsaEncryption 1.2.840.113549.1.1.1, Ed25519 1.3.101.112.
    if oid == [0x2A, 0x86, 0x48, 0x86, 0xF7, 0x0D, 0x01, 0x01, 0x01] {
        Ok(KeyAlgorithm::Rsa)
    } else if oid == [0x2B, 0x65, 0x70] {
        Ok(KeyAlgorithm::Ed25519)
    } else {
        Err(invalid(format!(
            "{path}.keyEnv ('{env_name}') holds an unsupported key type — Ed25519 (EdDSA) and RSA (RS256) are the supported shapes"
        )))
    }
}

fn pem_to_der(pem: &str) -> Option<Vec<u8>> {
    let pem = pem.trim();
    let mut lines = pem.lines();
    let first = lines.next()?.trim();
    if !first.starts_with("-----BEGIN ") || !first.ends_with("-----") {
        return None;
    }
    let mut body = String::new();
    for line in lines {
        let line = line.trim();
        if line.starts_with("-----END ") {
            break;
        }
        body.push_str(line);
    }
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.decode(&body).ok()
}

/// Read the `AlgorithmIdentifier` OID out of a PKCS#8 `OneAsymmetricKey`
/// with just enough DER to name the key type: outer SEQUENCE, INTEGER
/// version, inner SEQUENCE, OID tag + length + bytes.
fn pkcs8_algorithm_oid(der: &[u8]) -> Option<Vec<u8>> {
    let mut cursor = der;
    let (tag, _) = read_tlv(&mut cursor)?;
    if tag != 0x30 {
        return None;
    }
    let (tag, _) = read_tlv(&mut cursor)?;
    if tag != 0x02 {
        return None;
    }
    let (tag, _) = read_tlv(&mut cursor)?;
    if tag != 0x30 {
        return None;
    }
    let (tag, oid) = read_tlv(&mut cursor)?;
    if tag != 0x06 {
        return None;
    }
    Some(oid.to_vec())
}

fn read_tlv<'a>(cursor: &mut &'a [u8]) -> Option<(u8, &'a [u8])> {
    let &[tag, len0, ref rest @ ..] = *cursor else {
        return None;
    };
    let (len, rest) = if len0 & 0x80 == 0 {
        (usize::from(len0), rest)
    } else {
        let count = usize::from(len0 & 0x7F);
        if count == 0 || count > 4 || rest.len() < count {
            return None;
        }
        let mut len = 0usize;
        for byte in &rest[..count] {
            len = len.checked_shl(8)?.checked_add(usize::from(*byte))?;
        }
        (len, &rest[count..])
    };
    if rest.len() < len {
        return None;
    }
    *cursor = &rest[len..];
    Some((tag, &rest[..len]))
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
}
