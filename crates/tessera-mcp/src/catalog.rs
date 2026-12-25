//! The Redis tool catalog: a cross-process cache over `tools/list` so a
//! fresh connection per attempt rarely pays for discovery.
//!
//! Key: `{prefix}mcp:catalog:v1:{sha256hex(resolution context)}` — url,
//! protocol versions, actor flag, headers, auth identity, egress flags,
//! limits — never a secret value.
//! Record: `{version: 1, discoveredAtMs, expiresAtMs, tools[]}`, written
//! with `SET ... PXAT expiresAtMs`. The record is never published when it
//! exceeds 1 MiB, fails strict decode on read, or contains any server
//! secret — credentials never land in the catalog, logs, or observations.

use super::client::ListedTool;
use super::{MAX_CATALOG_BYTES, RESERVED_TOOL_NAMES, SUPPORTED_REVISIONS};
use redis::AsyncCommands;
use sha2::{Digest, Sha256};

const CATALOG_VERSION: u32 = 1;

/// The resolution context a catalog key binds: the same endpoint under
/// different headers, credentials, egress bounds, or caps resolves (and
/// caches) separately, matching the reference digest. Values that vary per
/// push (the actor assertion) never enter the key.
pub struct CatalogKeyContext<'a> {
    pub url: &'a str,
    pub protocol_version: Option<&'a str>,
    pub actor: bool,
    pub headers: &'a [(String, String)],
    pub auth_identity: Option<String>,
    pub trusted_hosts_only: bool,
    pub trusted_hosts: &'a [String],
    pub skip_ssrf_check_for_actor: bool,
    pub tools_max_per_server: usize,
    pub tool_definition_max_bytes: usize,
    /// Sorted registry tool allowlist, omitted when the entry has no `tools`.
    pub allowlist: Option<Vec<String>>,
}

/// Hash the catalog key's identity half: stable across restarts, blind to
/// secret values (only the auth identity hash rides, never a credential).
pub fn key_digest(ctx: &CatalogKeyContext<'_>) -> String {
    let mut headers: Vec<(String, &str)> = ctx
        .headers
        .iter()
        .filter(|(name, _)| !ctx.actor || !name.eq_ignore_ascii_case("authorization"))
        .map(|(name, value)| (name.to_lowercase(), value.as_str()))
        .collect();
    headers.sort();
    let mut trusted: Vec<String> = ctx
        .trusted_hosts
        .iter()
        .map(|host| host.to_lowercase())
        .collect();
    trusted.sort();
    let protocol = match ctx.protocol_version {
        Some(pin) => serde_json::json!(pin),
        None => serde_json::json!(SUPPORTED_REVISIONS),
    };
    let mut elements = vec![
        serde_json::json!(normalized_url(ctx.url)),
        protocol,
        serde_json::json!(ctx.actor),
        serde_json::json!(headers),
        serde_json::json!(ctx.auth_identity),
        serde_json::json!([
            ctx.trusted_hosts_only,
            trusted,
            !ctx.trusted_hosts_only && ctx.actor && ctx.skip_ssrf_check_for_actor,
        ]),
        serde_json::json!([ctx.tools_max_per_server, ctx.tool_definition_max_bytes]),
    ];
    if let Some(allowlist) = &ctx.allowlist {
        let mut sorted: Vec<&str> = allowlist.iter().map(String::as_str).collect();
        sorted.sort_unstable();
        sorted.dedup();
        elements.push(serde_json::json!(sorted));
    }
    let canonical = serde_json::Value::Array(elements);
    let mut hasher = Sha256::new();
    hasher.update(canonical.to_string().as_bytes());
    hex::encode(hasher.finalize())
}

fn normalized_url(url: &str) -> String {
    url::Url::parse(url)
        .map(|parsed| parsed.to_string())
        .unwrap_or_else(|_| url.to_owned())
}

pub fn key_for(prefix: &str, ctx: &CatalogKeyContext<'_>) -> String {
    format!("{prefix}mcp:catalog:v1:{}", key_digest(ctx))
}

/// One cached discovery: the tools plus the bounds that published them.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogEntry {
    pub tools: Vec<ListedTool>,
    pub expires_at_ms: u64,
}

/// Operator maximum lifetime for a cached discovery. A server `ttlMs` hint
/// may shorten this lifetime, never extend it.
pub(crate) fn effective_ttl_ms(fixed_ttl_ms: u64, hint_ttl_ms: Option<u64>) -> u64 {
    hint_ttl_ms.map_or(fixed_ttl_ms, |hint| hint.min(fixed_ttl_ms))
}

/// The Redis-backed catalog. Cloned handles share the connection manager.
#[derive(Clone, Debug)]
pub struct Catalog {
    redis: redis::aio::ConnectionManager,
    prefix: String,
    /// Operator maximum lifetime; server `ttlMs` hints may shorten but never extend it.
    fixed_ttl_ms: u64,
}

impl Catalog {
    pub fn new(redis: redis::aio::ConnectionManager, prefix: String, fixed_ttl_ms: u64) -> Self {
        Self {
            redis,
            prefix,
            fixed_ttl_ms,
        }
    }

    /// Read one server's cached tools. Any strict-decode failure, an
    /// expired record, or a reserved tool name reads as a miss — the
    /// caller rediscovers live.
    pub async fn get(&self, ctx: &CatalogKeyContext<'_>, now_ms: u64) -> Option<CatalogEntry> {
        let key = key_for(&self.prefix, ctx);
        let raw: Option<Vec<u8>> = self.redis.clone().get(&key).await.ok()?;
        decode(&raw?, now_ms)
    }

    /// Publish one discovery using the operator maximum lifetime.
    pub async fn put(
        &self,
        ctx: &CatalogKeyContext<'_>,
        tools: &[ListedTool],
        now_ms: u64,
        secrets: &[String],
    ) -> bool {
        self.put_with_ttl(ctx, tools, now_ms, secrets, None).await
    }

    /// Publish one discovery, honoring a server `ttlMs` hint when shorter than
    /// the operator maximum. Returns `false` (without writing) when the
    /// effective TTL is zero, the record exceeds the byte cap, or it carries
    /// any server secret.
    pub async fn put_with_ttl(
        &self,
        ctx: &CatalogKeyContext<'_>,
        tools: &[ListedTool],
        now_ms: u64,
        secrets: &[String],
        hint_ttl_ms: Option<u64>,
    ) -> bool {
        let ttl_ms = effective_ttl_ms(self.fixed_ttl_ms, hint_ttl_ms);
        if ttl_ms == 0 {
            return false;
        }
        let expires_at_ms = now_ms.saturating_add(ttl_ms);
        // Reserved names never reach the record: a discovery containing one
        // still caches its bindable tools instead of poisoning the entry
        // into a permanent strict-decode miss.
        let tools: Vec<&ListedTool> = tools
            .iter()
            .filter(|tool| !RESERVED_TOOL_NAMES.contains(&tool.name.as_str()))
            .collect();
        let record = serde_json::json!({
            "version": CATALOG_VERSION,
            "discoveredAtMs": now_ms,
            "expiresAtMs": expires_at_ms,
            "tools": tools.iter().map(|tool| serde_json::json!({
                "name": tool.name,
                "description": tool.description,
                "inputSchema": tool.input_schema,
            })).collect::<Vec<_>>(),
        });
        let bytes = match serde_json::to_vec(&record) {
            Ok(bytes) => bytes,
            Err(_) => return false,
        };
        if bytes.len() > MAX_CATALOG_BYTES {
            return false;
        }
        if contains_secret(&record, secrets) {
            return false;
        }
        let key = key_for(&self.prefix, ctx);
        self.redis
            .clone()
            .set_options::<_, _, ()>(
                &key,
                bytes,
                redis::SetOptions::default().with_expiration(redis::SetExpiry::PXAT(expires_at_ms)),
            )
            .await
            .is_ok()
    }
}

fn decode(raw: &[u8], now_ms: u64) -> Option<CatalogEntry> {
    if raw.len() > MAX_CATALOG_BYTES {
        return None;
    }
    let record: serde_json::Value = serde_json::from_slice(raw).ok()?;
    if record.get("version").and_then(serde_json::Value::as_u64) != Some(u64::from(CATALOG_VERSION))
    {
        return None;
    }
    let expires_at_ms = record.get("expiresAtMs")?.as_u64()?;
    if expires_at_ms <= now_ms {
        return None;
    }
    let raw_tools = record.get("tools")?.as_array()?;
    let mut tools = Vec::with_capacity(raw_tools.len());
    for tool in raw_tools {
        let name = tool.get("name")?.as_str()?;
        if name.is_empty() || RESERVED_TOOL_NAMES.contains(&name) {
            return None;
        }
        tools.push(ListedTool {
            name: name.to_owned(),
            description: tool
                .get("description")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            input_schema: tool
                .get("inputSchema")
                .cloned()
                .unwrap_or_else(|| serde_json::json!({"type": "object"})),
        });
    }
    Some(CatalogEntry {
        tools,
        expires_at_ms,
    })
}

/// True when any string inside the record carries a secret value.
fn contains_secret(record: &serde_json::Value, secrets: &[String]) -> bool {
    let mut stack = vec![record];
    while let Some(value) = stack.pop() {
        match value {
            serde_json::Value::String(text) => {
                if secrets.iter().any(|s| s.len() >= 4 && text.contains(s)) {
                    return true;
                }
            }
            serde_json::Value::Array(items) => stack.extend(items),
            serde_json::Value::Object(map) => stack.extend(map.values()),
            _ => {}
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tool() -> ListedTool {
        ListedTool {
            name: "lookup".into(),
            description: "look things up".into(),
            input_schema: serde_json::json!({"type": "object"}),
        }
    }

    fn record_bytes(tools: &[ListedTool], expires_at_ms: u64) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "discoveredAtMs": 1,
            "expiresAtMs": expires_at_ms,
            "tools": tools.iter().map(|t| serde_json::json!({
                "name": t.name, "description": t.description, "inputSchema": t.input_schema,
            })).collect::<Vec<_>>(),
        }))
        .unwrap()
    }

    fn ctx<'a>(
        url: &'a str,
        headers: &'a [(String, String)],
        auth_identity: Option<String>,
        actor: bool,
    ) -> CatalogKeyContext<'a> {
        static TRUSTED: &[String] = &[];
        CatalogKeyContext {
            url,
            protocol_version: None,
            actor,
            headers,
            auth_identity,
            trusted_hosts_only: false,
            trusted_hosts: TRUSTED,
            skip_ssrf_check_for_actor: true,
            tools_max_per_server: 32,
            tool_definition_max_bytes: 16_384,
            allowlist: None,
        }
    }

    static NO_HEADERS: &[(String, String)] = &[];

    fn plain(url: &str) -> CatalogKeyContext<'_> {
        ctx(url, NO_HEADERS, None, false)
    }

    #[test]
    fn key_is_stable_and_url_scoped() {
        assert_eq!(
            key_for("tessera:", &plain("https://x/mcp")),
            key_for("tessera:", &plain("https://x/mcp"))
        );
        assert_ne!(
            key_for("tessera:", &plain("https://x/mcp")),
            key_for("tessera:", &plain("https://y/mcp"))
        );
        assert!(
            key_for("tessera:", &plain("https://x/mcp")).starts_with("tessera:mcp:catalog:v1:")
        );
    }

    #[test]
    fn key_rekeys_on_header_auth_egress_and_limit_changes() {
        let base = plain("https://x/mcp");
        let headers = vec![("x-tenant".to_owned(), "acme".to_owned())];
        let rekeyed = [
            ctx("https://x/mcp", &headers, None, false),
            ctx(
                "https://x/mcp",
                &[],
                Some("[\"client-secret-basic\",\"c\",\"i\",null,\"h\"]".into()),
                false,
            ),
            CatalogKeyContext {
                trusted_hosts_only: true,
                ..ctx("https://x/mcp", NO_HEADERS, None, false)
            },
            CatalogKeyContext {
                tools_max_per_server: 8,
                ..ctx("https://x/mcp", NO_HEADERS, None, false)
            },
            CatalogKeyContext {
                protocol_version: Some("2025-03-26"),
                ..ctx("https://x/mcp", NO_HEADERS, None, false)
            },
        ];
        for changed in &rekeyed {
            assert_ne!(
                key_digest(&base),
                key_digest(changed),
                "the resolution context change must rekey"
            );
        }
    }

    #[test]
    fn allowlist_rekeys_and_ignores_input_order() {
        let none = plain("https://x/mcp");
        let ab = CatalogKeyContext {
            allowlist: Some(vec!["a".into(), "b".into()]),
            ..plain("https://x/mcp")
        };
        let ba = CatalogKeyContext {
            allowlist: Some(vec!["b".into(), "a".into()]),
            ..plain("https://x/mcp")
        };
        let ac = CatalogKeyContext {
            allowlist: Some(vec!["a".into(), "c".into()]),
            ..plain("https://x/mcp")
        };
        assert_ne!(key_digest(&none), key_digest(&ab));
        assert_eq!(key_digest(&ab), key_digest(&ba));
        assert_ne!(key_digest(&ab), key_digest(&ac));
    }

    #[test]
    fn actor_servers_ignore_the_authorization_header() {
        let auth = vec![("Authorization".to_owned(), "Bearer caller".to_owned())];
        assert_eq!(
            key_digest(&ctx("https://x/mcp", &auth, None, true)),
            key_digest(&ctx("https://x/mcp", &[], None, true)),
            "the per-push assertion never keys an actor entry"
        );
        assert_ne!(
            key_digest(&ctx("https://x/mcp", &auth, None, false)),
            key_digest(&ctx("https://x/mcp", &[], None, false)),
            "a static credential still scopes a non-actor entry"
        );
    }

    #[test]
    fn strict_decode_accepts_a_fresh_record() {
        let entry = decode(&record_bytes(&[tool()], 999), 1).unwrap();
        assert_eq!(entry.tools, vec![tool()]);
        assert_eq!(entry.expires_at_ms, 999);
    }

    #[test]
    fn decode_rejects_expired_wrong_version_and_reserved() {
        assert!(decode(&record_bytes(&[tool()], 1), 1).is_none());
        let mut raw = record_bytes(&[tool()], 999);
        raw[11] = b'2';
        assert!(decode(&raw, 1).is_none());
        for name in ["register_task", "set_agent_prompt"] {
            let reserved = ListedTool {
                name: name.into(),
                ..tool()
            };
            assert!(
                decode(&record_bytes(&[reserved], 999), 1).is_none(),
                "{name} must be rejected from external MCP catalog"
            );
        }
    }

    #[test]
    fn secret_strings_poison_the_record() {
        let record =
            serde_json::json!({"tools": [{"name": "t", "description": "bearer abc123 here"}]});
        assert!(contains_secret(&record, &["abc123".to_owned()]));
        assert!(!contains_secret(&record, &["zzz".to_owned()]));
    }

    #[test]
    fn effective_ttl_honors_shorter_hint_and_clamps_to_operator_ceiling() {
        assert_eq!(effective_ttl_ms(21_600_000, None), 21_600_000);
        assert_eq!(effective_ttl_ms(21_600_000, Some(300_000)), 300_000);
        assert_eq!(effective_ttl_ms(21_600_000, Some(86_400_000)), 21_600_000);
        assert_eq!(effective_ttl_ms(21_600_000, Some(0)), 0);
    }
}
