//! The Redis tool catalog: a cross-process cache over `tools/list` so a
//! fresh connection per attempt rarely pays for discovery.
//!
//! Key: `{prefix}mcp:catalog:v1:{sha256hex(server id + "\n" + url)}`.
//! Record: `{version: 1, discoveredAtMs, expiresAtMs, tools[]}`, written
//! with `SET ... PXAT expiresAtMs`. The record is never published when it
//! exceeds 1 MiB, fails strict decode on read, or contains any server
//! secret — credentials never land in the catalog, logs, or observations.

use redis::AsyncCommands;
use sha2::{Digest, Sha256};

use super::client::ListedTool;
use super::{MAX_CATALOG_BYTES, RESERVED_TOOL_NAMES};

const CATALOG_VERSION: u32 = 1;

/// Hash the catalog key's identity half: stable across restarts, blind to
/// secret values (ids and urls carry none).
pub fn key_digest(server_id: &str, url: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(server_id.as_bytes());
    hasher.update(b"\n");
    hasher.update(url.as_bytes());
    hex::encode(hasher.finalize())
}

pub fn key_for(prefix: &str, server_id: &str, url: &str) -> String {
    format!("{prefix}mcp:catalog:v1:{}", key_digest(server_id, url))
}

/// One cached discovery: the tools plus the bounds that published them.
#[derive(Clone, Debug, PartialEq)]
pub struct CatalogEntry {
    pub tools: Vec<ListedTool>,
    pub expires_at_ms: u64,
}

/// The Redis-backed catalog. Cloned handles share the connection manager.
#[derive(Clone, Debug)]
pub struct Catalog {
    redis: redis::aio::ConnectionManager,
    prefix: String,
    /// Fixed operator lifetime; `None` honors the server's hint.
    fixed_ttl_ms: Option<u64>,
}

impl Catalog {
    pub fn new(
        redis: redis::aio::ConnectionManager,
        prefix: String,
        fixed_ttl_ms: Option<u64>,
    ) -> Self {
        Self {
            redis,
            prefix,
            fixed_ttl_ms,
        }
    }

    /// Read one server's cached tools. Any strict-decode failure, an
    /// expired record, or a reserved tool name reads as a miss — the
    /// caller rediscovers live.
    pub async fn get(&self, server_id: &str, url: &str, now_ms: u64) -> Option<CatalogEntry> {
        let key = key_for(&self.prefix, server_id, url);
        let raw: Option<Vec<u8>> = self.redis.clone().get(&key).await.ok()?;
        decode(&raw?, now_ms)
    }

    /// Publish one discovery. Returns `false` (without writing) when the
    /// record exceeds the byte cap or carries any server secret.
    pub async fn put(
        &self,
        server_id: &str,
        url: &str,
        tools: &[ListedTool],
        hint_ttl_ms: Option<u64>,
        now_ms: u64,
        secrets: &[String],
    ) -> bool {
        let ttl_ms = match self.fixed_ttl_ms.or(hint_ttl_ms) {
            Some(ttl) if ttl > 0 => ttl,
            _ => return false,
        };
        let expires_at_ms = now_ms.saturating_add(ttl_ms);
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
        let key = key_for(&self.prefix, server_id, url);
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

    #[test]
    fn key_is_stable_and_url_scoped() {
        assert_eq!(
            key_for("tessera:", "a", "https://x/mcp"),
            key_for("tessera:", "a", "https://x/mcp")
        );
        assert_ne!(
            key_for("tessera:", "a", "https://x/mcp"),
            key_for("tessera:", "a", "https://y/mcp")
        );
        assert!(key_for("tessera:", "a", "https://x/mcp").starts_with("tessera:mcp:catalog:v1:"));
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
        let reserved = ListedTool {
            name: "register_task".into(),
            ..tool()
        };
        assert!(decode(&record_bytes(&[reserved], 999), 1).is_none());
    }

    #[test]
    fn secret_strings_poison_the_record() {
        let record =
            serde_json::json!({"tools": [{"name": "t", "description": "bearer abc123 here"}]});
        assert!(contains_secret(&record, &["abc123".to_owned()]));
        assert!(!contains_secret(&record, &["zzz".to_owned()]));
    }
}
