//! Pure MCP `2026-07-28` wire protocol helpers shared by the client, public
//! gateway server, and internal resource server.
//!
//! Keeps version negotiation, Streamable HTTP routing header encoding,
//! `x-mcp-header` extraction, and response framing in one place so modern
//! (`2026-07-28+`) and legacy (`2025-11-25` and earlier) eras never diverge.

use std::collections::HashSet;

use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

pub const LATEST_MCP_VERSION: &str = "2026-07-28";
pub const SERVER_SUPPORTED_VERSIONS: &[&str] =
    &["2026-07-28", "2025-11-25", "2025-06-18", "2025-03-26"];
pub const LEGACY_SERVER_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26"];

pub const HEADER_MISMATCH: i64 = -32020;
pub const MISSING_REQUIRED_CLIENT_CAPABILITY: i64 = -32021;
pub const UNSUPPORTED_PROTOCOL_VERSION: i64 = -32022;

pub const META_PROTOCOL_VERSION: &str = "io.modelcontextprotocol/protocolVersion";
pub const META_CLIENT_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";
pub const META_CLIENT_INFO: &str = "io.modelcontextprotocol/clientInfo";
pub const META_SERVER_INFO: &str = "io.modelcontextprotocol/serverInfo";

const BASE64_SENTINEL_PREFIX: &str = "=?base64?";
const BASE64_SENTINEL_SUFFIX: &str = "?=";
const JS_MAX_SAFE_INTEGER: i64 = 9_007_199_254_740_991;
const JS_MIN_SAFE_INTEGER: i64 = -9_007_199_254_740_991;

pub fn is_modern_version(version: &str) -> bool {
    version >= LATEST_MCP_VERSION
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProtocolEra {
    Modern(&'static str),
    Legacy(&'static str),
}

impl ProtocolEra {
    pub fn is_modern(self) -> bool {
        matches!(self, Self::Modern(_))
    }

    pub fn version(self) -> &'static str {
        match self {
            Self::Modern(v) | Self::Legacy(v) => v,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CacheScope {
    Public,
    Private,
}

impl CacheScope {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Public => "public",
            Self::Private => "private",
        }
    }

    pub fn from_str_opt(raw: &str) -> Option<Self> {
        match raw {
            "public" => Some(Self::Public),
            "private" => Some(Self::Private),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeaderParamKind {
    String,
    Integer,
    Boolean,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeaderParamRule {
    pub header_name: String,
    pub path: Vec<String>,
    pub kind: HeaderParamKind,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProtocolRejection {
    pub status: u16,
    pub code: i64,
    pub message: String,
    pub data: Option<Value>,
}

fn is_plain_header_safe(raw: &str) -> bool {
    if raw.is_empty() {
        return true;
    }
    if raw.starts_with(BASE64_SENTINEL_PREFIX) && raw.ends_with(BASE64_SENTINEL_SUFFIX) {
        return false;
    }
    let bytes = raw.as_bytes();
    if matches!(bytes.first(), Some(b' ' | b'\t')) || matches!(bytes.last(), Some(b' ' | b'\t')) {
        return false;
    }
    bytes
        .iter()
        .all(|b| (0x21..=0x7E).contains(b) || *b == b' ' || *b == b'\t')
}

/// Encode an `Mcp-Name` or `Mcp-Param-*` header value per MCP `2026-07-28`.
pub fn encode_header_value(raw: &str) -> String {
    if is_plain_header_safe(raw) {
        raw.to_owned()
    } else {
        format!(
            "{BASE64_SENTINEL_PREFIX}{}{BASE64_SENTINEL_SUFFIX}",
            STANDARD.encode(raw.as_bytes())
        )
    }
}

/// Decode an `Mcp-Name` or `Mcp-Param-*` header value per MCP `2026-07-28`.
pub fn decode_header_value(raw: &str) -> Result<String, &'static str> {
    if raw
        .bytes()
        .any(|b| !(0x21..=0x7E).contains(&b) && b != b' ' && b != b'\t')
    {
        return Err("header value contains invalid characters");
    }
    if let Some(rest) = raw.strip_prefix(BASE64_SENTINEL_PREFIX)
        && let Some(encoded) = rest.strip_suffix(BASE64_SENTINEL_SUFFIX)
    {
        let bytes = STANDARD
            .decode(encoded)
            .map_err(|_| "header value has invalid base64 sentinel payload")?;
        return String::from_utf8(bytes)
            .map_err(|_| "header value base64 payload is not valid UTF-8");
    }
    Ok(raw.to_owned())
}

/// RFC 9110 Section 5.1 HTTP field-name token (`1*tchar`).
pub fn is_valid_http_token(name: &str) -> bool {
    !name.is_empty()
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(
                    b,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        })
}

/// Extract and validate all `x-mcp-header` rules statically reachable via
/// `properties` chains in a tool's `inputSchema`.
pub fn extract_x_mcp_headers(input_schema: &Value) -> Result<Vec<HeaderParamRule>, String> {
    let mut rules = Vec::new();
    let mut seen_names = HashSet::new();
    let mut path = Vec::new();
    walk_schema(input_schema, &mut path, true, &mut seen_names, &mut rules)?;
    Ok(rules)
}

fn walk_schema(
    node: &Value,
    path: &mut Vec<String>,
    reachable: bool,
    seen_names: &mut HashSet<String>,
    rules: &mut Vec<HeaderParamRule>,
) -> Result<(), String> {
    let Some(obj) = node.as_object() else {
        return Ok(());
    };
    if let Some(raw_header) = obj.get("x-mcp-header") {
        if !reachable {
            return Err("x-mcp-header is only permitted on statically reachable properties".into());
        }
        if path.is_empty() {
            return Err("x-mcp-header is not permitted on the schema root".into());
        }
        let Some(name) = raw_header.as_str() else {
            return Err("x-mcp-header must be a non-empty string".into());
        };
        if !is_valid_http_token(name) {
            return Err(format!(
                "x-mcp-header '{name}' is not a valid HTTP token name"
            ));
        }
        let lower = name.to_ascii_lowercase();
        if !seen_names.insert(lower) {
            return Err(format!(
                "duplicate x-mcp-header '{name}' (case-insensitive)"
            ));
        }
        let kind = match obj.get("type").and_then(Value::as_str) {
            Some("string") => HeaderParamKind::String,
            Some("integer") => HeaderParamKind::Integer,
            Some("boolean") => HeaderParamKind::Boolean,
            Some(other) => {
                return Err(format!(
                    "x-mcp-header '{name}' requires type string, integer, or boolean (got '{other}')"
                ));
            }
            None => {
                return Err(format!(
                    "x-mcp-header '{name}' requires primitive type string, integer, or boolean"
                ));
            }
        };
        rules.push(HeaderParamRule {
            header_name: name.to_owned(),
            path: path.clone(),
            kind,
        });
    }

    if let Some(props) = obj.get("properties").and_then(Value::as_object) {
        for (key, child) in props {
            path.push(key.clone());
            walk_schema(child, path, reachable, seen_names, rules)?;
            path.pop();
        }
    }

    for key in [
        "items",
        "prefixItems",
        "additionalProperties",
        "not",
        "if",
        "then",
        "else",
    ] {
        if let Some(sub) = obj.get(key) {
            if let Some(arr) = sub.as_array() {
                for item in arr {
                    walk_schema(item, path, false, seen_names, rules)?;
                }
            } else {
                walk_schema(sub, path, false, seen_names, rules)?;
            }
        }
    }
    for key in ["oneOf", "anyOf", "allOf"] {
        if let Some(arr) = obj.get(key).and_then(Value::as_array) {
            for item in arr {
                walk_schema(item, path, false, seen_names, rules)?;
            }
        }
    }
    if obj.contains_key("$ref") {
        // Any `$ref` target is outside the static `properties` chain; reject if
        // `x-mcp-header` sits on the same node (handled above) or nested `$defs`.
        for defs_key in ["$defs", "definitions"] {
            if let Some(defs) = obj.get(defs_key).and_then(Value::as_object) {
                for def in defs.values() {
                    walk_schema(def, path, false, seen_names, rules)?;
                }
            }
        }
    } else {
        for defs_key in ["$defs", "definitions"] {
            if let Some(defs) = obj.get(defs_key).and_then(Value::as_object) {
                for def in defs.values() {
                    walk_schema(def, path, false, seen_names, rules)?;
                }
            }
        }
    }
    Ok(())
}

/// Extract encoded `Mcp-Param-{Name}` HTTP headers from tool call arguments.
pub fn extract_param_headers(
    rules: &[HeaderParamRule],
    arguments: &Value,
) -> Vec<(String, String)> {
    let mut headers = Vec::new();
    for rule in rules {
        let mut cursor = arguments;
        let mut found = true;
        for segment in &rule.path {
            let Some(next) = cursor.as_object().and_then(|map| map.get(segment)) else {
                found = false;
                break;
            };
            cursor = next;
        }
        if !found || cursor.is_null() {
            continue;
        }
        let raw_value = match (rule.kind, cursor) {
            (HeaderParamKind::String, Value::String(s)) => Some(s.clone()),
            (HeaderParamKind::Boolean, Value::Bool(b)) => {
                Some(if *b { "true" } else { "false" }.to_owned())
            }
            (HeaderParamKind::Integer, Value::Number(n)) => n
                .as_i64()
                .filter(|v| (JS_MIN_SAFE_INTEGER..=JS_MAX_SAFE_INTEGER).contains(v))
                .map(|v| v.to_string()),
            _ => None,
        };
        if let Some(raw) = raw_value {
            headers.push((
                format!("Mcp-Param-{}", rule.header_name),
                encode_header_value(&raw),
            ));
        }
    }
    headers
}

/// Validate an incoming Streamable HTTP JSON-RPC request against dual-era
/// (`2026-07-28` modern + `2025-*` legacy) version and routing-header rules.
pub fn validate_incoming_request(
    header_version: Option<&str>,
    header_method: Option<&str>,
    header_name: Option<&str>,
    method: &str,
    params: &Value,
    supported: &'static [&'static str],
) -> Result<ProtocolEra, ProtocolRejection> {
    let Some(raw_ver) = header_version else {
        if params
            .get("_meta")
            .and_then(|m| m.get(META_PROTOCOL_VERSION))
            .is_some()
        {
            return Err(ProtocolRejection {
                status: 400,
                code: HEADER_MISMATCH,
                message: "Header mismatch: missing required MCP-Protocol-Version header".into(),
                data: None,
            });
        }
        return Ok(ProtocolEra::Legacy("2025-03-26"));
    };
    let trimmed = raw_ver.trim();
    let Some(&ver) = supported.iter().find(|&&v| v == trimmed) else {
        return Err(ProtocolRejection {
            status: 400,
            code: UNSUPPORTED_PROTOCOL_VERSION,
            message: "Unsupported protocol version".into(),
            data: Some(json!({
                "supported": supported,
                "requested": trimmed,
            })),
        });
    };
    if !is_modern_version(ver) {
        return Ok(ProtocolEra::Legacy(ver));
    }

    let Some(meta) = params.get("_meta").and_then(Value::as_object) else {
        return Err(ProtocolRejection {
            status: 400,
            code: HEADER_MISMATCH,
            message: "Header mismatch: missing required params._meta.io.modelcontextprotocol/protocolVersion".into(),
            data: None,
        });
    };
    let Some(body_ver) = meta.get(META_PROTOCOL_VERSION).and_then(Value::as_str) else {
        return Err(ProtocolRejection {
            status: 400,
            code: HEADER_MISMATCH,
            message: "Header mismatch: missing required params._meta.io.modelcontextprotocol/protocolVersion".into(),
            data: None,
        });
    };
    if body_ver != ver {
        return Err(ProtocolRejection {
            status: 400,
            code: HEADER_MISMATCH,
            message: format!(
                "Header mismatch: MCP-Protocol-Version '{ver}' does not match body value '{body_ver}'"
            ),
            data: None,
        });
    }
    if !meta
        .get(META_CLIENT_CAPABILITIES)
        .is_some_and(Value::is_object)
    {
        return Err(ProtocolRejection {
            status: 400,
            code: -32602,
            message: "Invalid params: missing required params._meta.io.modelcontextprotocol/clientCapabilities object".into(),
            data: None,
        });
    }
    match header_method {
        Some(hm) if hm == method => {}
        Some(hm) => {
            return Err(ProtocolRejection {
                status: 400,
                code: HEADER_MISMATCH,
                message: format!(
                    "Header mismatch: Mcp-Method header value '{hm}' does not match body method '{method}'"
                ),
                data: None,
            });
        }
        None => {
            return Err(ProtocolRejection {
                status: 400,
                code: HEADER_MISMATCH,
                message: "Header mismatch: missing required Mcp-Method header".into(),
                data: None,
            });
        }
    }

    if matches!(method, "tools/call" | "prompts/get" | "resources/read") {
        let Some(raw_name) = header_name else {
            return Err(ProtocolRejection {
                status: 400,
                code: HEADER_MISMATCH,
                message: "Header mismatch: missing required Mcp-Name header".into(),
                data: None,
            });
        };
        let decoded = decode_header_value(raw_name).map_err(|reason| ProtocolRejection {
            status: 400,
            code: HEADER_MISMATCH,
            message: format!("Header mismatch: invalid Mcp-Name header ({reason})"),
            data: None,
        })?;
        let body_name = if method == "resources/read" {
            params.get("uri").and_then(Value::as_str)
        } else {
            params.get("name").and_then(Value::as_str)
        };
        if let Some(expected) = body_name
            && decoded != expected
        {
            return Err(ProtocolRejection {
                status: 400,
                code: HEADER_MISMATCH,
                message: format!(
                    "Header mismatch: Mcp-Name header value '{decoded}' does not match body value '{expected}'"
                ),
                data: None,
            });
        }
    }

    Ok(ProtocolEra::Modern(ver))
}

/// Attach `resultType: "complete"` and `_meta.io.modelcontextprotocol/serverInfo`
/// for modern (`2026-07-28+`) responses. Legacy responses are returned untouched.
pub fn finalize_result(
    era: ProtocolEra,
    mut result: Value,
    server_name: &str,
    server_version: &str,
) -> Value {
    if era.is_modern()
        && let Some(obj) = result.as_object_mut()
    {
        obj.insert("resultType".into(), json!("complete"));
        let meta = obj
            .entry("_meta".to_owned())
            .or_insert_with(|| json!({}))
            .as_object_mut();
        if let Some(meta_obj) = meta {
            meta_obj.insert(
                META_SERVER_INFO.into(),
                json!({
                    "name": server_name,
                    "version": server_version,
                }),
            );
        }
    }
    result
}

/// Attach `ttlMs` and `cacheScope` plus modern `resultType` and `serverInfo`
/// for cacheable modern (`2026-07-28+`) responses. Legacy responses are untouched.
pub fn finalize_cacheable_result(
    era: ProtocolEra,
    mut result: Value,
    ttl_ms: u64,
    cache_scope: CacheScope,
    server_name: &str,
    server_version: &str,
) -> Value {
    if era.is_modern()
        && let Some(obj) = result.as_object_mut()
    {
        obj.insert("ttlMs".into(), json!(ttl_ms));
        obj.insert("cacheScope".into(), json!(cache_scope.as_str()));
    }
    finalize_result(era, result, server_name, server_version)
}

/// Build the per-request `_meta` object required by MCP `2026-07-28`.
pub fn build_request_meta(version: &str, client_name: &str, client_version: &str) -> Value {
    json!({
        META_PROTOCOL_VERSION: version,
        META_CLIENT_CAPABILITIES: {},
        META_CLIENT_INFO: {
            "name": client_name,
            "version": client_version,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_value_round_trips_ascii_utf8_whitespace_and_sentinel() {
        for raw in [
            "us-west1",
            "Hello, 世界",
            " padded ",
            "line1\nline2",
            "=?base64?literal?=",
        ] {
            let encoded = encode_header_value(raw);
            if raw == "us-west1" {
                assert_eq!(encoded, "us-west1");
            } else {
                assert!(encoded.starts_with(BASE64_SENTINEL_PREFIX), "{encoded}");
                assert!(encoded.ends_with(BASE64_SENTINEL_SUFFIX), "{encoded}");
            }
            assert_eq!(decode_header_value(&encoded).unwrap(), raw);
        }
        assert!(decode_header_value("bad\nheader").is_err());
        assert!(decode_header_value("=?base64?!!!?=").is_err());
    }

    #[test]
    fn extract_x_mcp_headers_accepts_nested_properties_and_rejects_invalid_shapes() {
        let valid = json!({
            "type": "object",
            "properties": {
                "region": { "type": "string", "x-mcp-header": "Region" },
                "ctx": {
                    "type": "object",
                    "properties": {
                        "shard": { "type": "integer", "x-mcp-header": "Shard" },
                        "dryRun": { "type": "boolean", "x-mcp-header": "Dry-Run" }
                    }
                }
            }
        });
        let rules = extract_x_mcp_headers(&valid).expect("valid schema");
        assert_eq!(rules.len(), 3);
        let headers = extract_param_headers(
            &rules,
            &json!({
                "region": "us-west1",
                "ctx": { "shard": 42, "dryRun": null }
            }),
        );
        assert_eq!(
            headers,
            vec![
                ("Mcp-Param-Region".into(), "us-west1".into()),
                ("Mcp-Param-Shard".into(), "42".into()),
            ]
        );

        let unsafe_int = extract_param_headers(
            &rules,
            &json!({ "ctx": { "shard": JS_MAX_SAFE_INTEGER + 1 } }),
        );
        assert!(unsafe_int.is_empty());

        for bad in [
            json!({"type":"object","properties":{"n":{"type":"number","x-mcp-header":"N"}}}),
            json!({"type":"object","properties":{"a":{"type":"array","items":{"type":"string","x-mcp-header":"I"}}}}),
            json!({"type":"object","oneOf":[{"type":"object","properties":{"x":{"type":"string","x-mcp-header":"X"}}}]}),
            json!({"type":"object","$defs":{"d":{"type":"object","properties":{"x":{"type":"string","x-mcp-header":"X"}}}}}),
            json!({"type":"object","properties":{"a":{"type":"string","x-mcp-header":"Dup"},"b":{"type":"string","x-mcp-header":"dup"}}}),
            json!({"type":"object","properties":{"a":{"type":"string","x-mcp-header":"bad name"}}}),
            json!({"type":"object","properties":{"a":{"type":"string","x-mcp-header":""}}}),
        ] {
            assert!(
                extract_x_mcp_headers(&bad).is_err(),
                "expected rejection for {bad}"
            );
        }
    }

    #[test]
    fn validate_incoming_request_enforces_modern_headers_and_allows_legacy() {
        let meta = build_request_meta("2026-07-28", "tessera", "0.1.0");
        let params = json!({ "name": "whoami", "_meta": meta });

        let era = validate_incoming_request(
            Some("2026-07-28"),
            Some("tools/call"),
            Some("whoami"),
            "tools/call",
            &params,
            SERVER_SUPPORTED_VERSIONS,
        )
        .expect("valid modern request");
        assert_eq!(era, ProtocolEra::Modern("2026-07-28"));

        // Mismatched Mcp-Method -> -32020
        let err = validate_incoming_request(
            Some("2026-07-28"),
            Some("tools/list"),
            Some("whoami"),
            "tools/call",
            &params,
            SERVER_SUPPORTED_VERSIONS,
        )
        .unwrap_err();
        assert_eq!(err.status, 400);
        assert_eq!(err.code, HEADER_MISMATCH);

        // Missing Mcp-Name -> -32020
        let err = validate_incoming_request(
            Some("2026-07-28"),
            Some("tools/call"),
            None,
            "tools/call",
            &params,
            SERVER_SUPPORTED_VERSIONS,
        )
        .unwrap_err();
        assert_eq!(err.status, 400);
        assert_eq!(err.code, HEADER_MISMATCH);

        // Missing clientCapabilities -> -32602
        let no_caps = json!({ "name": "whoami", "_meta": { META_PROTOCOL_VERSION: "2026-07-28" } });
        let err = validate_incoming_request(
            Some("2026-07-28"),
            Some("tools/call"),
            Some("whoami"),
            "tools/call",
            &no_caps,
            SERVER_SUPPORTED_VERSIONS,
        )
        .unwrap_err();
        assert_eq!(err.status, 400);
        assert_eq!(err.code, -32602);

        // Unsupported version -> -32022 with supported array
        let err = validate_incoming_request(
            Some("1999-01-01"),
            None,
            None,
            "tools/list",
            &json!({}),
            SERVER_SUPPORTED_VERSIONS,
        )
        .unwrap_err();
        assert_eq!(err.status, 400);
        assert_eq!(err.code, UNSUPPORTED_PROTOCOL_VERSION);
        assert_eq!(
            err.data.unwrap()["supported"],
            json!(SERVER_SUPPORTED_VERSIONS)
        );

        // Missing version header with modern _meta -> -32020
        let err = validate_incoming_request(
            None,
            None,
            None,
            "tools/list",
            &params,
            SERVER_SUPPORTED_VERSIONS,
        )
        .unwrap_err();
        assert_eq!(err.status, 400);
        assert_eq!(err.code, HEADER_MISMATCH);

        // Missing version header without modern _meta -> legacy 2025-03-26
        let era = validate_incoming_request(
            None,
            None,
            None,
            "initialize",
            &json!({ "protocolVersion": "2025-03-26" }),
            SERVER_SUPPORTED_VERSIONS,
        )
        .unwrap();
        assert_eq!(era, ProtocolEra::Legacy("2025-03-26"));
    }

    #[test]
    fn finalize_helpers_only_annotate_modern_responses() {
        let base = json!({ "tools": [] });
        assert_eq!(
            finalize_cacheable_result(
                ProtocolEra::Legacy("2025-11-25"),
                base.clone(),
                300_000,
                CacheScope::Public,
                "srv",
                "1.0",
            ),
            base
        );
        let modern = finalize_cacheable_result(
            ProtocolEra::Modern("2026-07-28"),
            base,
            300_000,
            CacheScope::Public,
            "srv",
            "1.0",
        );
        assert_eq!(modern["resultType"], "complete");
        assert_eq!(modern["ttlMs"], 300_000);
        assert_eq!(modern["cacheScope"], "public");
        assert_eq!(modern["_meta"][META_SERVER_INFO]["name"], "srv");
    }
}
