//! The Streamable HTTP client: one fresh connection per attempt. Each
//! `list_tools` and `call_tool` opens its own session (`initialize` →
//! `notifications/initialized` → request → close) and shares nothing across
//! attempts; the Redis catalog (cross-process) is what skips repeat
//! `tools/list` calls, not a kept-alive connection.
//!
//! Revision pins: the handshake offers the pin (or the newest supported
//! revision); a server answering anything else fails the attempt. Every
//! request carries the negotiated `MCP-Protocol-Version`, and the session
//! id once the server issues one. Redirects are refused outright.

use std::time::Duration;

use super::egress::{EgressPolicy, check_url};
use super::{SUPPORTED_REVISIONS, latest_revision};

/// A tool as `tools/list` named it: the definition the model sees.
#[derive(Clone, Debug, PartialEq)]
pub struct ListedTool {
    pub name: String,
    pub description: String,
    pub input_schema: serde_json::Value,
}

/// A `tools/call` answer: ordered content blocks plus the error flag.
#[derive(Clone, Debug, PartialEq)]
pub struct CallResult {
    pub content: Vec<serde_json::Value>,
    pub is_error: bool,
}

/// Where an attempt failed. `Discover` covers `initialize`/`tools/list`;
/// `Token`/`Refresh` cover OAuth legs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthStage {
    Discover,
    Token,
    Refresh,
}

impl AuthStage {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Discover => "discover",
            Self::Token => "token",
            Self::Refresh => "refresh",
        }
    }
}

/// Every way one MCP attempt can fail. Auth and egress failures degrade the
/// server to unbound tools; nothing here is fatal to generation.
#[derive(Clone, Debug)]
pub enum McpError {
    Egress(super::egress::EgressRefusal),
    Auth {
        stage: AuthStage,
        message: String,
    },
    Protocol(String),
    Unreachable(String),
    /// A reworded timeout: the bound that fired, never the raw error.
    Timeout(Duration),
}

impl McpError {
    pub fn auth(stage: AuthStage, message: impl Into<String>) -> Self {
        Self::Auth {
            stage,
            message: message.into(),
        }
    }

    pub fn protocol(message: impl Into<String>) -> Self {
        Self::Protocol(message.into())
    }

    pub fn unreachable(message: impl Into<String>) -> Self {
        Self::Unreachable(message.into())
    }

    pub fn timeout(bound: Duration) -> Self {
        Self::Timeout(bound)
    }

    /// The model-facing wording, scrubbed by the caller.
    pub fn wording(&self) -> String {
        match self {
            Self::Egress(refusal) => format!("mcp egress gate refused: {}", refusal.message),
            Self::Auth { stage, message } => {
                format!("mcp auth failed at stage {}: {message}", stage.as_str())
            }
            Self::Protocol(message) => format!("mcp protocol error: {message}"),
            Self::Unreachable(message) => format!("mcp unreachable: {message}"),
            Self::Timeout(bound) => format!("mcp request timed out after {} ms", bound.as_millis()),
        }
    }

    pub fn is_auth(&self) -> bool {
        matches!(self, Self::Auth { .. })
    }
}

impl std::fmt::Display for McpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.wording())
    }
}

impl std::error::Error for McpError {}

/// One attempt's connection: the endpoint, its headers, and the negotiated
/// revision. Constructed fresh per attempt; dropped (with a best-effort
/// session close) when the attempt ends.
pub struct McpClient {
    http: reqwest::Client,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub bearer: Option<String>,
    pub policy: EgressPolicy,
    pub actor_server: bool,
    /// The pinned revision, when the registry names one.
    pub pin: Option<String>,
    pub timeout: Duration,
}

impl McpClient {
    pub fn new(
        url: String,
        headers: Vec<(String, String)>,
        bearer: Option<String>,
        policy: EgressPolicy,
        actor_server: bool,
        pin: Option<String>,
        timeout: Duration,
    ) -> Result<Self, McpError> {
        let http = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout + Duration::from_secs(5))
            .build()
            .map_err(|e| McpError::unreachable(format!("building the mcp client ({e})")))?;
        Ok(Self {
            http,
            url,
            headers,
            bearer,
            policy,
            actor_server,
            pin,
            timeout,
        })
    }

    fn request(
        &self,
        body: &serde_json::Value,
        session: Option<&Session>,
    ) -> reqwest::RequestBuilder {
        let mut builder = self
            .http
            .post(&self.url)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream");
        for (name, value) in &self.headers {
            if name.eq_ignore_ascii_case("authorization") {
                continue;
            }
            builder = builder.header(name, value);
        }
        if let Some(session) = session {
            builder = builder.header("mcp-protocol-version", &session.revision);
            if let Some(id) = &session.id {
                builder = builder.header("mcp-session-id", id);
            }
        } else if let Some(pin) = &self.pin {
            builder = builder.header("mcp-protocol-version", pin);
        }
        if let Some(bearer) = &self.bearer {
            builder = builder.bearer_auth(bearer);
        } else if let Some(auth) = self
            .headers
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
            .map(|(_, value)| value.clone())
        {
            let credential = auth
                .strip_prefix("Bearer ")
                .or_else(|| auth.strip_prefix("bearer "))
                .unwrap_or(&auth);
            builder = builder.bearer_auth(credential);
        }
        builder.json(body)
    }

    async fn round_trip(
        &self,
        body: &serde_json::Value,
        session: Option<&Session>,
    ) -> Result<(Option<String>, serde_json::Value), McpError> {
        check_url(&self.url, &self.policy, self.actor_server)
            .await
            .map_err(McpError::Egress)?;
        let response = tokio::time::timeout(self.timeout, self.request(body, session).send())
            .await
            .map_err(|_| McpError::timeout(self.timeout))?
            .map_err(|e| {
                if e.is_builder() || e.is_body() {
                    McpError::protocol(format!("building the mcp request ({e})"))
                } else if e.is_connect() {
                    McpError::unreachable(format!("connecting to the mcp server ({e})"))
                } else {
                    McpError::unreachable(e.to_string())
                }
            })?;
        let status = response.status().as_u16();
        if (300..400).contains(&status) {
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("(no location)");
            return Err(McpError::Egress(super::egress::EgressRefusal {
                rule: "redirect",
                message: format!(
                    "mcp egress gate refused {}: redirects are never followed on mcp connections — the endpoint answered {status} pointing at {location}",
                    self.url
                ),
            }));
        }
        if status == 401 || status == 403 || status == 407 {
            return Err(McpError::auth(
                AuthStage::Discover,
                format!("the mcp endpoint answered {status}"),
            ));
        }
        if status == 404 || status == 405 {
            return Err(McpError::protocol(format!(
                "the mcp endpoint answered {status} — it does not speak Streamable HTTP"
            )));
        }
        if !(200..300).contains(&status) {
            return Err(McpError::unreachable(format!(
                "the mcp endpoint answered {status}"
            )));
        }
        let session_id = response
            .headers()
            .get("mcp-session-id")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_owned();
        let text = tokio::time::timeout(self.timeout, response.text())
            .await
            .map_err(|_| McpError::timeout(self.timeout))?
            .map_err(|e| McpError::unreachable(e.to_string()))?;
        let value = if content_type.contains("text/event-stream") || looks_like_sse(&text) {
            sse_payload(&text).ok_or_else(|| {
                McpError::protocol("the mcp endpoint answered an unreadable event stream")
            })?
        } else {
            serde_json::from_str(&text)
                .map_err(|_| McpError::protocol("the mcp endpoint answered off-schema JSON"))?
        };
        Ok((session_id, value))
    }

    /// Open a session: `initialize` with the pin (or the newest supported
    /// revision), then `notifications/initialized`. The pin must match what
    /// the server answers, else the attempt fails.
    pub async fn open_session(&self, client_name: &str) -> Result<Session, McpError> {
        let offer = self
            .pin
            .clone()
            .unwrap_or_else(|| latest_revision().to_owned());
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": "tessera-init",
            "method": "initialize",
            "params": {
                "protocolVersion": offer,
                "capabilities": {},
                "clientInfo": {"name": client_name, "version": "0.1.0"}
            }
        });
        let (session_id, value) = self.round_trip(&body, None).await?;
        let result = rpc_result(&value, "initialize")?;
        let revision = result
            .get("protocolVersion")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                McpError::protocol("the mcp initialize answer names no protocolVersion")
            })?
            .to_owned();
        if let Some(pin) = &self.pin {
            if &revision != pin {
                return Err(McpError::protocol(format!(
                    "the mcp server answered protocolVersion '{revision}' but the registry pins '{pin}'"
                )));
            }
        } else if !SUPPORTED_REVISIONS.contains(&revision.as_str()) {
            return Err(McpError::protocol(format!(
                "the mcp server answered unsupported protocolVersion '{revision}'"
            )));
        }
        let session = Session {
            id: session_id,
            revision,
        };
        // Fire-and-forget is wrong here: a server that never sees
        // `notifications/initialized` may refuse the next request.
        let initialized = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        });
        self.round_trip(&initialized, Some(&session)).await?;
        Ok(session)
    }

    pub async fn close_session(&self, session: &Session) {
        let Some(id) = &session.id else { return };
        check_url(&self.url, &self.policy, self.actor_server)
            .await
            .ok();
        let _ = self
            .http
            .delete(&self.url)
            .header("mcp-session-id", id)
            .send()
            .await;
    }

    pub async fn list_tools(
        &self,
        session: &Session,
    ) -> Result<(Vec<ListedTool>, Option<u64>), McpError> {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": "tessera-list",
            "method": "tools/list",
            "params": {}
        });
        let (_, value) = self.round_trip(&body, Some(session)).await?;
        let result = rpc_result(&value, "tools/list")?;
        let raw_tools = result
            .get("tools")
            .and_then(serde_json::Value::as_array)
            .ok_or_else(|| {
                McpError::protocol("the mcp tools/list answer carries no tools array")
            })?;
        let mut tools = Vec::with_capacity(raw_tools.len());
        for tool in raw_tools {
            let name = tool
                .get("name")
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    McpError::protocol("the mcp tools/list answer names a tool without a name")
                })?;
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
        // Servers may hint a catalog lifetime; the operator override wins
        // at the registry layer.
        let ttl_hint = result
            .get("_meta")
            .and_then(|meta| meta.get("cacheTtlMs"))
            .and_then(serde_json::Value::as_u64);
        Ok((tools, ttl_hint))
    }

    pub async fn call_tool(
        &self,
        session: &Session,
        name: &str,
        arguments: &serde_json::Value,
    ) -> Result<CallResult, McpError> {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": "tessera-call",
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments}
        });
        let (_, value) = self.round_trip(&body, Some(session)).await?;
        let result = rpc_result(&value, "tools/call")?;
        let content = result
            .get("content")
            .and_then(serde_json::Value::as_array)
            .cloned()
            .unwrap_or_default();
        let is_error = result
            .get("isError")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false);
        Ok(CallResult { content, is_error })
    }
}

/// One open session: the server's session id plus the negotiated revision.
#[derive(Clone, Debug)]
pub struct Session {
    pub id: Option<String>,
    pub revision: String,
}

fn rpc_result<'a>(
    value: &'a serde_json::Value,
    method: &str,
) -> Result<&'a serde_json::Value, McpError> {
    if let Some(error) = value.get("error") {
        let message = error
            .get("message")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("unknown error");
        let code = error.get("code").and_then(serde_json::Value::as_i64);
        // Method-level auth denials read as auth failures so the server
        // degrades instead of erroring the push.
        if code == Some(-32001) || message.to_lowercase().contains("unauthorized") {
            return Err(McpError::auth(
                AuthStage::Discover,
                format!("the mcp {method} call was refused ({message})"),
            ));
        }
        return Err(McpError::protocol(format!(
            "the mcp {method} call failed ({message})"
        )));
    }
    value
        .get("result")
        .ok_or_else(|| McpError::protocol(format!("the mcp {method} answer carries no result")))
}

fn looks_like_sse(text: &str) -> bool {
    text.trim_start().starts_with("event:") || text.lines().any(|line| line.starts_with("data:"))
}

/// Take the last JSON-RPC payload out of a `text/event-stream` body.
fn sse_payload(text: &str) -> Option<serde_json::Value> {
    let mut last = None;
    let mut data = String::new();
    let mut in_event = false;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("data:") {
            data.push_str(rest.trim_start());
            data.push('\n');
            in_event = true;
        } else if line.trim().is_empty() {
            flush_block(&mut data, &mut in_event, &mut last);
        }
    }
    flush_block(&mut data, &mut in_event, &mut last);
    last
}

fn flush_block(data: &mut String, in_event: &mut bool, last: &mut Option<serde_json::Value>) {
    if *in_event {
        if let Ok(value) = serde_json::from_str::<serde_json::Value>(data.trim()) {
            *last = Some(value);
        }
        data.clear();
        *in_event = false;
    }
}

/// Scrub secret values out of text, longest first so nested secrets cannot
/// survive inside longer ones.
pub fn scrub(text: &str, secrets: &[String]) -> String {
    let mut redacted: Vec<&str> = secrets
        .iter()
        .map(String::as_str)
        .filter(|s| s.len() >= 4)
        .collect();
    redacted.sort_by_key(|s| std::cmp::Reverse(s.len()));
    let mut out = text.to_owned();
    for secret in redacted {
        if out.contains(secret) {
            out = out.replace(secret, "[redacted]");
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_payload_takes_the_last_data_block() {
        let body = "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"a\":1}}\n\nevent: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"a\":2}}\n\n";
        assert_eq!(
            sse_payload(body),
            Some(serde_json::json!({"jsonrpc":"2.0","id":1,"result":{"a":2}}))
        );
    }

    #[test]
    fn scrub_replaces_longest_first() {
        let out = scrub(
            "x secret-token y token z",
            &["token".to_owned(), "secret-token".to_owned()],
        );
        assert_eq!(out, "x [redacted] y [redacted] z");
    }

    #[test]
    fn scrub_ignores_tiny_secrets() {
        let out = scrub("bearer abc", &["abc".to_owned()]);
        assert_eq!(out, "bearer abc");
    }
    #[test]
    fn rpc_errors_read_as_protocol() {
        let value = serde_json::json!({"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"not found"}});
        let err = rpc_result(&value, "tools/list").unwrap_err();
        assert!(matches!(err, McpError::Protocol(_)));
    }
}
