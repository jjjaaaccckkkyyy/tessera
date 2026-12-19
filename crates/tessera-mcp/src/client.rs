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
//!
//! SSE fallback: a server answering the Streamable POST with 404/405 never
//! spoke it, so the client falls back to the legacy SSE transport — GET
//! the event stream, take the `endpoint` event (same-origin only), and run
//! the same JSON-RPC over the endpoint with replies matched off the
//! stream. The attempt sees one session either way.

use std::time::Duration;

use super::egress::{EgressPolicy, check_url};
use super::{McpToolTimeoutSource, SUPPORTED_REVISIONS, latest_revision};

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
    /// The endpoint answered 404/405 to the Streamable POST: it wants the
    /// legacy SSE transport. `open_session` consumes this into a fallback;
    /// it never escapes a successful open.
    StreamableUnavailable(String),
    Unreachable(String),
    /// A reworded timeout: the bound and policy source that fired.
    Timeout {
        bound: Duration,
        source: McpToolTimeoutSource,
    },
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
        Self::Timeout {
            bound,
            source: McpToolTimeoutSource::Default,
        }
    }

    pub fn timeout_with_source(bound: Duration, source: McpToolTimeoutSource) -> Self {
        Self::Timeout { bound, source }
    }

    /// The model-facing wording, scrubbed by the caller.
    pub fn wording(&self) -> String {
        match self {
            Self::Egress(refusal) => format!("mcp egress gate refused: {}", refusal.message),
            Self::Auth { stage, message } => {
                format!("mcp auth failed at stage {}: {message}", stage.as_str())
            }
            Self::Protocol(message) => format!("mcp protocol error: {message}"),
            Self::StreamableUnavailable(message) => {
                format!("mcp protocol error: {message}")
            }
            Self::Unreachable(message) => format!("mcp unreachable: {message}"),
            Self::Timeout { bound, source } => match source {
                McpToolTimeoutSource::Default => format!(
                    "the call outlived the per-call bound MCP_OPERATION_TIMEOUT_MS ({} ms) — the wedged call was abandoned at the bound",
                    bound.as_millis()
                ),
                McpToolTimeoutSource::Server | McpToolTimeoutSource::Tool => format!(
                    "the call outlived the per-call bound the MCP {} timeout policy ({} ms) — the wedged call was abandoned at the bound",
                    source.as_str(),
                    bound.as_millis()
                ),
            },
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
    pub timeout_source: McpToolTimeoutSource,
    /// The legacy SSE transport once the Streamable POST proves the
    /// server never spoke it. `None` until the fallback engages.
    legacy: tokio::sync::Mutex<Option<LegacySse>>,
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
            timeout_source: McpToolTimeoutSource::Default,
            legacy: tokio::sync::Mutex::new(None),
        })
    }

    pub fn with_timeout_source(mut self, source: McpToolTimeoutSource) -> Self {
        self.timeout_source = source;
        self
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
        builder = self.apply_auth(builder);
        builder.json(body)
    }

    /// The credential half of a request: explicit bearer first, else the
    /// authorization header's credential (scheme-insensitive), shared by
    /// the Streamable POSTs and the legacy SSE GET/POSTs.
    fn apply_auth(&self, mut builder: reqwest::RequestBuilder) -> reqwest::RequestBuilder {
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
        builder
    }

    async fn round_trip(
        &self,
        body: &serde_json::Value,
        session: Option<&Session>,
    ) -> Result<(Option<String>, serde_json::Value), McpError> {
        if self.legacy.lock().await.is_some() {
            return self.round_trip_legacy(body).await;
        }
        check_url(&self.url, &self.policy, self.actor_server)
            .await
            .map_err(McpError::Egress)?;
        let response = tokio::time::timeout(self.timeout, self.request(body, session).send())
            .await
            .map_err(|_| McpError::timeout_with_source(self.timeout, self.timeout_source))?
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
            return Err(McpError::StreamableUnavailable(format!(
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
            .map_err(|_| McpError::timeout_with_source(self.timeout, self.timeout_source))?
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
    /// the server answers, else the attempt fails. A server answering the
    /// Streamable POST with 404/405 falls back to the legacy SSE transport.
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
        let (session_id, value) = match self.round_trip(&body, None).await {
            Ok(open) => open,
            Err(McpError::StreamableUnavailable(_)) => return self.open_legacy(client_name).await,
            Err(other) => return Err(other),
        };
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
        if self.legacy.lock().await.take().is_some() {
            // The legacy transport dies with its GET stream: dropping it
            // is the close.
            return;
        }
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

    /// Open the legacy SSE transport: GET the event stream, take the
    /// `endpoint` event (same-origin only), and run the same `initialize`
    /// over the endpoint with replies matched off the stream.
    async fn open_legacy(&self, client_name: &str) -> Result<Session, McpError> {
        check_url(&self.url, &self.policy, self.actor_server)
            .await
            .map_err(McpError::Egress)?;
        let mut builder = self
            .http
            .get(&self.url)
            .header("accept", "text/event-stream");
        builder = self.apply_auth(builder);
        let response = tokio::time::timeout(self.timeout, builder.send())
            .await
            .map_err(|_| McpError::timeout_with_source(self.timeout, self.timeout_source))?
            .map_err(|e| McpError::unreachable(e.to_string()))?;
        if !response.status().is_success() {
            return Err(McpError::protocol(format!(
                "the mcp SSE fallback GET answered {}",
                response.status().as_u16()
            )));
        }
        let mut stream = LegacyStream::new(response.bytes_stream());
        let (event, data) = stream.next_event(self.timeout, self.timeout_source).await?;
        if event.as_deref() != Some("endpoint") {
            return Err(McpError::protocol(
                "the mcp SSE stream opened without an endpoint event",
            ));
        }
        let base: reqwest::Url = self
            .url
            .parse()
            .map_err(|e| McpError::unreachable(format!("the mcp url does not parse ({e})")))?;
        let endpoint: reqwest::Url = data
            .parse::<reqwest::Url>()
            .or_else(|_| base.join(&data))
            .map_err(|_| McpError::protocol("the mcp SSE endpoint event names no usable URL"))?;
        if endpoint.origin() != base.origin() {
            return Err(McpError::protocol(
                "mcp SSE endpoint origin does not match the configured origin",
            ));
        }
        self.legacy.lock().await.replace(LegacySse {
            endpoint: endpoint.to_string(),
            stream,
        });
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
        let (_, value) = self.round_trip(&body, None).await?;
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
        // The legacy server needs no session delete; the stream's end is
        // the close. Notifications carry no id, so the POST alone settles
        // them — nothing ever arrives to match.
        let initialized = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        });
        self.round_trip(&initialized, None).await?;
        Ok(Session { id: None, revision })
    }

    /// One JSON-RPC exchange over the legacy endpoint: POST the body, then
    /// read the stream until the matching id arrives. Notifications (no
    /// id) POST and return an empty result.
    async fn round_trip_legacy(
        &self,
        body: &serde_json::Value,
    ) -> Result<(Option<String>, serde_json::Value), McpError> {
        let endpoint = self
            .legacy
            .lock()
            .await
            .as_ref()
            .map(|legacy| legacy.endpoint.clone())
            .ok_or_else(|| McpError::protocol("the mcp SSE fallback lost its stream"))?;
        let mut builder = self
            .http
            .post(&endpoint)
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream");
        builder = self.apply_auth(builder);
        let response = tokio::time::timeout(self.timeout, builder.json(body).send())
            .await
            .map_err(|_| McpError::timeout_with_source(self.timeout, self.timeout_source))?
            .map_err(|e| McpError::unreachable(e.to_string()))?;
        if response.status() == reqwest::StatusCode::UNAUTHORIZED
            || response.status() == reqwest::StatusCode::FORBIDDEN
        {
            return Err(McpError::auth(
                AuthStage::Discover,
                format!("the mcp endpoint answered {}", response.status().as_u16()),
            ));
        }
        if !response.status().is_success() {
            return Err(McpError::unreachable(format!(
                "the mcp endpoint answered {}",
                response.status().as_u16()
            )));
        }
        let Some(id) = body.get("id").cloned() else {
            return Ok((None, serde_json::Value::Null));
        };
        let mut legacy = self.legacy.lock().await;
        let stream = legacy
            .as_mut()
            .map(|legacy| &mut legacy.stream)
            .ok_or_else(|| McpError::protocol("the mcp SSE fallback lost its stream"))?;
        loop {
            let (_, data) = stream.next_event(self.timeout, self.timeout_source).await?;
            let Ok(value) = serde_json::from_str::<serde_json::Value>(&data) else {
                continue;
            };
            if value.get("id") == Some(&id) {
                return Ok((None, value));
            }
        }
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

/// The legacy SSE transport: the message endpoint plus its GET stream.
struct LegacySse {
    endpoint: String,
    stream: LegacyStream,
}

/// The open GET stream: buffered bytes plus one parsed frame at a time.
/// Frames split on the blank line; `data:` lines join with `\n`, comments
/// and unknown fields never surface.
struct LegacyStream {
    stream: std::pin::Pin<Box<dyn futures::Stream<Item = reqwest::Result<bytes::Bytes>> + Send>>,
    buf: String,
}

impl LegacyStream {
    fn new(
        stream: impl futures::Stream<Item = reqwest::Result<bytes::Bytes>> + Send + 'static,
    ) -> Self {
        Self {
            stream: Box::pin(stream),
            buf: String::new(),
        }
    }

    /// The next `(event, data)` frame: `event` is `None` for bare message
    /// lines. The stream ending first is unreachable, not a timeout.
    async fn next_event(
        &mut self,
        timeout: Duration,
        source: McpToolTimeoutSource,
    ) -> Result<(Option<String>, String), McpError> {
        use futures::StreamExt as _;
        loop {
            if let Some(frame) = take_frame(&mut self.buf) {
                return Ok(frame);
            }
            let chunk = tokio::time::timeout(timeout, self.stream.next())
                .await
                .map_err(|_| McpError::timeout_with_source(timeout, source))?;
            let Some(chunk) = chunk else {
                return Err(McpError::unreachable(
                    "the mcp SSE stream ended mid-session",
                ));
            };
            let chunk = chunk.map_err(|e| McpError::unreachable(e.to_string()))?;
            self.buf.push_str(&String::from_utf8_lossy(&chunk));
        }
    }
}

/// Split one blank-line-delimited frame off the front of `buf`.
fn take_frame(buf: &mut String) -> Option<(Option<String>, String)> {
    let end = buf.find("\n\n").or_else(|| buf.find("\r\n\r\n"))?;
    let frame: String = buf.drain(..end).collect();
    while buf.starts_with('\n') || buf.starts_with("\r\n") {
        buf.drain(..buf.find('\n').unwrap() + 1);
    }
    let mut event = None;
    let mut data = Vec::new();
    for line in frame.lines() {
        if let Some(name) = line.strip_prefix("event:") {
            event = Some(name.trim().to_owned());
        } else if let Some(payload) = line.strip_prefix("data:") {
            data.push(payload.strip_prefix(' ').unwrap_or(payload));
        }
    }
    Some((event, data.join("\n")))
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
