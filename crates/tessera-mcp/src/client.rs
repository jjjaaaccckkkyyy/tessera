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
use tessera_core::mcp_protocol::{
    CacheScope, HEADER_MISMATCH, LATEST_MCP_VERSION, MISSING_REQUIRED_CLIENT_CAPABILITY,
    ProtocolEra, UNSUPPORTED_PROTOCOL_VERSION, build_request_meta, encode_header_value,
    extract_param_headers, extract_x_mcp_headers, is_modern_version,
};

/// Server-advertised freshness and visibility hints from `tools/list`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ListToolsCacheHint {
    pub ttl_ms: Option<u64>,
    pub cache_scope: Option<CacheScope>,
}

impl ListToolsCacheHint {
    pub fn is_cacheable(self) -> bool {
        self.cache_scope != Some(CacheScope::Private) && self.ttl_ms != Some(0)
    }
}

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
        extra_headers: &[(String, String)],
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
        for (name, value) in extra_headers {
            builder = builder.header(name, value);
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
        self.round_trip_with_headers(body, session, &[]).await
    }

    async fn round_trip_with_headers(
        &self,
        body: &serde_json::Value,
        session: Option<&Session>,
        extra_headers: &[(String, String)],
    ) -> Result<(Option<String>, serde_json::Value), McpError> {
        match self.round_trip_raw(body, session, extra_headers).await {
            Ok(ok) => Ok(ok),
            Err(RoundTripErr::Fatal(err)) => Err(err),
            Err(RoundTripErr::Modern(ModernRejection::UnsupportedProtocolVersion {
                requested,
                ..
            })) => Err(McpError::protocol(format!(
                "the mcp server rejected unsupported protocolVersion '{requested}'"
            ))),
            Err(RoundTripErr::Modern(ModernRejection::MethodNotFound(message))) => Err(
                McpError::protocol(format!("the mcp call failed ({message})")),
            ),
            Err(RoundTripErr::Modern(ModernRejection::ModernProtocolError(message))) => Err(
                McpError::protocol(format!("the mcp request failed ({message})")),
            ),
            Err(RoundTripErr::Modern(ModernRejection::LegacyFallback(message))) => {
                Err(McpError::protocol(message))
            }
        }
    }

    async fn round_trip_raw(
        &self,
        body: &serde_json::Value,
        session: Option<&Session>,
        extra_headers: &[(String, String)],
    ) -> Result<(Option<String>, serde_json::Value), RoundTripErr> {
        if self.legacy.lock().await.is_some() {
            return self
                .round_trip_legacy(body)
                .await
                .map_err(RoundTripErr::Fatal);
        }
        check_url(&self.url, &self.policy, self.actor_server)
            .await
            .map_err(|e| RoundTripErr::Fatal(McpError::Egress(e)))?;
        let response = tokio::time::timeout(
            self.timeout,
            self.request(body, session, extra_headers).send(),
        )
        .await
        .map_err(|_| {
            RoundTripErr::Fatal(McpError::timeout_with_source(
                self.timeout,
                self.timeout_source,
            ))
        })?
        .map_err(|e| {
            RoundTripErr::Fatal(if e.is_builder() || e.is_body() {
                McpError::protocol(format!("building the mcp request ({e})"))
            } else if e.is_connect() {
                McpError::unreachable(format!("connecting to the mcp server ({e})"))
            } else {
                McpError::unreachable(e.to_string())
            })
        })?;
        let status = response.status().as_u16();
        if (300..400).contains(&status) {
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("(no location)");
            return Err(RoundTripErr::Fatal(McpError::Egress(
                super::egress::EgressRefusal {
                    rule: "redirect",
                    message: format!(
                        "mcp egress gate refused {}: redirects are never followed on mcp connections — the endpoint answered {status} pointing at {location}",
                        self.url
                    ),
                },
            )));
        }
        if status == 401 || status == 403 || status == 407 {
            return Err(RoundTripErr::Fatal(McpError::auth(
                AuthStage::Discover,
                format!("the mcp endpoint answered {status}"),
            )));
        }
        if status == 405 {
            return Err(RoundTripErr::Fatal(McpError::StreamableUnavailable(
                format!("the mcp endpoint answered {status} — it does not speak Streamable HTTP"),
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
            .map_err(|_| {
                RoundTripErr::Fatal(McpError::timeout_with_source(
                    self.timeout,
                    self.timeout_source,
                ))
            })?
            .map_err(|e| RoundTripErr::Fatal(McpError::unreachable(e.to_string())))?;
        if status == 404 {
            if let Some(rejection) = parse_modern_rejection(status, &text) {
                return Err(RoundTripErr::Modern(rejection));
            }
            return Err(RoundTripErr::Fatal(McpError::StreamableUnavailable(
                format!("the mcp endpoint answered {status} — it does not speak Streamable HTTP"),
            )));
        }
        if status == 400 {
            if let Some(rejection) = parse_modern_rejection(status, &text) {
                return Err(RoundTripErr::Modern(rejection));
            }
            return Err(RoundTripErr::Modern(ModernRejection::LegacyFallback(
                format!("the mcp endpoint answered {status}"),
            )));
        }
        if !(200..300).contains(&status) {
            return Err(RoundTripErr::Fatal(McpError::unreachable(format!(
                "the mcp endpoint answered {status}"
            ))));
        }
        if status == 202 || (body.get("id").is_none() && text.trim().is_empty()) {
            return Ok((session_id, serde_json::Value::Null));
        }
        let value = if content_type.contains("text/event-stream") || looks_like_sse(&text) {
            sse_payload(&text).ok_or_else(|| {
                RoundTripErr::Fatal(McpError::protocol(
                    "the mcp endpoint answered an unreadable event stream",
                ))
            })?
        } else {
            serde_json::from_str(&text).map_err(|_| {
                RoundTripErr::Fatal(McpError::protocol(
                    "the mcp endpoint answered off-schema JSON",
                ))
            })?
        };
        Ok((session_id, value))
    }

    /// Open a dual-era session: modern (`2026-07-28+`) servers negotiate via
    /// stateless `server/discover`; legacy Streamable HTTP servers fall back
    /// to `initialize` + `notifications/initialized`; `2024-11-05` servers fall
    /// back to the deprecated HTTP+SSE transport.
    pub async fn open_session(&self, client_name: &str) -> Result<Session, McpError> {
        if let Some(pin) = &self.pin
            && !is_modern_version(pin)
        {
            return self.open_legacy_streamable(client_name, pin).await;
        }
        let offer = self.pin.as_deref().unwrap_or_else(|| latest_revision());
        match self.try_modern_discover(client_name, offer).await? {
            DiscoverOutcome::Modern(session) => Ok(session),
            DiscoverOutcome::NegotiateLegacy(version) => {
                self.open_legacy_streamable(client_name, &version).await
            }
            DiscoverOutcome::RetryModern(version) => {
                match self.try_modern_discover(client_name, &version).await? {
                    DiscoverOutcome::Modern(session) => Ok(session),
                    DiscoverOutcome::NegotiateLegacy(v) => {
                        self.open_legacy_streamable(client_name, &v).await
                    }
                    DiscoverOutcome::RetryModern(v) => Err(McpError::protocol(format!(
                        "the mcp server rejected negotiated protocolVersion '{v}'"
                    ))),
                    DiscoverOutcome::LegacyStreamable => {
                        let fallback = self.pin.as_deref().unwrap_or("2025-11-25");
                        self.open_legacy_streamable(client_name, fallback).await
                    }
                    DiscoverOutcome::LegacySse => self.open_legacy(client_name).await,
                }
            }
            DiscoverOutcome::LegacyStreamable => {
                let fallback = self.pin.as_deref().unwrap_or("2025-11-25");
                self.open_legacy_streamable(client_name, fallback).await
            }
            DiscoverOutcome::LegacySse => self.open_legacy(client_name).await,
        }
    }

    async fn try_modern_discover(
        &self,
        client_name: &str,
        offer: &str,
    ) -> Result<DiscoverOutcome, McpError> {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": "tessera-discover",
            "method": "server/discover",
            "params": {
                "_meta": build_request_meta(offer, client_name, "0.1.0")
            }
        });
        let headers = vec![
            ("mcp-protocol-version".to_owned(), offer.to_owned()),
            ("mcp-method".to_owned(), "server/discover".to_owned()),
        ];
        match self.round_trip_raw(&body, None, &headers).await {
            Ok((_, value)) => {
                if let Some(error) = value.get("error") {
                    let code = error.get("code").and_then(serde_json::Value::as_i64);
                    let message = error
                        .get("message")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("unknown error");
                    if code == Some(-32001) || message.to_lowercase().contains("unauthorized") {
                        return Err(McpError::auth(
                            AuthStage::Discover,
                            format!("the mcp server/discover call was refused ({message})"),
                        ));
                    }
                    if code == Some(-32601) {
                        return Ok(DiscoverOutcome::LegacyStreamable);
                    }
                    if code == Some(UNSUPPORTED_PROTOCOL_VERSION) {
                        let supported = extract_supported_versions(error);
                        return self.select_negotiated_version(&supported, client_name, false);
                    }
                    if code == Some(HEADER_MISMATCH)
                        || code == Some(MISSING_REQUIRED_CLIENT_CAPABILITY)
                    {
                        return Err(McpError::protocol(format!(
                            "the mcp server/discover call failed ({message})"
                        )));
                    }
                    return Ok(DiscoverOutcome::LegacyStreamable);
                }
                let Some(supported) = value
                    .get("result")
                    .and_then(|r| r.get("supportedVersions"))
                    .and_then(serde_json::Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(serde_json::Value::as_str)
                            .map(str::to_owned)
                            .collect::<Vec<_>>()
                    })
                    .filter(|arr| !arr.is_empty())
                else {
                    return Ok(DiscoverOutcome::LegacyStreamable);
                };
                if let Some(result_type) = value
                    .get("result")
                    .and_then(|r| r.get("resultType"))
                    .and_then(serde_json::Value::as_str)
                    && result_type != "complete"
                {
                    return Err(McpError::protocol(format!(
                        "the mcp server/discover returned unsupported resultType '{result_type}'"
                    )));
                }
                self.select_negotiated_version(&supported, client_name, true)
            }
            Err(RoundTripErr::Fatal(McpError::StreamableUnavailable(_))) => {
                Ok(DiscoverOutcome::LegacySse)
            }
            Err(RoundTripErr::Fatal(other)) => Err(other),
            Err(RoundTripErr::Modern(ModernRejection::UnsupportedProtocolVersion {
                supported,
                ..
            })) => self.select_negotiated_version(&supported, client_name, false),
            Err(RoundTripErr::Modern(ModernRejection::ModernProtocolError(message))) => Err(
                McpError::protocol(format!("the mcp server/discover call failed ({message})")),
            ),
            Err(RoundTripErr::Modern(
                ModernRejection::MethodNotFound(_) | ModernRejection::LegacyFallback(_),
            )) => Ok(DiscoverOutcome::LegacyStreamable),
        }
    }

    fn select_negotiated_version(
        &self,
        supported: &[String],
        client_name: &str,
        from_ok_discover: bool,
    ) -> Result<DiscoverOutcome, McpError> {
        if let Some(pin) = &self.pin {
            if supported.iter().any(|v| v == pin) {
                return Ok(if is_modern_version(pin) {
                    if from_ok_discover {
                        DiscoverOutcome::Modern(Session {
                            id: None,
                            revision: pin.clone(),
                            era: ProtocolEra::Modern(LATEST_MCP_VERSION),
                            client_name: client_name.to_owned(),
                        })
                    } else {
                        DiscoverOutcome::RetryModern(pin.clone())
                    }
                } else {
                    DiscoverOutcome::NegotiateLegacy(pin.clone())
                });
            }
            let advertised = supported.first().map(String::as_str).unwrap_or("(none)");
            return Err(McpError::protocol(format!(
                "the mcp server answered protocolVersion '{advertised}' but the registry pins '{pin}'"
            )));
        }
        let Some(&chosen) = SUPPORTED_REVISIONS
            .iter()
            .find(|&&rev| supported.iter().any(|s| s == rev))
        else {
            let advertised = supported.first().map(String::as_str).unwrap_or("(none)");
            return Err(McpError::protocol(format!(
                "the mcp server answered unsupported protocolVersion '{advertised}'"
            )));
        };
        if is_modern_version(chosen) {
            if from_ok_discover {
                Ok(DiscoverOutcome::Modern(Session {
                    id: None,
                    revision: chosen.to_owned(),
                    era: ProtocolEra::Modern(chosen),
                    client_name: client_name.to_owned(),
                }))
            } else {
                Ok(DiscoverOutcome::RetryModern(chosen.to_owned()))
            }
        } else {
            Ok(DiscoverOutcome::NegotiateLegacy(chosen.to_owned()))
        }
    }

    async fn open_legacy_streamable(
        &self,
        client_name: &str,
        offer: &str,
    ) -> Result<Session, McpError> {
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
        let static_rev = SUPPORTED_REVISIONS
            .iter()
            .copied()
            .find(|&r| r == revision)
            .unwrap_or("2025-11-25");
        let session = Session {
            id: session_id,
            revision,
            era: ProtocolEra::Legacy(static_rev),
            client_name: client_name.to_owned(),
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
        if session.era.is_modern() {
            return;
        }
        let Some(id) = &session.id else { return };
        check_url(&self.url, &self.policy, self.actor_server)
            .await
            .ok();
        let _ = self
            .apply_auth(self.http.delete(&self.url).header("mcp-session-id", id))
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
        let static_rev = SUPPORTED_REVISIONS
            .iter()
            .copied()
            .find(|&r| r == revision)
            .unwrap_or("2025-03-26");
        Ok(Session {
            id: None,
            revision,
            era: ProtocolEra::Legacy(static_rev),
            client_name: client_name.to_owned(),
        })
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
    ) -> Result<(Vec<ListedTool>, ListToolsCacheHint), McpError> {
        let mut params = serde_json::json!({});
        let mut headers = Vec::new();
        if session.era.is_modern() {
            params["_meta"] = build_request_meta(&session.revision, &session.client_name, "0.1.0");
            headers.push(("mcp-method".to_owned(), "tools/list".to_owned()));
        }
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": "tessera-list",
            "method": "tools/list",
            "params": params
        });
        let (_, value) = self
            .round_trip_with_headers(&body, Some(session), &headers)
            .await?;
        let result = rpc_result(&value, "tools/list")?;
        if let Some(result_type) = result.get("resultType").and_then(serde_json::Value::as_str)
            && result_type != "complete"
        {
            return Err(McpError::protocol(format!(
                "the mcp tools/list answer returned unsupported resultType '{result_type}'"
            )));
        }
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
            let input_schema = tool
                .get("inputSchema")
                .cloned()
                .unwrap_or_else(|| serde_json::json!({"type": "object"}));
            if let Err(reason) = extract_x_mcp_headers(&input_schema) {
                log::warn!(
                    warning = "mcp-tool-invalid-x-mcp-header",
                    tool = name,
                    reason = reason.as_str();
                    "excluding mcp tool definition with invalid x-mcp-header annotation"
                );
                continue;
            }
            tools.push(ListedTool {
                name: name.to_owned(),
                description: tool
                    .get("description")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                input_schema,
            });
        }
        // Servers may hint a catalog lifetime and cache scope; the operator
        // override and private/0 rules apply at the registry layer.
        let ttl_ms = result
            .get("ttlMs")
            .and_then(serde_json::Value::as_u64)
            .or_else(|| {
                result
                    .get("_meta")
                    .and_then(|meta| meta.get("cacheTtlMs"))
                    .and_then(serde_json::Value::as_u64)
            });
        let cache_scope = result
            .get("cacheScope")
            .and_then(serde_json::Value::as_str)
            .and_then(CacheScope::from_str_opt);
        Ok((
            tools,
            ListToolsCacheHint {
                ttl_ms,
                cache_scope,
            },
        ))
    }

    pub async fn call_tool(
        &self,
        session: &Session,
        name: &str,
        arguments: &serde_json::Value,
    ) -> Result<CallResult, McpError> {
        self.call_tool_with_schema(session, name, arguments, None)
            .await
    }

    pub async fn call_tool_with_schema(
        &self,
        session: &Session,
        name: &str,
        arguments: &serde_json::Value,
        input_schema: Option<&serde_json::Value>,
    ) -> Result<CallResult, McpError> {
        let mut params = serde_json::json!({"name": name, "arguments": arguments});
        let mut headers = Vec::new();
        if session.era.is_modern() {
            params["_meta"] = build_request_meta(&session.revision, &session.client_name, "0.1.0");
            headers.push(("mcp-method".to_owned(), "tools/call".to_owned()));
            headers.push(("mcp-name".to_owned(), encode_header_value(name)));
            if let Some(schema) = input_schema
                && let Ok(rules) = extract_x_mcp_headers(schema)
            {
                headers.extend(extract_param_headers(&rules, arguments));
            }
        }
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": "tessera-call",
            "method": "tools/call",
            "params": params
        });
        let (_, value) = self
            .round_trip_with_headers(&body, Some(session), &headers)
            .await?;
        let result = rpc_result(&value, "tools/call")?;
        if let Some(result_type) = result.get("resultType").and_then(serde_json::Value::as_str) {
            if result_type == "input_required" {
                return Err(McpError::protocol(
                    "the mcp server returned resultType 'input_required' (multi round-trip input is not supported)",
                ));
            }
            if result_type != "complete" {
                return Err(McpError::protocol(format!(
                    "the mcp tools/call answer returned unsupported resultType '{result_type}'"
                )));
            }
        }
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

/// One open session: optional session id (legacy), negotiated revision, and era.
#[derive(Clone, Debug)]
pub struct Session {
    pub id: Option<String>,
    pub revision: String,
    pub era: ProtocolEra,
    client_name: String,
}

enum DiscoverOutcome {
    Modern(Session),
    RetryModern(String),
    NegotiateLegacy(String),
    LegacyStreamable,
    LegacySse,
}

enum RoundTripErr {
    Fatal(McpError),
    Modern(ModernRejection),
}

enum ModernRejection {
    UnsupportedProtocolVersion {
        supported: Vec<String>,
        requested: String,
    },
    MethodNotFound(String),
    ModernProtocolError(String),
    LegacyFallback(String),
}

fn extract_supported_versions(error: &serde_json::Value) -> Vec<String> {
    error
        .get("data")
        .and_then(|d| d.get("supported"))
        .and_then(serde_json::Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(serde_json::Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn parse_modern_rejection(status: u16, text: &str) -> Option<ModernRejection> {
    let parsed = serde_json::from_str::<serde_json::Value>(text).ok()?;
    let error = parsed.get("error")?;
    let code = error.get("code").and_then(serde_json::Value::as_i64)?;
    let message = error
        .get("message")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("unknown error")
        .to_owned();
    if status == 404 && code == -32601 {
        return Some(ModernRejection::MethodNotFound(message));
    }
    if status == 400 {
        return match code {
            UNSUPPORTED_PROTOCOL_VERSION => {
                let supported = extract_supported_versions(error);
                let requested = error
                    .get("data")
                    .and_then(|d| d.get("requested"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("")
                    .to_owned();
                Some(ModernRejection::UnsupportedProtocolVersion {
                    supported,
                    requested,
                })
            }
            HEADER_MISMATCH | MISSING_REQUIRED_CLIENT_CAPABILITY => {
                Some(ModernRejection::ModernProtocolError(message))
            }
            _ => None,
        };
    }
    None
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
