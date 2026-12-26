//! The MCP registry: resolution, the per-push filter chain, and call
//! execution. Registry servers refresh through the Redis catalog (live
//! `tools/list` only on a miss); inline servers resolve per push and never
//! touch the catalog's registry keys. Every failure degrades its server to
//! unbound tools with a WARN — generation proceeds MCP-free rather than
//! dying of auth, egress, or reachability.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use redis::aio::ConnectionManager;
use sha2::{Digest, Sha256};

use super::catalog::{Catalog, CatalogKeyContext, key_digest};
use super::client::{ListToolsCacheHint, ListedTool, McpClient, McpError, scrub};
use super::egress::{EgressPolicy, check_url};
use super::oauth::{AuthServer, ResolvedAuth, TokenCache, TokenCacheKey, bearer_for};
use super::{
    AuthMethod, McpConfig, McpServerEntry, McpToolTimeoutPolicy, McpToolTimeoutSource,
    RESERVED_TOOL_NAMES, resolve_mcp_tool_timeout_policy,
};
use tessera_core::envelope::Envelope;
use tessera_core::tools::{
    ResultSummarizer, ToolCall, ToolExecutor, ToolOutcome, ToolShrinkTelemetry, ToolSpec,
};
/// Reads operator env vars (credential names resolve here, values never log).
pub type EnvReader = Arc<dyn Fn(&str) -> Option<String> + Send + Sync>;

/// One server ready to serve calls: static headers resolved, credential
/// names dereferenced, catalog or live tools attached.
#[derive(Clone, Debug)]
pub struct ResolvedServer {
    pub id: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub bearer: Option<String>,
    pub auth: Option<ResolvedAuth>,
    pub auth_unset_reason: Option<String>,
    pub actor: bool,
    pub pin: Option<String>,
    pub allowlist: Option<HashSet<String>>,
    pub tools: Vec<ListedTool>,
    /// Per-tool shrink rules from the registry entry, in registry order.
    pub tool_shrink: Vec<(String, super::McpToolShrinkPolicy)>,
    /// The server-wide shrink rule for tools without a per-tool rule.
    pub shrink_default: Option<super::McpToolShrinkPolicy>,
    /// Per-tool timeout overrides from the registry entry, in registry order.
    pub tool_timeouts_ms: Vec<(String, u64)>,
    /// Server-wide timeout override when no per-tool rule names the tool.
    pub timeout_default_ms: Option<u64>,
}

impl ResolvedServer {
    /// Every secret value this server may leak: static bearer credentials
    /// plus live OAuth tokens. Scrubbed from logs, observations, and the
    /// catalog gate.
    pub fn secrets(&self) -> Vec<String> {
        let mut secrets = Vec::new();
        for (name, value) in &self.headers {
            if name.eq_ignore_ascii_case("authorization") {
                secrets.push(value.clone());
                if let Some(bare) = value
                    .strip_prefix("Bearer ")
                    .or_else(|| value.strip_prefix("bearer "))
                {
                    secrets.push(bare.to_owned());
                }
            }
        }
        if let Some(bearer) = &self.bearer {
            secrets.push(bearer.clone());
        }
        secrets
    }

    pub fn egress_policy(&self, config: &McpConfig) -> EgressPolicy {
        EgressPolicy {
            allowlist: config
                .domain_allowlist
                .iter()
                .map(|host| host.to_lowercase())
                .collect(),
            allowlist_only: config.allowlist_only,
            skip_ssrf_for_actor: config.skip_ssrf_check_for_actor,
        }
    }
}

/// One bound tool: its definition plus the server context that executes it.
#[derive(Clone, Debug)]
pub struct BoundTool {
    pub server_id: String,
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub bearer: Option<String>,
    pub auth: Option<ResolvedAuth>,
    pub actor: bool,
    pub pin: Option<String>,
    pub tool_name: String,
    pub definition: ToolSpec,
    pub secrets: Vec<String>,
    pub timeout: std::time::Duration,
    pub timeout_source: McpToolTimeoutSource,
    /// The resolved shrink rule for this tool: the per-tool rule, the
    /// server default, or the blanket refusal at the fallback cap.
    pub shrink: super::McpToolShrinkPolicy,
    /// The envelope's actor assertion, when this actor-enabled server
    /// carries the push on behalf of the caller.
    pub actor_assertion: Option<String>,
    /// The verified `user_id` (`sub`) used when minting a delegated OAuth
    /// token for this tool's server.
    pub delegated_subject: Option<String>,
    /// The verified `agent_id` (workspace bot ID) used when minting a
    /// delegated OAuth token for this tool's server.
    pub delegated_agent_id: Option<String>,
}

/// The per-push binding the generation loop executes through.
#[derive(Clone, Debug, Default)]
pub struct BoundTools {
    pub tools: Vec<BoundTool>,
}

impl BoundTools {
    pub fn definitions(&self) -> Vec<ToolSpec> {
        self.tools.iter().map(|t| t.definition.clone()).collect()
    }

    pub fn find(&self, name: &str) -> Option<&BoundTool> {
        self.tools.iter().find(|t| t.tool_name == name)
    }
}

/// A per-push inline server request, already validated by the envelope
/// schema (operator-only keys rejected at the door).
#[derive(Clone, Debug)]
pub struct InlineServer {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub protocol_version: Option<String>,
}

/// One shared live discovery, joinable by every concurrent push that
/// misses the catalog on the same key. Errors share too; the entry is
/// evicted when the flight completes so later pushes re-read the catalog.
type SharedDiscovery = Arc<Result<Vec<ListedTool>, Arc<McpError>>>;

/// What a probe reports, mirroring the source `McpServerProbeResult`:
/// the negotiated revision and tool names on success, a machine reason
/// plus detail on failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpProbe {
    pub server_id: String,
    pub url: String,
    pub ok: bool,
    pub revision: Option<String>,
    pub tools: Vec<String>,
    pub reason: Option<ProbeReason>,
    pub detail: Option<String>,
}

/// Why a probe failed: the actor assertion the call omitted, the egress
/// gate, the OAuth exchange, or anything else (unreachable, protocol,
/// timeout — the detail names it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProbeReason {
    ActorMissing,
    EgressRefused,
    AuthFailed,
    Unreachable,
}

impl ProbeReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ActorMissing => "actor-missing",
            Self::EgressRefused => "egress-refused",
            Self::AuthFailed => "auth-failed",
            Self::Unreachable => "unreachable",
        }
    }

    fn from_error(error: &McpError) -> Self {
        match error {
            McpError::Egress(_) => Self::EgressRefused,
            McpError::Auth { .. } => Self::AuthFailed,
            _ => Self::Unreachable,
        }
    }
}

/// Cloneable handle over the registry: config, Redis catalog, token cache,
/// and the env reader. Built once in the daemon, refreshed per push.
/// Clones share the in-process discovery flights.
#[derive(Clone)]
pub struct McpHandle {
    config: McpConfig,
    catalog: Option<Catalog>,
    tokens: TokenCache,
    getenv: EnvReader,
    inflight: Arc<std::sync::Mutex<HashMap<String, Arc<tokio::sync::OnceCell<SharedDiscovery>>>>>,
    summarizer: Option<Arc<dyn ResultSummarizer>>,
}

impl McpHandle {
    pub fn new(config: McpConfig, redis: ConnectionManager, prefix: String) -> Self {
        Self::with_env(
            config,
            redis,
            prefix,
            Arc::new(|name| std::env::var(name).ok()),
        )
    }

    pub fn with_env(
        config: McpConfig,
        redis: ConnectionManager,
        prefix: String,
        getenv: EnvReader,
    ) -> Self {
        let fixed_ttl_ms = config.tool_cache_ttl_ms;
        let catalog = config
            .tool_catalog_cache_enabled
            .then(|| Catalog::new(redis, prefix, fixed_ttl_ms));
        Self {
            config,
            catalog,
            tokens: TokenCache::new(),
            getenv,
            inflight: Arc::new(std::sync::Mutex::new(HashMap::new())),
            summarizer: None,
        }
    }

    /// Attach the bounded auxiliary-model summarizer the `summary` shrink
    /// policy asks through; without one those results ride the cut
    /// fallback instead.
    pub fn with_summarizer(mut self, summarizer: impl ResultSummarizer + 'static) -> Self {
        self.summarizer = Some(Arc::new(summarizer));
        self
    }

    pub fn config(&self) -> &McpConfig {
        &self.config
    }

    fn policy(&self) -> EgressPolicy {
        EgressPolicy {
            allowlist: self
                .config
                .domain_allowlist
                .iter()
                .map(|host| host.to_lowercase())
                .collect(),
            allowlist_only: self.config.allowlist_only,
            skip_ssrf_for_actor: self.config.skip_ssrf_check_for_actor,
        }
    }

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    /// Resolve one registry entry's static shape: token envs, OAuth shape,
    /// allowlist. Unset credential envs WARN here and connect without OAuth.
    fn resolve_static(&self, entry: &McpServerEntry) -> StaticServer {
        let mut headers = entry.headers.clone();
        let mut bearer = None;
        if let Some(name) = &entry.token_env {
            match (self.getenv)(name) {
                Some(token) if !token.is_empty() => {
                    headers.retain(|(n, _)| !n.eq_ignore_ascii_case("authorization"));
                    bearer = Some(token);
                }
                _ => log::warn!(
                    warning = "mcp-tokenenv-unset",
                    server_id = entry.id;
                    "mcp server tokenEnv names an unset environment variable — connecting without it (the value never logs)"
                ),
            }
        }
        let mut auth = None;
        let mut auth_unset_reason = None;
        if let Some(spec) = &entry.auth {
            match ResolvedAuth::resolve(spec, self.getenv.as_ref()) {
                Some(resolved) if resolved.secret.is_some() || resolved.assertion_key.is_some() => {
                    auth = Some(resolved)
                }
                Some(_) => {
                    auth_unset_reason = Some(format!(
                        "mcp server '{}' auth secretEnv names an unset environment variable — connecting without OAuth (the value never logs)",
                        entry.id
                    ));
                }
                None => {
                    auth_unset_reason = Some(format!(
                        "mcp server '{}' auth names an unset credential variable — connecting without OAuth (the value never logs)",
                        entry.id
                    ));
                }
            }
        }
        StaticServer {
            id: entry.id.clone(),
            url: entry.url.clone(),
            headers,
            bearer,
            auth,
            auth_unset_reason,
            actor: entry.actor,
            pin: entry.protocol_version.clone(),
            allowlist: entry.tools.clone().map(|names| names.into_iter().collect()),
            tool_shrink: entry.tool_shrink.clone(),
            shrink_default: entry.shrink_default,
            tool_timeouts_ms: entry.tool_timeouts_ms.clone(),
            timeout_default_ms: entry.timeout_default_ms,
        }
    }

    /// Refresh every registry server: catalog hit wins, else a fresh live
    /// discovery that republishes the catalog. Actor-enabled servers
    /// discover with the push's assertion as their bearer credential;
    /// caller-token-only servers (actor, no static credential) skip with a
    /// WARN when the push carries no assertion. Failures WARN and skip the
    /// server — the push proceeds without its tools.
    pub async fn refresh(&self, assertion: Option<&str>) -> Vec<ResolvedServer> {
        self.refresh_with_identity(assertion, None, None).await
    }

    pub async fn refresh_with_subject(
        &self,
        assertion: Option<&str>,
        subject: Option<&str>,
    ) -> Vec<ResolvedServer> {
        self.refresh_with_identity(assertion, subject, None).await
    }

    pub async fn refresh_with_identity(
        &self,
        assertion: Option<&str>,
        subject: Option<&str>,
        agent_id: Option<&str>,
    ) -> Vec<ResolvedServer> {
        let mut out = Vec::new();
        for entry in &self.config.servers {
            let server = self.resolve_static(entry);
            if server.caller_token_only() && assertion.is_none() {
                log::warn!(
                    warning = "mcp-actor-server-skipped",
                    server_id = server.id;
                    "caller-token-only mcp server skipped — the push carries no actor assertion, so its tools cannot be discovered"
                );
                continue;
            }
            if server
                .auth
                .as_ref()
                .is_some_and(|auth| auth.delegate_subject)
                && (subject.is_none() || agent_id.is_none())
            {
                log::warn!(
                    warning = "mcp-delegated-server-skipped",
                    server_id = server.id;
                    "delegated mcp server skipped — push lacks verified user_id or agent_id"
                );
                continue;
            }
            match self.discover(&server, assertion, subject, agent_id).await {
                Ok(tools) => out.push(server.with_tools(tools)),
                Err(err) => {
                    warn_server_unreachable(&server, &err);
                }
            }
        }
        out
    }

    async fn discover(
        &self,
        server: &StaticServer,
        assertion: Option<&str>,
        subject: Option<&str>,
        agent_id: Option<&str>,
    ) -> Result<Vec<ListedTool>, Arc<McpError>> {
        let now_ms = Self::now_ms();
        let ctx = self.catalog_context(server);
        if let Some(catalog) = &self.catalog
            && let Some(entry) = catalog.get(&ctx, now_ms).await
        {
            return Ok(entry.tools);
        }
        let key = key_digest(&ctx);
        let flight = {
            let mut flights = self
                .inflight
                .lock()
                .expect("inflight map is never poisoned");
            flights
                .entry(key.clone())
                .or_insert_with(|| Arc::new(tokio::sync::OnceCell::new()))
                .clone()
        };
        let shared = flight
            .get_or_init(|| async {
                Arc::new(
                    self.discover_live(&ctx, server, assertion, subject, agent_id)
                        .await
                        .map_err(Arc::new),
                )
            })
            .await
            .clone();
        {
            let mut flights = self
                .inflight
                .lock()
                .expect("inflight map is never poisoned");
            if flights
                .get(&key)
                .is_some_and(|live| Arc::ptr_eq(live, &flight))
            {
                flights.remove(&key);
            }
        }
        match &*shared {
            Ok(tools) => Ok(tools.clone()),
            Err(error) => Err(error.clone()),
        }
    }

    async fn discover_live(
        &self,
        ctx: &CatalogKeyContext<'_>,
        server: &StaticServer,
        assertion: Option<&str>,
        subject: Option<&str>,
        agent_id: Option<&str>,
    ) -> Result<Vec<ListedTool>, McpError> {
        let live_assertion = if server.actor { assertion } else { None };
        let (tools, cache_hint) = self
            .list_live(server, live_assertion, subject, agent_id)
            .await?;
        let (tools, dropped) = cap_server_tools(
            tools,
            self.config.tools_max_per_server,
            server.allowlist.as_ref(),
        );
        if !dropped.is_empty() {
            let order = if server.allowlist.is_some() {
                "its allowlisted tools first, then the rest in tools/list order"
            } else {
                "first-N in tools/list order"
            };
            log::warn!(
                warning = "mcp-tools-trimmed-server",
                server_id = server.id,
                kept = self.config.tools_max_per_server,
                dropped = dropped.join(", ");
                "mcp per-server tool cap trims the server to {order}"
            );
        }
        if let Some(catalog) = &self.catalog
            && cache_hint.is_cacheable()
        {
            let secrets = server.secrets();
            catalog
                .put_with_ttl(ctx, &tools, Self::now_ms(), &secrets, cache_hint.ttl_ms)
                .await;
        }
        Ok(tools)
    }

    /// The catalog key for one static server: the full resolution context
    /// (url, protocol versions, actor flag, headers, auth identity, egress
    /// flags, limits). Actor servers drop the per-push assertion surface —
    /// the authorization header and the auth identity — so one entry serves
    /// every caller.
    fn catalog_context<'a>(&'a self, server: &'a StaticServer) -> CatalogKeyContext<'a> {
        CatalogKeyContext {
            url: &server.url,
            protocol_version: server.pin.as_deref(),
            actor: server.actor,
            headers: &server.headers,
            auth_identity: if server.actor {
                None
            } else {
                server.auth.as_ref().map(auth_identity_of)
            },
            trusted_hosts_only: self.config.allowlist_only,
            trusted_hosts: &self.config.domain_allowlist,
            skip_ssrf_check_for_actor: self.config.skip_ssrf_check_for_actor,
            tools_max_per_server: self.config.tools_max_per_server,
            tool_definition_max_bytes: self.config.tool_definition_max_bytes,
            allowlist: server.allowlist.as_ref().map(|names| {
                let mut sorted: Vec<String> = names.iter().cloned().collect();
                sorted.sort();
                sorted
            }),
        }
    }

    /// Open one fresh session and run `tools/list` through it.
    async fn list_live(
        &self,
        server: &StaticServer,
        actor_assertion: Option<&str>,
        subject: Option<&str>,
        agent_id: Option<&str>,
    ) -> Result<(Vec<ListedTool>, ListToolsCacheHint), McpError> {
        let discovery_timeout = resolve_mcp_tool_timeout_policy(
            self.config.tool_timeout_ms,
            &server.tool_timeouts_ms,
            server.timeout_default_ms,
            None,
        );
        let client = self
            .client_for(
                server,
                actor_assertion,
                subject,
                agent_id,
                discovery_timeout,
            )
            .await?;
        let session = client.open_session("tessera").await?;
        let result = client.list_tools(&session).await;
        client.close_session(&session).await;
        result
    }

    /// Resolve one inline server for this push: egress, fresh session,
    /// live `tools/list`. No catalog, no auth provider, no token env.
    pub async fn resolve_inline(&self, inline: &InlineServer) -> Option<ResolvedServer> {
        let server = StaticServer {
            id: inline.url.clone(),
            url: inline.url.clone(),
            headers: inline.headers.clone(),
            bearer: None,
            auth: None,
            auth_unset_reason: None,
            actor: false,
            pin: inline.protocol_version.clone(),
            allowlist: None,
            tool_shrink: Vec::new(),
            shrink_default: None,
            tool_timeouts_ms: Vec::new(),
            timeout_default_ms: None,
        };
        match self.list_live(&server, None, None, None).await {
            Ok((tools, _)) => Some(server.with_tools(tools)),
            Err(err) => {
                warn_server_unreachable(&server, &err);
                None
            }
        }
    }

    /// Build one attempt's client: gate, bearer (static, actor assertion,
    /// or OAuth), and the fresh-connection constructor.
    async fn client_for(
        &self,
        server: &StaticServer,
        actor_assertion: Option<&str>,
        subject: Option<&str>,
        agent_id: Option<&str>,
        timeout_policy: McpToolTimeoutPolicy,
    ) -> Result<McpClient, McpError> {
        let timeout = std::time::Duration::from_millis(timeout_policy.timeout_ms);
        check_url(&server.url, &self.policy(), server.actor)
            .await
            .map_err(McpError::Egress)?;
        if let Some(reason) = &server.auth_unset_reason {
            log::warn!(
                warning = "mcp-auth-degraded",
                server_id = server.id;
                "{reason}"
            );
        }
        let mut bearer = server.bearer.clone();
        if let Some(assertion) = actor_assertion {
            bearer = Some(assertion.to_owned());
        } else if bearer.is_none()
            && let Some(auth) = &server.auth
        {
            let http = oauth_http_client(timeout)?;
            let url = server.url.clone();
            let policy = self.policy();
            let probe = || http.post(url.clone());
            bearer = bearer_for(
                &http,
                &policy,
                AuthServer {
                    id: &server.id,
                    url: &server.url,
                    auth,
                    subject,
                    agent_id,
                    actor_server: server.actor,
                },
                &self.tokens,
                timeout,
                &probe,
            )
            .await?;
        }
        McpClient::new(
            server.url.clone(),
            server.headers.clone(),
            bearer,
            self.policy(),
            server.actor,
            server.pin.clone(),
            timeout,
        )
        .map(|client| client.with_timeout_source(timeout_policy.source))
    }

    /// Probe one registered server without touching the catalog: open a
    /// session, list its tools, close. The negotiated revision and tool
    /// names ride back on success; a machine reason plus the model's
    /// wording on failure. Unknown ids probe as unreachable.
    pub async fn probe_server(&self, server_id: &str, assertion: Option<&str>) -> McpProbe {
        let Some(entry) = self
            .config
            .servers
            .iter()
            .find(|entry| entry.id == server_id)
        else {
            return McpProbe {
                server_id: server_id.to_owned(),
                url: String::new(),
                ok: false,
                revision: None,
                tools: Vec::new(),
                reason: Some(ProbeReason::Unreachable),
                detail: Some(format!("unknown mcp server '{server_id}'")),
            };
        };
        let server = self.resolve_static(entry);
        self.probe_static(&server, assertion).await
    }

    /// Probe every registered server, in registry order.
    pub async fn probe_all(&self, assertion: Option<&str>) -> Vec<McpProbe> {
        let mut out = Vec::with_capacity(self.config.servers.len());
        for entry in &self.config.servers {
            out.push(
                self.probe_static(&self.resolve_static(entry), assertion)
                    .await,
            );
        }
        out
    }

    /// Probe an inline server: the envelope's ephemeral endpoint, without
    /// catalog or registry credentials.
    pub async fn probe_inline(&self, inline: &InlineServer, assertion: Option<&str>) -> McpProbe {
        let server = StaticServer {
            id: inline.url.clone(),
            url: inline.url.clone(),
            headers: inline.headers.clone(),
            bearer: None,
            auth: None,
            auth_unset_reason: None,
            actor: false,
            pin: inline.protocol_version.clone(),
            allowlist: None,
            tool_shrink: Vec::new(),
            shrink_default: None,
            tool_timeouts_ms: Vec::new(),
            timeout_default_ms: None,
        };
        self.probe_static(&server, assertion).await
    }

    async fn probe_static(&self, server: &StaticServer, assertion: Option<&str>) -> McpProbe {
        let failed = |reason: ProbeReason, detail: String| McpProbe {
            server_id: server.id.clone(),
            url: server.url.clone(),
            ok: false,
            revision: None,
            tools: Vec::new(),
            reason: Some(reason),
            detail: Some(detail),
        };
        if server.caller_token_only() && assertion.is_none() {
            return failed(
                ProbeReason::ActorMissing,
                "actor-only mcp server requires an actor assertion".into(),
            );
        }
        let discovery_timeout = resolve_mcp_tool_timeout_policy(
            self.config.tool_timeout_ms,
            &server.tool_timeouts_ms,
            server.timeout_default_ms,
            None,
        );
        let outcome = async {
            let client = self
                .client_for(server, assertion, None, None, discovery_timeout)
                .await?;
            let session = client.open_session("tessera-probe").await?;
            let result = client.list_tools(&session).await;
            client.close_session(&session).await;
            result.map(|(tools, _)| (session.revision, tools))
        }
        .await;
        match outcome {
            Ok((revision, tools)) => McpProbe {
                server_id: server.id.clone(),
                url: server.url.clone(),
                ok: true,
                revision: Some(revision),
                tools: tools.iter().map(|tool| tool.name.clone()).collect(),
                reason: None,
                detail: None,
            },
            Err(error) => failed(ProbeReason::from_error(&error), error.wording()),
        }
    }

    /// The per-push filter chain: inline servers (unless the kill-switch is
    /// off), registry refresh, id/tool allowlists, reserved and duplicate
    /// names, per-server and per-push caps. Returns the bound tools plus
    /// the resolved registry snapshot for late binding.
    pub async fn bind_for(&self, envelope: &Envelope) -> BoundTools {
        let mcp = envelope.json().get("mcp").cloned();
        let mut inline_servers = Vec::new();
        let mut wanted: Option<HashSet<String>> = None;
        let mut inline_specs: Vec<InlineServer> = Vec::new();
        if let Some(mcp) = mcp {
            if let Some(entries) = mcp.get("servers").and_then(|s| s.as_array()) {
                for entry in entries {
                    if let Some(id) = entry.as_str() {
                        let _ = id;
                    } else if let Some(map) = entry.as_object() {
                        if !self.config.envelope_servers {
                            log::warn!(
                                warning = "mcp-inline-filtered",
                                url = map.get("url").and_then(|u| u.as_str()).unwrap_or("?");
                                "mcp inline server filtered — the operator's envelope-servers kill-switch is off"
                            );
                            continue;
                        }
                        if let Some(url) = map.get("url").and_then(|u| u.as_str()) {
                            let mut headers = Vec::new();
                            if let Some(raw) = map.get("headers").and_then(|h| h.as_object()) {
                                for (name, value) in raw {
                                    if let Some(text) = value.as_str() {
                                        headers.push((name.clone(), text.to_owned()));
                                    }
                                }
                            }
                            inline_specs.push(InlineServer {
                                url: url.to_owned(),
                                headers,
                                protocol_version: map
                                    .get("protocolVersion")
                                    .and_then(|v| v.as_str())
                                    .map(str::to_owned),
                            });
                        }
                    }
                }
            }
            if let Some(names) = mcp.get("tools").and_then(|t| t.as_array()) {
                wanted = Some(
                    names
                        .iter()
                        .filter_map(|n| n.as_str())
                        .map(str::to_owned)
                        .collect(),
                );
            }
        }
        for spec in inline_specs {
            if let Some(server) = self.resolve_inline(&spec).await {
                inline_servers.push(server);
            }
        }

        let actor_assertion = envelope.json().get("actor").and_then(|a| {
            a.get("assertion")
                .and_then(|s| s.as_str())
                .map(str::to_owned)
        });
        if let Some(assertion) = &actor_assertion
            && let Some(claims) = display_claims(assertion)
        {
            log::debug!(
                narrative = "mcp-actor",
                generation_id = envelope.generation_id(),
                user_id = envelope.user_id(),
                interface_id = envelope.interface_id(),
                sub = claims.sub,
                mind = claims.mind;
                "mcp push — the on-behalf actor rode the envelope (unverified display decode: sub + mind, never verified here)"
            );
        }
        let mut registry = self
            .refresh_with_identity(
                actor_assertion.as_deref(),
                Some(envelope.user_id()),
                envelope.agent_id(),
            )
            .await;
        registry.sort_by(|a, b| a.id.cmp(&b.id));
        let configured: HashSet<&str> = self.config.servers.iter().map(|s| s.id.as_str()).collect();

        // Unknown ids in the push filter with a WARN; no id list binds all.
        let mut requested_ids: Option<HashSet<String>> = None;
        if let Some(mcp) = envelope.json().get("mcp")
            && let Some(entries) = mcp.get("servers").and_then(|s| s.as_array())
        {
            let ids: HashSet<String> = entries
                .iter()
                .filter_map(|e| e.as_str())
                .map(str::to_owned)
                .collect();
            if entries.iter().any(|e| e.as_str().is_some()) {
                for id in &ids {
                    if !configured.contains(id.as_str()) {
                        log::warn!(
                            warning = "mcp-unknown-server",
                            server_id = id;
                            "mcp server id not in the registry — filtered from the push"
                        );
                    }
                }
                requested_ids = Some(ids);
            }
        }
        if let Some(wanted) = &wanted {
            let offered: HashSet<&str> = registry
                .iter()
                .chain(inline_servers.iter())
                .flat_map(|s| s.tools.iter().map(|t| t.name.as_str()))
                .collect();
            for name in wanted {
                if !offered.contains(name.as_str()) {
                    log::warn!(
                        warning = "mcp-unknown-tool",
                        tool = name;
                        "mcp tool name no bound server offers — filtered from the push"
                    );
                }
            }
        }

        let mut bound = BoundTools::default();
        let mut kept_by: HashMap<String, String> = HashMap::new();
        let mut ordered: Vec<&ResolvedServer> = Vec::new();
        for server in registry
            .iter()
            .filter(|s| requested_ids.as_ref().is_none_or(|ids| ids.contains(&s.id)))
        {
            ordered.push(server);
        }
        ordered.extend(inline_servers.iter());
        for server in ordered {
            let mut tools: Vec<&ListedTool> = match &server.allowlist {
                None => server.tools.iter().collect(),
                Some(allow) => {
                    let (mut preferred, rest): (Vec<_>, Vec<_>) = server
                        .tools
                        .iter()
                        .partition(|tool| allow.contains(&tool.name));
                    preferred.extend(rest);
                    preferred
                }
            };
            if tools.len() > self.config.tools_max_per_server {
                let dropped: Vec<String> = tools[self.config.tools_max_per_server..]
                    .iter()
                    .map(|t| t.name.clone())
                    .collect();
                let order = if server.allowlist.is_some() {
                    "its allowlisted tools first, then the rest in tools/list order"
                } else {
                    "first-N in tools/list order"
                };
                log::warn!(
                    warning = "mcp-tools-trimmed-server",
                    server_id = server.id,
                    kept = self.config.tools_max_per_server,
                    dropped = dropped.join(", ");
                    "mcp per-server tool cap trims the binding to {order}"
                );
                tools.truncate(self.config.tools_max_per_server);
            }
            if let Some(allow) = &server.allowlist {
                tools.retain(|t| allow.contains(&t.name));
            }
            if let Some(wanted) = &wanted {
                tools.retain(|t| wanted.contains(&t.name));
            }
            for tool in tools {
                if RESERVED_TOOL_NAMES.contains(&tool.name.as_str()) {
                    log::warn!(
                        warning = "mcp-reserved-tool-name",
                        tool = tool.name,
                        server_id = server.id;
                        "mcp tool omitted because Tessera owns its reserved name"
                    );
                    continue;
                }
                if let Some(earlier) = kept_by.get(&tool.name) {
                    log::warn!(
                        warning = "mcp-duplicate-tool-name",
                        tool = tool.name,
                        server_id = server.id,
                        kept_by = earlier;
                        "mcp tool name already bound by an earlier server — the earlier binding stands, this one filtered (a bare name dispatches to one executor)"
                    );
                    continue;
                }
                // Over-cap definitions never reach the model.
                let definition_bytes = serde_json::to_vec(&tool.input_schema)
                    .map(|b| b.len())
                    .unwrap_or(0)
                    + tool.description.len()
                    + tool.name.len();
                if definition_bytes > self.config.tool_definition_max_bytes {
                    log::warn!(
                        warning = "mcp-definition-over-cap",
                        tool = tool.name,
                        server_id = server.id,
                        cap = self.config.tool_definition_max_bytes;
                        "mcp tool definition exceeds the byte cap — filtered at registration, never reaching the model"
                    );
                    continue;
                }
                let assertion = if actor_assertion.is_some() && server.actor {
                    actor_assertion.clone()
                } else {
                    None
                };
                let timeout_policy = resolve_mcp_tool_timeout_policy(
                    self.config.tool_timeout_ms,
                    &server.tool_timeouts_ms,
                    server.timeout_default_ms,
                    Some(&tool.name),
                );
                kept_by.insert(tool.name.clone(), server.id.clone());
                bound.tools.push(BoundTool {
                    server_id: server.id.clone(),
                    url: server.url.clone(),
                    headers: server.headers.clone(),
                    bearer: server.bearer.clone(),
                    auth: server.auth.clone(),
                    actor: server.actor,
                    pin: server.pin.clone(),
                    tool_name: tool.name.clone(),
                    definition: ToolSpec {
                        name: tool.name.clone(),
                        description: tool.description.clone(),
                        parameters: tool.input_schema.clone(),
                    },
                    secrets: server.secrets(),
                    timeout: std::time::Duration::from_millis(timeout_policy.timeout_ms),
                    timeout_source: timeout_policy.source,
                    shrink: super::resolve_mcp_tool_shrink_policy(
                        self.config.tool_result_shrink_enabled,
                        self.config.tool_result_max_bytes as u64,
                        &server.tool_shrink,
                        server.shrink_default,
                        &tool.name,
                    ),
                    actor_assertion: assertion,
                    delegated_subject: if server
                        .auth
                        .as_ref()
                        .is_some_and(|auth| auth.delegate_subject)
                    {
                        Some(envelope.user_id().to_owned())
                    } else {
                        None
                    },
                    delegated_agent_id: if server
                        .auth
                        .as_ref()
                        .is_some_and(|auth| auth.delegate_subject)
                    {
                        envelope.agent_id().map(str::to_owned)
                    } else {
                        None
                    },
                });
            }
        }
        if bound.tools.len() > self.config.tools_max_bound {
            let dropped: Vec<String> = bound.tools[self.config.tools_max_bound..]
                .iter()
                .map(|t| t.definition.name.clone())
                .collect();
            log::warn!(
                warning = "mcp-tools-trimmed-bound",
                kept = self.config.tools_max_bound,
                dropped = dropped.join(", ");
                "mcp per-push bound-tool cap trims the binding to first-N in binding order"
            );
            bound.tools.truncate(self.config.tools_max_bound);
        }
        if bound.tools.is_empty() {
            log::warn!(
                warning = "mcp-soft-unbind";
                "mcp binding soft-unbound — nothing survived the filter chain, the push proceeds MCP-free"
            );
        }
        bound
    }

    /// Execute one bound call over a fresh connection and render the model
    /// observation: result JSON on success, an error observation naming the
    /// failure otherwise. Credentials are scrubbed before anything
    /// model-visible is built.
    pub async fn call(&self, bound: &BoundTool, arguments: &serde_json::Value) -> String {
        self.call_outcome(bound, arguments).await.text
    }

    /// [`Self::call`] with the failure flag attached: only error observations
    /// report `is_error`, never a tool's own payload shape.
    pub async fn call_outcome(
        &self,
        bound: &BoundTool,
        arguments: &serde_json::Value,
    ) -> ToolOutcome {
        let server = StaticServer {
            id: bound.server_id.clone(),
            url: bound.url.clone(),
            headers: bound.headers.clone(),
            bearer: bound.bearer.clone(),
            auth: bound.auth.clone(),
            auth_unset_reason: None,
            actor: bound.actor,
            pin: bound.pin.clone(),
            allowlist: None,
            tool_shrink: Vec::new(),
            shrink_default: None,
            tool_timeouts_ms: Vec::new(),
            timeout_default_ms: None,
        };
        let mut secrets = bound.secrets.clone();
        let mut minted_bearer = None;
        let outcome = self
            .call_live(&server, bound, arguments, &mut minted_bearer)
            .await;
        if let Some(token) = minted_bearer.take() {
            secrets.push(token);
        }
        // Refresh the cached bearer once after a call-stage auth failure,
        // then retry the call a single time.
        let retry = matches!(&outcome, Err(McpError::Auth { .. })) && bound.auth.is_some();
        let outcome = if retry {
            self.tokens
                .evict(&TokenCacheKey {
                    server_id: bound.server_id.clone(),
                    subject: bound.delegated_subject.clone(),
                    agent_id: bound.delegated_agent_id.clone(),
                })
                .await;
            let retried = self
                .call_live(&server, bound, arguments, &mut minted_bearer)
                .await;
            if let Some(token) = minted_bearer.take() {
                secrets.push(token);
            }
            retried
        } else {
            outcome
        };
        match outcome {
            Ok(result) => {
                let text = serde_json::to_string(&result.content).unwrap_or_default();
                let bytes = text.len() as u64;
                let policy = bound.shrink;
                if bytes > policy.max_bytes {
                    return self
                        .shrunk_outcome(bound, policy, &result, &text, bytes, &secrets)
                        .await;
                }
                if result.is_error {
                    let wording = scrub(&error_wording(&result.content), &secrets);
                    let mut outcome = ToolOutcome::error(wording);
                    outcome.result_count = result.content.len();
                    outcome.provider = Some(bound.server_id.clone());
                    return outcome;
                }
                let mut outcome = ToolOutcome::ok(text);
                outcome.result_count = result.content.len();
                outcome.provider = Some(bound.server_id.clone());
                outcome
            }
            Err(err) => {
                let failure = scrub(&err.wording(), &secrets);
                ToolOutcome::error(failure)
            }
        }
    }

    /// Shrink one over-cap MCP result per the bound policy: cut and
    /// markdown previews answer `ok`, a refused or error result answers an
    /// error observation naming the limit, and `summary` asks the
    /// summarizer (falling back to the cut preview without one). The report
    /// keeps the original content-item count and the server id, like the
    /// source `toolReport` dialect.
    async fn shrunk_outcome(
        &self,
        bound: &BoundTool,
        policy: super::McpToolShrinkPolicy,
        result: &super::client::CallResult,
        text: &str,
        bytes: u64,
        secrets: &[String],
    ) -> ToolOutcome {
        use super::{ShrinkDecision, ShrinkOutcome};
        let started_at = std::time::Instant::now();
        let decision = super::shrink_oversized_result(
            policy,
            result.is_error,
            &result.content,
            text,
            bytes,
            self.config.tool_result_max_bytes as u64,
            &|text| scrub(text, secrets),
        );
        match decision {
            ShrinkDecision::Refuse { error } => {
                log::warn!(
                    warning = "mcp-tool-result-refused",
                    server_id = bound.server_id,
                    tool = bound.tool_name,
                    bytes,
                    max_bytes = policy.max_bytes,
                    err = error;
                    "mcp tool result refused because it exceeded the size limit"
                );
                let mut outcome =
                    ToolOutcome::error(scrub(&format!("the mcp call failed: {error}"), secrets));
                outcome.provider = Some(bound.server_id.clone());
                outcome.shrink = Some(ToolShrinkTelemetry {
                    method: "refuse".into(),
                    outcome: "refused".into(),
                });
                outcome
            }
            ShrinkDecision::Preview { content, outcome } => Self::shrunk_preview(
                bound,
                result,
                content,
                started_at,
                policy.method,
                match outcome {
                    ShrinkOutcome::Shrunk => "shrunk",
                    ShrinkOutcome::FallbackCut => "fallback-cut",
                },
            ),
            ShrinkDecision::Summarize { source, fallback } => {
                let max_output_bytes = policy
                    .max_bytes
                    .saturating_sub(super::SUMMARY_MARKER.len() as u64);
                let summary = match &self.summarizer {
                    Some(summarizer) if max_output_bytes > 0 => {
                        summarizer
                            .summarize(&source, Some(max_output_bytes), None)
                            .await
                    }
                    _ => None,
                };
                match summary {
                    Some(summary) => {
                        let marked =
                            format!("{}{}", super::SUMMARY_MARKER, scrub(&summary, secrets));
                        if marked.len() as u64 <= policy.max_bytes {
                            return Self::shrunk_preview(
                                bound,
                                result,
                                marked,
                                started_at,
                                policy.method,
                                "shrunk",
                            );
                        }
                        Self::shrunk_preview(
                            bound,
                            result,
                            fallback,
                            started_at,
                            policy.method,
                            "fallback-cut",
                        )
                    }
                    None => Self::shrunk_preview(
                        bound,
                        result,
                        fallback,
                        started_at,
                        policy.method,
                        "fallback-cut",
                    ),
                }
            }
        }
    }

    /// An `ok` preview keeps the original content-item count and the server
    /// id on the report, and logs the shrink telemetry the trace spans
    /// carry in the source.
    fn shrunk_preview(
        bound: &BoundTool,
        result: &super::client::CallResult,
        preview: String,
        started_at: std::time::Instant,
        method: super::ShrinkMethod,
        outcome: &'static str,
    ) -> ToolOutcome {
        let telemetry = ToolShrinkTelemetry {
            method: match method {
                super::ShrinkMethod::Cut => "cut",
                super::ShrinkMethod::Markdown => "markdown",
                super::ShrinkMethod::Summary => "summary",
                super::ShrinkMethod::Refuse => "refuse",
            }
            .into(),
            outcome: outcome.into(),
        };
        log::debug!(
            narrative = "tool-result-shrink",
            tool = bound.tool_name,
            server_id = bound.server_id,
            method:? = method,
            outcome,
            elapsed_ms = started_at.elapsed().as_millis() as u64;
            "mcp tool result shrunk to fit the policy budget"
        );
        let mut tool_outcome = ToolOutcome::ok(preview);
        tool_outcome.result_count = result.content.len();
        tool_outcome.provider = Some(bound.server_id.clone());
        tool_outcome.shrink = Some(telemetry);
        tool_outcome
    }

    async fn call_live(
        &self,
        server: &StaticServer,
        bound: &BoundTool,
        arguments: &serde_json::Value,
        minted_bearer: &mut Option<String>,
    ) -> Result<super::client::CallResult, McpError> {
        let policy = McpToolTimeoutPolicy {
            timeout_ms: u64::try_from(bound.timeout.as_millis()).unwrap_or(u64::MAX),
            source: bound.timeout_source,
        };
        let deadline = tokio::time::Instant::now() + bound.timeout;
        let outcome = tokio::time::timeout_at(deadline, async {
            let client = self
                .client_for(
                    server,
                    bound.actor_assertion.as_deref(),
                    bound.delegated_subject.as_deref(),
                    bound.delegated_agent_id.as_deref(),
                    policy,
                )
                .await?;
            *minted_bearer = client.bearer.clone();
            let session = client.open_session("tessera").await?;
            let result = client
                .call_tool_with_schema(
                    &session,
                    &bound.tool_name,
                    arguments,
                    Some(&bound.definition.parameters),
                )
                .await;
            client.close_session(&session).await;
            result
        })
        .await;
        match outcome {
            Ok(result) => result,
            Err(_) => Err(McpError::timeout_with_source(
                bound.timeout,
                bound.timeout_source,
            )),
        }
    }

    /// The [`ToolExecutor`] the generation loop drives: dispatches by bare
    /// tool name to its one bound server.
    pub fn executor(&self, bound: BoundTools) -> McpExecutor {
        McpExecutor {
            handle: self.clone(),
            bound,
        }
    }

    /// A per-push executor whose `summary` shrink policies ask through
    /// `summarizer`; without it those results ride the cut fallback.
    pub fn executor_with_summarizer(
        &self,
        bound: BoundTools,
        summarizer: impl ResultSummarizer + 'static,
    ) -> McpExecutor {
        let mut handle = self.clone();
        handle.summarizer = Some(Arc::new(summarizer));
        McpExecutor { handle, bound }
    }
}

/// Order a server's `tools/list` output ahead of `MCP_TOOLS_MAX_PER_SERVER`:
/// when a registry entry carries a `tools` allowlist, allowlisted tools come
/// first, then the rest, each group in `tools/list` order; then keep the first
/// `cap`. Returns `(kept, dropped_names)`.
pub fn cap_server_tools(
    tools: Vec<ListedTool>,
    cap: usize,
    allowlist: Option<&HashSet<String>>,
) -> (Vec<ListedTool>, Vec<String>) {
    let ordered = match allowlist {
        None => tools,
        Some(allow) => {
            let (mut preferred, rest): (Vec<_>, Vec<_>) = tools
                .into_iter()
                .partition(|tool| allow.contains(&tool.name));
            preferred.extend(rest);
            preferred
        }
    };
    if ordered.len() <= cap {
        return (ordered, Vec::new());
    }
    let mut kept = ordered;
    let dropped = kept.split_off(cap).into_iter().map(|t| t.name).collect();
    (kept, dropped)
}

fn error_wording(content: &[serde_json::Value]) -> String {
    for block in content {
        if block.get("type").and_then(serde_json::Value::as_str) == Some("text")
            && let Some(text) = block.get("text").and_then(serde_json::Value::as_str)
        {
            return text.to_owned();
        }
    }
    serde_json::to_string(content).unwrap_or_else(|_| "the mcp tool failed".into())
}

fn warn_server_unreachable(server: &StaticServer, err: &McpError) {
    let secrets = server.secrets();
    match err {
        McpError::Egress(refusal) => log::warn!(
            warning = "mcp-egress-refused",
            rule = refusal.rule,
            server_id = server.id;
            "{}",
            scrub(&refusal.message, &secrets)
        ),
        McpError::Auth { stage, message } => log::warn!(
            warning = "mcp-auth-failed",
            stage = stage.as_str(),
            server_id = server.id;
            "mcp server auth failed at stage {} — its tools skip until the next refresh names them again (a generation never dies of auth): {}",
            stage.as_str(),
            scrub(message, &secrets)
        ),
        _ => log::warn!(
            warning = "mcp-server-unreachable",
            server_id = server.id;
            "mcp server unreachable at resolution — its tools skip until the next refresh names them again: {}",
            scrub(&err.wording(), &secrets)
        ),
    }
}

fn oauth_http_client(timeout: std::time::Duration) -> Result<reqwest::Client, McpError> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(timeout + std::time::Duration::from_secs(5))
        .build()
        .map_err(|e| McpError::unreachable(format!("building the mcp oauth client ({e})")))
}

#[derive(Clone, Debug)]
struct StaticServer {
    id: String,
    url: String,
    headers: Vec<(String, String)>,
    bearer: Option<String>,
    auth: Option<ResolvedAuth>,
    auth_unset_reason: Option<String>,
    actor: bool,
    pin: Option<String>,
    allowlist: Option<HashSet<String>>,
    tool_shrink: Vec<(String, super::McpToolShrinkPolicy)>,
    shrink_default: Option<super::McpToolShrinkPolicy>,
    tool_timeouts_ms: Vec<(String, u64)>,
    timeout_default_ms: Option<u64>,
}

impl StaticServer {
    fn with_tools(&self, tools: Vec<ListedTool>) -> ResolvedServer {
        ResolvedServer {
            id: self.id.clone(),
            url: self.url.clone(),
            headers: self.headers.clone(),
            bearer: self.bearer.clone(),
            auth: self.auth.clone(),
            auth_unset_reason: self.auth_unset_reason.clone(),
            actor: self.actor,
            pin: self.pin.clone(),
            allowlist: self.allowlist.clone(),
            tools,
            tool_shrink: self.tool_shrink.clone(),
            shrink_default: self.shrink_default,
            tool_timeouts_ms: self.tool_timeouts_ms.clone(),
            timeout_default_ms: self.timeout_default_ms,
        }
    }

    fn secrets(&self) -> Vec<String> {
        let mut secrets = Vec::new();
        for (name, value) in &self.headers {
            if name.eq_ignore_ascii_case("authorization") {
                secrets.push(value.clone());
                if let Some(bare) = value
                    .strip_prefix("Bearer ")
                    .or_else(|| value.strip_prefix("bearer "))
                {
                    secrets.push(bare.to_owned());
                }
            }
        }
        if let Some(bearer) = &self.bearer {
            secrets.push(bearer.clone());
        }
        secrets
    }
    /// An actor server with no static credential rides the caller's token
    /// only: without a push assertion there is nothing to discover with.
    fn caller_token_only(&self) -> bool {
        self.actor
            && self.auth.is_none()
            && self.bearer.is_none()
            && !self
                .headers
                .iter()
                .any(|(name, _)| name.eq_ignore_ascii_case("authorization"))
    }
}

/// The credential identity a catalog key binds: method, client, issuer,
/// scope, and the secret's hash — never the secret itself. Actor servers
/// skip it (the caller token varies per push).
fn auth_identity_of(auth: &ResolvedAuth) -> String {
    let method = match auth.method {
        AuthMethod::PrivateKeyJwt => "private-key-jwt",
        AuthMethod::ClientSecretBasic => "client-secret-basic",
    };
    let secret_hash = hex::encode(Sha256::digest(
        auth.secret.as_deref().unwrap_or("").as_bytes(),
    ));
    serde_json::json!([
        method,
        auth.client_id,
        auth.expected_issuer,
        auth.scope,
        secret_hash,
    ])
    .to_string()
}

/// An actor assertion's display claims: strictly log display, never
/// routing or authorization.
struct ActorClaims {
    sub: Option<String>,
    mind: Option<String>,
}

/// Unverified JWT payload decode for the actor debug trail. Returns `None`
/// for anything that is not a three-segment assertion carrying a `sub` or
/// a `mind` claim.
fn display_claims(assertion: &str) -> Option<ActorClaims> {
    let payload = assertion.split('.').nth(1)?;
    let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(payload)
        .ok()?;
    let value: serde_json::Value = serde_json::from_slice(&raw).ok()?;
    let map = value.as_object()?;
    let sub = map
        .get("sub")
        .and_then(|claim| claim.as_str())
        .map(str::to_owned);
    let mind = map
        .get("mind")
        .and_then(|claim| claim.as_str())
        .map(str::to_owned);
    if sub.is_none() && mind.is_none() {
        return None;
    }
    Some(ActorClaims { sub, mind })
}

/// Dispatches bound MCP tools for the generation loop over fresh
/// connections per call.
#[derive(Clone)]
pub struct McpExecutor {
    handle: McpHandle,
    bound: BoundTools,
}

impl McpExecutor {
    pub fn definitions(&self) -> Vec<ToolSpec> {
        self.bound.definitions()
    }

    /// Whether the push bound a tool under this name.
    pub fn is_bound(&self, name: &str) -> bool {
        self.bound.find(name).is_some()
    }
}

impl ToolExecutor for McpExecutor {
    async fn execute(&self, call: &ToolCall) -> ToolOutcome {
        let Some(bound) = self.bound.find(&call.name) else {
            return ToolOutcome::error(format!(
                "mcp tool '{}' is not bound for this push",
                call.name
            ));
        };
        self.handle.call_outcome(bound, &call.arguments).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_wording_prefers_first_text_block() {
        let content = vec![
            serde_json::json!({"type": "image", "data": "x"}),
            serde_json::json!({"type": "text", "text": "boom"}),
        ];
        assert_eq!(error_wording(&content), "boom");
    }

    #[test]
    fn unknown_tool_calls_error_cleanly() {
        let outcome = ToolOutcome::error("mcp tool 'x' is not bound");
        assert!(outcome.is_error);
        let parsed: serde_json::Value = serde_json::from_str(&outcome.text).unwrap();
        assert_eq!(
            parsed,
            serde_json::json!({"error": "mcp tool 'x' is not bound"})
        );
    }
}
