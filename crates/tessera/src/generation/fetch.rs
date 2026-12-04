//! The fetch ring (T12): a single-request page reader behind an always-on
//! SSRF chain with operator method and limit caps.
//!
//! Source parity: `generation/fetch.ts` (bind, engine, HTML extraction,
//! execution) and `generation/toolset/report.ts` response shapes. The tool
//! loop (T11) binds through [`bind_fetch`] and executes through
//! [`execute_fetch_call`].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;
use std::time::Duration;

use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

use super::fetch_retry::{
    FETCH_RETRY_RESERVE_MS, FetchFailureClass, classify_fetch_failure, fetch_retry_allowance_ms,
    production_retry_delay_ms,
};
use super::search::BindWarning;
use super::search_providers::{BodyReadError, read_capped_text};
use super::shrink::{marked_cut, marked_markdown};
use super::tools::{CallOutcome, error_observation};
use crate::envelope::Envelope;

/// The daemon's request identity on the wire.
pub const FETCH_USER_AGENT: &str = "gordon/1.0 (Hello Minds)";

/// One request may carry at most this many body bytes.
pub const FETCH_BODY_MAX_BYTES: usize = 65_536;

/// Methods bound even when the operator configures nothing.
pub const FLOOR_METHODS: &[&str] = &["GET", "HEAD"];

/// Response media types the model may read; anything else is refused.
const ALLOWED_RESPONSE_TYPES: &[&str] = &[
    "text/html",
    "text/plain",
    "text/markdown",
    "text/csv",
    "application/json",
    "application/xml",
];

/// The request headers a call may set; anything else is refused.
const ALLOWED_REQUEST_HEADERS: &[(&str, &str)] = &[
    ("accept", "Accept"),
    ("accept-language", "Accept-Language"),
    ("content-type", "Content-Type"),
];

/// Response headers surfaced beside the body.
const SELECTED_RESPONSE_HEADERS: &[(&str, &str)] = &[
    ("content-length", "Content-Length"),
    ("location", "Location"),
    ("last-modified", "Last-Modified"),
];

const RETRY_GUIDANCE: &str =
    "Retrying the same URL cannot succeed — use another source or answer from it.";

fn retry_guided(message: String) -> String {
    format!("{message} {RETRY_GUIDANCE}")
}

/// The bound tool one push fetches through: the narrowed methods and the
/// clamped limits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundFetch {
    pub methods: Vec<String>,
    pub max_hops: u64,
    pub timeout_ms: u64,
    pub max_response_bytes: u64,
    /// HTML bodies above this size render as bounded Markdown (cut
    /// fallback) after a successful read.
    pub shrink_threshold_bytes: u64,
}

/// Lowercase, trim, and strip trailing dots so blocklist and allowlist
/// entries compare exactly.
pub fn normalize_hostname(host: &str) -> String {
    host.trim().to_lowercase().trim_matches('.').to_owned()
}

/// The working-line contract shared by page reads: nonempty user-facing
/// action text, at most 15 words and 1024 UTF-8 bytes.
pub fn valid_working_lines(text: &str) -> bool {
    if text.trim().is_empty() || text.len() > 1024 {
        return false;
    }
    text.split_whitespace().count() <= 15
}

/// The operator knobs the fetch ring binds against.
#[derive(Clone)]
pub struct FetchConfig {
    pub bundle_enabled: bool,
    pub methods: Vec<String>,
    pub max_hops: u64,
    pub timeout_ms: u64,
    pub max_response_bytes: u64,
    pub shrink_threshold_bytes: u64,
    pub domain_blocklist: Vec<String>,
    pub domain_allowlist: Vec<String>,
    pub domain_allowlist_mode: bool,
    pub skip_ssrf_check_for_allowed_hosts: bool,
    pub signer: String,
    pub signer_key_ref: Option<String>,
}

impl std::fmt::Debug for FetchConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FetchConfig")
            .field("bundle_enabled", &self.bundle_enabled)
            .field("methods", &self.methods)
            .field("max_hops", &self.max_hops)
            .field("timeout_ms", &self.timeout_ms)
            .field("max_response_bytes", &self.max_response_bytes)
            .field("shrink_threshold_bytes", &self.shrink_threshold_bytes)
            .field("domain_blocklist", &self.domain_blocklist)
            .field("domain_allowlist", &self.domain_allowlist)
            .field("domain_allowlist_mode", &self.domain_allowlist_mode)
            .field(
                "skip_ssrf_check_for_allowed_hosts",
                &self.skip_ssrf_check_for_allowed_hosts,
            )
            .field("signer", &self.signer)
            .field(
                "signer_key_ref",
                &self.signer_key_ref.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}
/// Bind the push's fetch selection: `off` unbinds even with methods set, an
/// unset field follows the bundle default, methods narrow with a WARN per
/// refused verb, and over-cap limits clamp with one WARN.
pub fn bind_fetch(
    config: &FetchConfig,
    envelope: &Envelope,
) -> (Option<BoundFetch>, Vec<BindWarning>) {
    let mut warnings = Vec::new();
    let fetch = envelope.fetch();
    let Some(fetch) = fetch.as_ref() else {
        return if config.bundle_enabled {
            (Some(default_bound(config)), warnings)
        } else {
            (None, warnings)
        };
    };
    if fetch.off {
        return (None, warnings);
    }
    let allowed: HashSet<String> = config
        .methods
        .iter()
        .map(|verb| verb.to_uppercase())
        .collect();
    let mut methods: Vec<String> = FLOOR_METHODS
        .iter()
        .map(|verb| (*verb).to_owned())
        .collect();
    if let Some(asked) = fetch.methods.as_ref() {
        for verb in asked {
            let name = verb.to_uppercase();
            if FLOOR_METHODS.contains(&name.as_str()) || allowed.contains(&name) {
                if !methods.contains(&name) {
                    methods.push(name);
                }
            } else {
                warnings.push(BindWarning::new(
                    "fetch-method-dropped",
                    format!(
                        "fetch method '{verb}' is not in the operator hard cap ({}) — filtered from the push methods (GET and HEAD stay bound)",
                        config.methods.join(", "),
                    ),
                ));
            }
        }
    } else {
        for verb in &config.methods {
            let name = verb.to_uppercase();
            if !methods.contains(&name) {
                methods.push(name);
            }
        }
    }
    let mut clamped = Vec::new();
    let max_hops = clamp(fetch.max_hops, config.max_hops, "maxHops", &mut clamped);
    let timeout_ms = clamp(
        fetch.timeout_ms,
        config.timeout_ms,
        "timeoutMs",
        &mut clamped,
    );
    let max_response_bytes = clamp(
        fetch.max_response_bytes,
        config.max_response_bytes,
        "maxResponseBytes",
        &mut clamped,
    );
    if !clamped.is_empty() {
        warnings.push(BindWarning::new(
            "fetch-limits-clamped",
            format!(
                "the push's fetch limits exceed the operator caps ({}) — clamped to the caps with this one WARN",
                clamped.join(", "),
            ),
        ));
    }
    (
        Some(BoundFetch {
            methods,
            max_hops,
            timeout_ms,
            max_response_bytes,
            shrink_threshold_bytes: config.shrink_threshold_bytes,
        }),
        warnings,
    )
}

fn clamp(asked: Option<u64>, cap: u64, name: &str, clamped: &mut Vec<String>) -> u64 {
    match asked {
        None => cap,
        Some(value) if value <= cap => value,
        Some(_) => {
            clamped.push(name.to_owned());
            cap
        }
    }
}

fn default_bound(config: &FetchConfig) -> BoundFetch {
    let mut methods: Vec<String> = FLOOR_METHODS
        .iter()
        .map(|verb| (*verb).to_owned())
        .collect();
    for verb in config.methods.iter().map(|verb| verb.to_uppercase()) {
        if !methods.contains(&verb) {
            methods.push(verb);
        }
    }
    BoundFetch {
        methods,
        max_hops: config.max_hops,
        timeout_ms: config.timeout_ms,
        max_response_bytes: config.max_response_bytes,
        shrink_threshold_bytes: config.shrink_threshold_bytes,
    }
}

/// The `web_fetch` tool definition: one call is exactly one request.
pub fn fetch_tool_definition() -> Value {
    json!({
        "type": "function",
        "function": {
            "name": "web_fetch",
            "description": "Fetch one URL over the live web and read what it says — the page behind a link, a JSON API resource, an operations endpoint. One call carries exactly one request: name the method and the absolute http/https URL at the call's top level — for several pages make one call per page (a requests list is the retired batch shape and is refused). Each request names the method, the URL, an optional body string of at most 64 KB, and at most the Accept, Accept-Language and Content-Type headers — every other header is the daemon's own and is refused. Every HTTP status (404 and 500 included) is a readable result naming the final URL after redirects and the body — HTML as extracted text, text/plain, text/markdown, text/csv, application/json and application/xml verbatim, any other content refused; a transport failure (unknown host, refused connection, timeout, blocked target, oversized body) is an error object. On GET or HEAD, a transport failure may first repeat the request once automatically inside the same call, so a failure that reaches you has already used that repeat. A blocked-target error says retrying cannot succeed — use another source or answer from it. Answer from what returned.",
            "parameters": {
                "type": "object",
                "properties": {
                    "method": {"type": "string", "description": "The HTTP method. GET and HEAD are always allowed. POST, PUT and DELETE are available by default, subject to operator and per-push method restrictions."},
                    "url": {"type": "string", "description": "The absolute http/https URL to fetch."},
                    "workingLines": {"type": "string", "minLength": 1, "description": "Required short user-facing action text in the Conversation language, at most 15 words and 1024 UTF-8 bytes. Describe the page-reading action, not private reasoning, secrets, or the final answer."},
                    "headers": {"type": "object", "description": "Optional. Only Accept, Accept-Language and Content-Type are allowed — anything else is refused.", "additionalProperties": {"type": "string"}},
                    "body": {"type": "string", "description": "Optional request body, at most 64 KB."},
                },
                "required": ["method", "url", "workingLines"],
                "additionalProperties": false,
            },
        },
    })
}

/// One engine request: the validated call plus the bound limits.
#[derive(Clone, Debug)]
pub struct FetchRequest {
    pub method: String,
    pub url: String,
    pub headers: HashMap<String, String>,
    pub body: Option<String>,
    pub max_hops: u64,
    pub timeout_ms: u64,
    pub max_response_bytes: u64,
}

/// One engine answer: the final hop's status, URL, headers, and body.
#[derive(Clone, Debug)]
pub struct FetchResponse {
    pub status: u16,
    pub final_url: String,
    pub headers: HashMap<String, String>,
    pub body: String,
    pub body_bytes: u64,
}

/// A blocked target (permanent, retrying cannot succeed) versus a transport
/// failure (transient, the turn may retry).
pub enum FetchError {
    Permanent(String),
    Transient(String),
}

/// Per-call chain telemetry for the outlet report: the source `fetch`
/// dialect object (`requests`/`ok`/`error`/`bytes`/`statuses`, counted in
/// chains like the source) plus the automatic retry's decision, kept for
/// the trace spans. Scripted engines report nothing; the guarded engine
/// records every chain.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FetchCallStats {
    /// Started engine chains, retry included.
    pub chains: u64,
    /// Chains that answered a complete response.
    pub ok: u64,
    /// Chains that failed.
    pub error: u64,
    /// The final attempt's complete response bytes.
    pub bytes: u64,
    /// The final attempt's complete response status, when it had one.
    pub statuses: BTreeMap<String, u64>,
    /// Whether the automatic retry ran.
    pub retried: bool,
    /// The first failure's class when the retry ran (`started`) or a skip
    /// reason (`failure-not-retryable`, `method-ineligible`,
    /// `insufficient-time`).
    pub retry_note: Option<&'static str>,
    /// `recovered`, `exhausted`, or `None` when the retry never ran.
    pub retry_outcome: Option<&'static str>,
}

/// The fetch engine seam. Object-safe: the request runs on a boxed future so
/// tests inject scripted engines beside the guarded one.
pub trait FetchEngine: Send + Sync {
    fn fetch<'a>(
        &'a self,
        request: FetchRequest,
    ) -> Pin<Box<dyn Future<Output = Result<FetchResponse, FetchError>> + Send + 'a>>;
    /// The last call's chain telemetry, when the engine records any.
    fn last_stats(&self) -> Option<FetchCallStats> {
        None
    }
}

fn refusal_of(blocklist: &HashSet<String>, allowlist_mode: bool, url: &str) -> Option<String> {
    let hostname = url::Url::parse(url)
        .ok()
        .and_then(|parsed| parsed.host_str().map(str::to_owned))
        .map(|host| normalize_hostname(&host));
    let hostname = hostname?;
    if allowlist_mode {
        return Some(format!(
            "Refusing to fetch \"{url}\": allowlist mode is on and \"{hostname}\" is not allowlisted."
        ));
    }
    if blocklist.contains(&hostname) {
        return Some(format!(
            "Refusing to fetch \"{url}\": \"{hostname}\" is on the operator's domain blocklist."
        ));
    }
    None
}

fn unspecified_or_unsafe(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            v4.is_unspecified()
                || v4.is_loopback()
                || v4.is_private()
                || v4.is_link_local()
                || v4.is_multicast()
                || v4.is_broadcast()
                || v4.is_documentation()
                || (u32::from(v4) & 0xffc0_0000) == 0x6440_0000
        }
        IpAddr::V6(v6) => {
            if let Some(mapped) = v6.to_ipv4_mapped() {
                return unspecified_or_unsafe(IpAddr::V4(mapped));
            }
            let segments = v6.segments();
            v6.is_unspecified()
                || v6.is_loopback()
                || v6.is_unique_local()
                || v6.is_unicast_link_local()
                || v6.is_multicast()
                || (segments[0] == 0x2001 && segments[1] == 0x0db8)
        }
    }
}

/// The SSRF chain: private, loopback, link-local, CGNAT, mapped, metadata,
/// and documentation ranges never leave the daemon, layered over the
/// operator blocklist and allowlist mode. Every redirect hop re-resolves and
/// re-validates.
pub struct GuardedFetch {
    client: reqwest::Client,
    blocklist: HashSet<String>,
    allowed_hosts: Option<HashSet<String>>,
    skip_ssrf_check_for_allowed_hosts: bool,
    stats: std::sync::Mutex<FetchCallStats>,
}

impl GuardedFetch {
    pub fn new(config: &FetchConfig, client: &reqwest::Client) -> Self {
        Self {
            client: client.clone(),
            blocklist: config.domain_blocklist.iter().cloned().collect(),
            allowed_hosts: config
                .domain_allowlist_mode
                .then(|| config.domain_allowlist.iter().cloned().collect()),
            skip_ssrf_check_for_allowed_hosts: config.skip_ssrf_check_for_allowed_hosts,
            stats: std::sync::Mutex::new(FetchCallStats::default()),
        }
    }

    /// The last call's chain telemetry. `fetch` stores a fresh record per
    /// call, so this never mixes calls; scripted engines keep the default.
    fn record(&self, stats: FetchCallStats) {
        *self.stats.lock().expect("the stats lock holds") = stats;
    }

    fn hop_refusal(&self, url: &str) -> Option<FetchError> {
        if let Some(allowed) = self.allowed_hosts.as_ref() {
            if allowed.is_empty() {
                return Some(FetchError::Permanent(format!(
                    "Refusing to fetch \"{url}\": allowlist mode is on with an empty allowlist — nothing is fetchable."
                )));
            }
            let hostname = url::Url::parse(url)
                .ok()
                .and_then(|parsed| parsed.host_str().map(str::to_owned))
                .map(|host| normalize_hostname(&host))
                .unwrap_or_default();
            if !allowed.contains(&hostname) {
                return Some(FetchError::Permanent(format!(
                    "Refusing to fetch \"{url}\": \"{hostname}\" is not on the operator's domain allowlist."
                )));
            }
            return None;
        }
        refusal_of(&self.blocklist, false, url).map(FetchError::Permanent)
    }

    async fn check_ssrf(&self, url: &str) -> Result<(), FetchError> {
        let parsed = url::Url::parse(url).map_err(|_| {
            FetchError::Permanent(format!("Refusing to fetch \"{url}\": not an absolute URL."))
        })?;
        if parsed.scheme() != "http" && parsed.scheme() != "https" {
            return Err(FetchError::Permanent(format!(
                "Refusing to fetch \"{url}\": only http and https are fetchable."
            )));
        }
        let host = parsed.host_str().unwrap_or("").to_owned();
        let normalized = normalize_hostname(&host);
        if self.skip_ssrf_check_for_allowed_hosts
            && self
                .allowed_hosts
                .as_ref()
                .is_some_and(|allowed| allowed.contains(&normalized))
        {
            return Ok(());
        }
        let port = parsed
            .port()
            .unwrap_or(if parsed.scheme() == "http" { 80 } else { 443 });
        let resolved = tokio::net::lookup_host((host.as_str(), port))
            .await
            .map_err(|_| {
                FetchError::Permanent(format!(
                    "Host \"{host}\" did not resolve — unknown host or DNS failure; verify the URL."
                ))
            })?;
        let mut saw_address = false;
        for address in resolved {
            saw_address = true;
            if unspecified_or_unsafe(address.ip()) {
                return Err(FetchError::Permanent(format!(
                    "Refusing to fetch \"{url}\": resolved address {} is not public.",
                    address.ip()
                )));
            }
        }
        if !saw_address {
            return Err(FetchError::Permanent(format!(
                "Host \"{host}\" did not resolve — unknown host or DNS failure; verify the URL."
            )));
        }
        Ok(())
    }
}

impl FetchEngine for GuardedFetch {
    fn last_stats(&self) -> Option<FetchCallStats> {
        Some(self.stats.lock().expect("the stats lock holds").clone())
    }

    fn fetch<'a>(
        &'a self,
        request: FetchRequest,
    ) -> Pin<Box<dyn Future<Output = Result<FetchResponse, FetchError>> + Send + 'a>> {
        Box::pin(async move {
            if let Some(refusal) = self.hop_refusal(&request.url) {
                return Err(refusal);
            }
            let started = std::time::Instant::now();
            let first = tokio::time::timeout(
                Duration::from_millis(request.timeout_ms),
                self.fetch_chain(request.clone()),
            )
            .await;
            let mut stats = FetchCallStats::default();
            let outcome = match first {
                Ok(Ok(response)) => {
                    stats.chains = 1;
                    stats.ok = 1;
                    stats.bytes = response.body_bytes;
                    stats.statuses.insert(response.status.to_string(), 1);
                    Ok(response)
                }
                Ok(Err(chain)) => {
                    stats.chains = 1;
                    stats.error = 1;
                    self.maybe_retry(request, started, chain, &mut stats).await
                }
                // The outer timeout fires at exactly the request budget,
                // so nothing remains for a retry: timeouts report without
                // one. Inner send/body timeouts carry TransportTimeout with
                // their remaining budget and retry through the chain path.
                Err(_) => {
                    stats.chains = 1;
                    stats.error = 1;
                    stats.retry_note = Some("insufficient-time");
                    Err(FetchError::Transient(format!(
                        "the request timed out after {}ms",
                        request.timeout_ms
                    )))
                }
            };
            self.record(stats);
            outcome
        })
    }
}

/// One chain attempt's failure: the error observation plus, when the
/// failure is a positively identified transport failure on a GET/HEAD
/// call, its retry class for the automatic single retry.
struct ChainError {
    error: FetchError,
    retry: Option<FetchFailureClass>,
}

impl ChainError {
    fn fatal(error: FetchError) -> Self {
        Self { error, retry: None }
    }

    fn skip_reason(&self, method: &str) -> Option<&'static str> {
        if self.retry.is_none() {
            return Some("failure-not-retryable");
        }
        if !FLOOR_METHODS
            .iter()
            .any(|verb| method.eq_ignore_ascii_case(verb))
        {
            return Some("method-ineligible");
        }
        None
    }
}

impl GuardedFetch {
    /// One guarded chain: redirects, SSRF re-validation, the send, and the
    /// capped body read. Transport failures carry their retry class; every
    /// refusal or malformed hop is fatal to the call.
    async fn fetch_chain(&self, request: FetchRequest) -> Result<FetchResponse, ChainError> {
        let mut url = request.url.clone();
        let mut hops = 0_u64;
        loop {
            if let Some(refusal) = self.hop_refusal(&url) {
                return Err(ChainError::fatal(refusal));
            }
            self.check_ssrf(&url).await.map_err(ChainError::fatal)?;
            let mut builder = match request.method.to_uppercase().as_str() {
                "GET" => self.client.get(&url),
                "HEAD" => self.client.head(&url),
                "POST" => self.client.post(&url),
                "PUT" => self.client.put(&url),
                "DELETE" => self.client.delete(&url),
                other => {
                    return Err(ChainError::fatal(FetchError::Transient(format!(
                        "unsupported method {other}"
                    ))));
                }
            };
            for (name, value) in &request.headers {
                builder = builder.header(name.as_str(), value.as_str());
            }
            if let Some(body) = request.body.as_deref() {
                builder = builder.body(body.to_owned());
            }
            let response = builder.send().await.map_err(|err| {
                let retry = classify_fetch_failure(&err);
                let message = if err.is_timeout() {
                    format!("the request timed out after {}ms", request.timeout_ms)
                } else {
                    format!("the request failed: {err}")
                };
                ChainError {
                    error: FetchError::Transient(message),
                    retry,
                }
            })?;
            let status = response.status().as_u16();
            let final_url = response.url().to_string();
            if (300..400).contains(&status) {
                let location = response
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|value| value.to_str().ok())
                    .map(str::to_owned);
                match location {
                    Some(location) if hops < request.max_hops => {
                        url = url::Url::parse(&final_url)
                            .and_then(|base| base.join(&location))
                            .map(|joined| joined.to_string())
                            .map_err(|_| {
                                ChainError::fatal(FetchError::Transient(format!(
                                    "the request failed: redirect location is not a URL: {location}"
                                )))
                            })?;
                        hops += 1;
                        continue;
                    }
                    Some(_) => {
                        return Err(ChainError::fatal(FetchError::Transient(format!(
                            "the request failed: too many redirects (over {hops} hops)"
                        ))));
                    }
                    // A 3xx with no location is terminal: the status and any
                    // body ride the readable response below.
                    None => {}
                }
            }
            let mut headers = HashMap::new();
            for (name, value) in response.headers() {
                if let Ok(value) = value.to_str() {
                    headers.insert(name.as_str().to_lowercase(), value.to_owned());
                }
            }
            let body = read_capped_text(response, request.max_response_bytes)
                .await
                .map_err(|err: BodyReadError| ChainError {
                    error: FetchError::Transient(err.message),
                    retry: err.retry,
                })?;
            let body_bytes = body.len() as u64;
            return Ok(FetchResponse {
                status,
                final_url,
                headers,
                body,
                body_bytes,
            });
        }
    }
    /// The automatic single retry (source parity: `fetch.ts` the retry
    /// block after the first chain): only for a classified failure on an
    /// eligible call with enough request budget left for the allowance
    /// plus the reserve. A spent retry resolves the call either way.
    async fn maybe_retry(
        &self,
        request: FetchRequest,
        started: std::time::Instant,
        chain: ChainError,
        stats: &mut FetchCallStats,
    ) -> Result<FetchResponse, FetchError> {
        if let Some(reason) = chain.skip_reason(&request.method) {
            tracing::debug!(
                narrative = "fetch-retry",
                reason,
                "web_fetch automatic retry skipped"
            );
            stats.retry_note = Some(reason);
            return Err(chain.error);
        }
        let allowance = fetch_retry_allowance_ms(request.timeout_ms);
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if request.timeout_ms.saturating_sub(elapsed_ms) < allowance + FETCH_RETRY_RESERVE_MS {
            tracing::debug!(
                narrative = "fetch-retry",
                reason = "insufficient-time",
                "web_fetch automatic retry skipped"
            );
            stats.retry_note = Some("insufficient-time");
            return Err(chain.error);
        }
        stats.retried = true;
        stats.retry_note = Some(match chain.retry {
            Some(FetchFailureClass::ConnectionInterrupted) => "connection-interrupted",
            Some(FetchFailureClass::TransferInterrupted) => "transfer-interrupted",
            Some(FetchFailureClass::TransportTimeout) => "transport-timeout",
            None => "other",
        });
        let delay_ms = production_retry_delay_ms();
        tracing::info!(
            narrative = "fetch-retry",
            class = match chain.retry {
                Some(FetchFailureClass::ConnectionInterrupted) => "connection-interrupted",
                Some(FetchFailureClass::TransferInterrupted) => "transfer-interrupted",
                Some(FetchFailureClass::TransportTimeout) => "transport-timeout",
                None => "other",
            },
            delay_ms,
            "web_fetch automatic retry running"
        );
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let retry_timeout_ms = request
            .timeout_ms
            .saturating_sub(elapsed_ms)
            .min(allowance)
            .max(1);
        let retry = tokio::time::timeout(
            Duration::from_millis(retry_timeout_ms),
            self.fetch_chain(request.clone()),
        )
        .await;
        stats.chains += 1;
        match retry {
            Ok(Ok(response)) => {
                tracing::info!(
                    narrative = "fetch-retry",
                    outcome = "recovered",
                    "web_fetch automatic retry resolved"
                );
                stats.ok += 1;
                stats.bytes = response.body_bytes;
                stats.statuses.clear();
                stats.statuses.insert(response.status.to_string(), 1);
                stats.retry_outcome = Some("recovered");
                Ok(response)
            }
            Ok(Err(retry_chain)) => {
                tracing::warn!(
                    narrative = "fetch-retry",
                    outcome = "exhausted",
                    "web_fetch automatic retry resolved — the error stands"
                );
                stats.error += 1;
                stats.retry_outcome = Some("exhausted");
                Err(retry_chain.error)
            }
            Err(_) => {
                tracing::warn!(
                    narrative = "fetch-retry",
                    outcome = "exhausted",
                    "web_fetch automatic retry resolved — the error stands"
                );
                stats.error += 1;
                stats.retry_outcome = Some("exhausted");
                Err(FetchError::Transient(format!(
                    "the request timed out after {}ms",
                    request.timeout_ms
                )))
            }
        }
    }
}

fn outbound_headers(named: Option<&Map<String, Value>>) -> Result<HashMap<String, String>, String> {
    let mut headers = HashMap::new();
    headers.insert("User-Agent".into(), FETCH_USER_AGENT.into());
    let Some(named) = named else {
        return Ok(headers);
    };
    for (key, value) in named {
        let canonical = ALLOWED_REQUEST_HEADERS
            .iter()
            .find(|(allowed, _)| allowed.eq_ignore_ascii_case(key))
            .map(|(_, canonical)| *canonical);
        let Some(canonical) = canonical else {
            return Err(format!(
                "refused header: {key} — the request surface allows only Accept, Accept-Language and Content-Type"
            ));
        };
        let Some(value) = value.as_str() else {
            return Err(format!(
                "invalid request: the {canonical} header value must be a string"
            ));
        };
        headers.insert(canonical.into(), value.to_owned());
    }
    Ok(headers)
}

fn selected_response_headers(headers: &HashMap<String, String>) -> Option<Map<String, Value>> {
    let mut selected = Map::new();
    for (name, canonical) in SELECTED_RESPONSE_HEADERS {
        if let Some(value) = headers.get(*name) {
            selected.insert((*canonical).into(), Value::String(value.clone()));
        }
    }
    (!selected.is_empty()).then_some(selected)
}

/// Execute one `web_fetch` call: the single-request contract, the verb gate,
/// the engine, and the readable-response contract. Transport failures and
/// refusals are error observations; an expired attempt deadline ends the
/// call retryable.
pub async fn execute_fetch_call(
    args: &Map<String, Value>,
    bound: &BoundFetch,
    engine: &impl FetchEngine,
    cancel: &CancellationToken,
) -> CallOutcome {
    if args.contains_key("requests") {
        return CallOutcome::Answered(error_observation(
            "invalid tool arguments: a web_fetch call carries exactly one request — a requests list is the retired batch shape; name method and url at the call's top level (headers and body optional)",
        ));
    }
    let working_lines = args
        .get("workingLines")
        .and_then(Value::as_str)
        .unwrap_or("");
    if !valid_working_lines(working_lines) {
        return CallOutcome::Answered(error_observation(
            "invalid request: workingLines must be nonempty text of at most 15 words and 1024 UTF-8 bytes",
        ));
    }
    let method = args.get("method").and_then(Value::as_str).unwrap_or("");
    if method.trim().is_empty() {
        return CallOutcome::Answered(error_observation(
            "invalid request: method must be a non-empty string",
        ));
    }
    if !bound
        .methods
        .iter()
        .any(|verb| verb.eq_ignore_ascii_case(method))
    {
        return CallOutcome::Answered(error_observation(&format!(
            "method not allowed for this push: {method} (bound: {})",
            bound.methods.join(", ")
        )));
    }
    let url = args.get("url").and_then(Value::as_str).unwrap_or("");
    if url.trim().is_empty() {
        return CallOutcome::Answered(error_observation(
            "invalid request: url must be a non-empty URL string",
        ));
    }
    if url::Url::parse(url).is_err() {
        return CallOutcome::Answered(error_observation(
            "invalid request: url must be an absolute URL",
        ));
    }
    let headers = match outbound_headers(args.get("headers").and_then(Value::as_object)) {
        Ok(headers) => headers,
        Err(message) => return CallOutcome::Answered(error_observation(&message)),
    };
    let body = match args.get("body") {
        None => None,
        Some(Value::String(body)) => {
            if body.len() > FETCH_BODY_MAX_BYTES {
                return CallOutcome::Answered(error_observation(&format!(
                    "invalid request: the {}-byte body exceeds the {FETCH_BODY_MAX_BYTES}-byte cap",
                    body.len()
                )));
            }
            Some(body.clone())
        }
        Some(_) => {
            return CallOutcome::Answered(error_observation(
                "invalid request: body must be a string",
            ));
        }
    };
    let request = FetchRequest {
        method: method.to_owned(),
        url: url.to_owned(),
        headers,
        body,
        max_hops: bound.max_hops,
        timeout_ms: bound.timeout_ms,
        max_response_bytes: bound.max_response_bytes,
    };
    let outcome = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        outcome = engine.fetch(request) => Some(outcome),
    };
    let response = match outcome {
        None => return CallOutcome::DeadlineExceeded,
        Some(Ok(response)) => response,
        Some(Err(FetchError::Permanent(message))) => {
            return CallOutcome::Answered(error_observation(&retry_guided(message)));
        }
        Some(Err(FetchError::Transient(message))) => {
            if cancel.is_cancelled() {
                return CallOutcome::DeadlineExceeded;
            }
            let message = if message.starts_with("the request") {
                message
            } else {
                format!("the request failed: {message}")
            };
            return CallOutcome::Answered(error_observation(&message));
        }
    };
    if cancel.is_cancelled() {
        return CallOutcome::DeadlineExceeded;
    }
    let raw_type = response.headers.get("content-type").cloned();
    let content_type = raw_type
        .as_deref()
        .and_then(|raw| raw.split(';').next())
        .map(str::trim)
        .map(str::to_lowercase)
        .filter(|media| !media.is_empty());
    // Zero-byte responses such as 204, 304, and HEAD skip media-type
    // rejection because no body bytes are parsed.
    let bodied = !response.body.is_empty();
    if bodied
        && content_type
            .as_deref()
            .is_none_or(|media| !ALLOWED_RESPONSE_TYPES.contains(&media))
    {
        let refusal = match raw_type.as_deref() {
            None => "refused content type: the response carries none (allowed: text/html, text/plain, text/markdown, text/csv, application/json, application/xml)".to_owned(),
            Some(raw) => format!(
                "refused content type: {raw} (allowed: text/html, text/plain, text/markdown, text/csv, application/json, application/xml)"
            ),
        };
        return CallOutcome::Answered(error_observation(&refusal));
    }
    let mut envelope = Map::new();
    envelope.insert("status".into(), json!(response.status));
    envelope.insert("finalUrl".into(), json!(response.final_url));
    if let Some(media) = content_type {
        envelope.insert("contentType".into(), json!(media));
    }
    let text = if bodied
        && response.headers.get("content-type").is_some_and(|raw| {
            raw.split(';')
                .next()
                .map(str::trim)
                .map(str::to_lowercase)
                .as_deref()
                == Some("text/html")
        }) {
        let markdown = extract_html_markdown(&response.body);
        if response.body_bytes > bound.shrink_threshold_bytes {
            let threshold = usize::try_from(bound.shrink_threshold_bytes).unwrap_or(usize::MAX);
            marked_markdown(&markdown, threshold)
                .or_else(|| marked_cut(&extract_html_text(&response.body), threshold))
                .unwrap_or_default()
        } else {
            extract_html_text(&response.body)
        }
    } else {
        response.body.clone()
    };
    envelope.insert("body".into(), json!(text));
    if let Some(selected) = selected_response_headers(&response.headers) {
        for (key, value) in selected {
            envelope.insert(key, value);
        }
    }
    CallOutcome::Answered(Value::Object(envelope).to_string())
}

/// Render a page as Markdown: headings keep their level, list items keep
/// their bullets, breaks and blocks keep their shape. Source parity:
/// `fetch.ts` `extractHtmlMarkdown`, over this module's tag scanner.
pub fn extract_html_markdown(html: &str) -> String {
    let bytes = html.as_bytes();
    let mut out = String::with_capacity(html.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'<' {
            out.push(bytes[index] as char);
            index += 1;
            continue;
        }
        if html[index..].starts_with("<!--") {
            index += 4;
            while index < bytes.len() && !html[index..].starts_with("-->") {
                index += 1;
            }
            index = (index + 3).min(bytes.len());
            out.push(' ');
            continue;
        }
        let closing = html[index + 1..].starts_with('/');
        let (name, past) = tag_name_at(bytes, index + 1, closing);
        if !closing && name == "br" {
            out.push('\n');
            index = past;
            continue;
        }
        if !closing
            && name.len() == 2
            && name.as_bytes()[0] == b'h'
            && matches!(name.as_bytes()[1], b'1'..=b'6')
        {
            let level = name.as_bytes()[1] - b'0';
            out.push_str("\n\n");
            for _ in 0..level {
                out.push('#');
            }
            out.push(' ');
            index = past;
            continue;
        }
        if !closing && name == "li" {
            out.push_str("\n- ");
            index = past;
            continue;
        }
        if closing && name == "li" {
            out.push(' ');
            index = past;
            continue;
        }
        if (!closing && name == "hr") || (closing && BLOCK_CLOSERS.contains(&name.as_str())) {
            out.push_str("\n\n");
            index = past;
            continue;
        }
        if !closing && STRIP_TAGS.contains(&name.as_str()) {
            // Skip to the matching close tag, case-insensitively.
            let lower = html[past..].to_ascii_lowercase();
            let needle = format!("</{name}");
            match lower.find(&needle) {
                Some(offset) => {
                    let rest = &html[past + offset + needle.len()..];
                    index = past
                        + offset
                        + needle.len()
                        + rest
                            .find('>')
                            .map(|position| position + 1)
                            .unwrap_or(rest.len());
                }
                None => index = bytes.len(),
            }
            out.push(' ');
            continue;
        }
        index = past;
        out.push(' ');
    }
    collapse_whitespace(&decode_entities(&out))
}
/// Strip a page to readable text: scripts, styles, and chrome go, block
/// elements break lines, entities decode, and whitespace collapses.
pub fn extract_html_text(html: &str) -> String {
    let marked = strip_markup(html);
    let decoded = decode_entities(&marked);
    collapse_whitespace(&decoded)
}

const STRIP_TAGS: &[&str] = &[
    "script", "style", "noscript", "template", "svg", "head", "title", "iframe", "object", "embed",
];

const BLOCK_CLOSERS: &[&str] = &[
    "p",
    "div",
    "section",
    "article",
    "aside",
    "header",
    "footer",
    "nav",
    "main",
    "li",
    "ul",
    "ol",
    "dl",
    "dt",
    "dd",
    "table",
    "thead",
    "tbody",
    "tfoot",
    "tr",
    "td",
    "th",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "blockquote",
    "pre",
    "figure",
    "figcaption",
    "address",
    "form",
    "fieldset",
];

fn tag_name_at(bytes: &[u8], mut index: usize, closing: bool) -> (String, usize) {
    // `index` sits just past `<` (or `</` when closing). Returns the tag name
    // and the index just past the closing `>` (or the end on unterminated).
    if closing {
        index += 1;
    }
    while index < bytes.len() && bytes[index].is_ascii_whitespace() {
        index += 1;
    }
    let start = index;
    while index < bytes.len()
        && (bytes[index].is_ascii_alphanumeric() || bytes[index] == b'-' || bytes[index] == b':')
    {
        index += 1;
    }
    let name: String = bytes[start..index]
        .iter()
        .map(|byte| byte.to_ascii_lowercase() as char)
        .collect();
    while index < bytes.len() && bytes[index] != b'>' {
        index += 1;
    }
    (name, index.min(bytes.len() - 1) + 1)
}

fn strip_markup(html: &str) -> String {
    let bytes = html.as_bytes();
    let mut out = String::with_capacity(html.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] != b'<' {
            out.push(bytes[index] as char);
            index += 1;
            continue;
        }
        if html[index..].starts_with("<!--") {
            index += 4;
            while index < bytes.len() && !html[index..].starts_with("-->") {
                index += 1;
            }
            index = (index + 3).min(bytes.len());
            out.push(' ');
            continue;
        }
        let closing = html[index + 1..].starts_with('/');
        let (name, past) = tag_name_at(bytes, index + 1, closing);
        if !closing && (name == "br" || name == "hr") {
            out.push('\n');
            index = past;
            continue;
        }
        if closing && BLOCK_CLOSERS.contains(&name.as_str()) {
            out.push('\n');
            index = past;
            continue;
        }
        if !closing && STRIP_TAGS.contains(&name.as_str()) {
            // Skip to the matching close tag, case-insensitively.
            let lower = html[past..].to_ascii_lowercase();
            let needle = format!("</{name}");
            match lower.find(&needle) {
                Some(offset) => {
                    let rest = &html[past + offset + needle.len()..];
                    index = past
                        + offset
                        + needle.len()
                        + rest
                            .find('>')
                            .map(|position| position + 1)
                            .unwrap_or(rest.len());
                }
                None => index = bytes.len(),
            }
            out.push(' ');
            continue;
        }
        index = past;
        out.push(' ');
    }
    out
}

fn decode_entities(text: &str) -> String {
    const NAMED: &[(&str, &str)] = &[
        ("amp", "&"),
        ("lt", "<"),
        ("gt", ">"),
        ("quot", "\""),
        ("apos", "'"),
        ("nbsp", " "),
        ("copy", "©"),
        ("reg", "®"),
        ("trade", "™"),
        ("hellip", "…"),
        ("mdash", "—"),
        ("ndash", "–"),
        ("lsquo", "\u{2018}"),
        ("rsquo", "\u{2019}"),
        ("ldquo", "\u{201C}"),
        ("rdquo", "\u{201D}"),
    ];
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(start) = rest.find('&') {
        out.push_str(&rest[..start]);
        let tail = &rest[start + 1..];
        match tail.find(';') {
            Some(end) if end <= 12 => {
                let body = &tail[..end];
                let decoded = if let Some(hex) =
                    body.strip_prefix("#x").or_else(|| body.strip_prefix("#X"))
                {
                    u32::from_str_radix(hex, 16).ok().and_then(char::from_u32)
                } else if let Some(decimal) = body.strip_prefix('#') {
                    decimal.parse::<u32>().ok().and_then(char::from_u32)
                } else {
                    NAMED
                        .iter()
                        .find(|(name, _)| *name == body)
                        .map(|(_, replacement)| replacement.chars().next().unwrap_or('?'))
                };
                match decoded {
                    Some(character) if character != '\0' => out.push(character),
                    _ => {
                        out.push('&');
                        out.push_str(body);
                        out.push(';');
                    }
                }
                rest = &tail[end + 1..];
            }
            _ => {
                out.push('&');
                rest = tail;
            }
        }
    }
    out.push_str(rest);
    out
}

fn collapse_whitespace(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut spaces = 0_usize;
    let mut newlines = 0_usize;
    for character in text.chars() {
        if character == '\n' {
            if spaces > 0 {
                spaces = 0;
            }
            newlines += 1;
            if newlines <= 2 {
                out.push('\n');
            }
        } else if character == ' '
            || character == '\t'
            || character == '\r'
            || character == '\u{c}'
            || character == '\u{b}'
        {
            if newlines > 0 {
                continue;
            }
            spaces += 1;
            if spaces == 1 {
                out.push(' ');
            }
        } else {
            spaces = 0;
            newlines = 0;
            out.push(character);
        }
    }
    // Trim spaces around newlines the way ` ?\n ?` does, then trim the ends.
    let mut cleaned = String::with_capacity(out.len());
    let mut lines = out.split('\n').peekable();
    while let Some(line) = lines.next() {
        let trimmed = line.trim();
        cleaned.push_str(trimmed);
        if lines.peek().is_some() {
            cleaned.push('\n');
        }
    }
    cleaned.trim().to_owned()
}
