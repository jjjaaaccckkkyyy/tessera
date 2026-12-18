//! The search providers (T12): Brave, Exa, Firecrawl, and Octen over plain
//! HTTP with a 2 MiB response cap.
//!
//! Source parity: `generation/search/{brave,exa,firecrawl,octen,http}.ts`.
//! Provider outages degrade to an error observation, never a failed
//! generation; a missing key degrades the same way, never a boot failure.
//! `serve()` is config-free on every provider, so [`static_serving`] answers
//! capability checks at bind time without a live client.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde_json::Value;

use super::search::{
    AskServing, ContentAsk, MemberAsk, SEARCH_MAX_RESPONSE_BYTES, SearchConfig, SearchProvider,
    SearchResult,
};

pub type ProviderRegistry = HashMap<String, Arc<dyn SearchProvider>>;

/// One registry over the operator's search config; providers bind lazily per
/// push, so construction never touches the network.
pub fn provider_registry(config: &SearchConfig, client: &reqwest::Client) -> ProviderRegistry {
    let mut registry: ProviderRegistry = HashMap::new();
    registry.insert("brave".into(), Arc::new(BraveProvider::new(config, client)));
    registry.insert("exa".into(), Arc::new(ExaProvider::new(config, client)));
    registry.insert(
        "firecrawl".into(),
        Arc::new(FirecrawlProvider::new(config, client)),
    );
    registry.insert("octen".into(), Arc::new(OctenProvider::new(config, client)));
    registry
}

/// Capability check without a live provider: `serve()` never reads config or
/// the network, so the bind resolves it statically. `None` is an unknown slug.
pub fn static_serving(slug: &str, ask: Option<&MemberAsk>) -> Option<AskServing> {
    match slug {
        "brave" => Some(brave_serving(ask)),
        "exa" => Some(exa_serving(ask)),
        "firecrawl" => Some(firecrawl_serving(ask)),
        "octen" => Some(octen_serving(ask)),
        _ => None,
    }
}

pub fn provider_not_configured(slug: &str, env_key: &str) -> String {
    format!("{slug} is not configured: {env_key} is unset")
}

pub fn native_ask_error(slug: &str, detail: &str) -> String {
    format!("{slug} cannot serve the native ask: {detail}")
}

fn text_of(value: Option<&Value>) -> &str {
    value.and_then(Value::as_str).unwrap_or("")
}

fn list_at<'a>(body: &'a Value, path: &[&str]) -> Vec<&'a Value> {
    let mut node = body;
    for key in path {
        match node.get(*key) {
            Some(next) => node = next,
            None => return Vec::new(),
        }
    }
    node.as_array()
        .map(|items| items.iter().collect())
        .unwrap_or_default()
}

/// Read one provider body with the shared 2 MiB cap, then parse JSON.
/// Transport and shape failures name the provider for the error observation.
pub async fn request_json(slug: &str, request: reqwest::RequestBuilder) -> Result<Value, String> {
    let response = request
        .send()
        .await
        .map_err(|err| format!("{slug} request failed: {err}"))?;
    if !response.status().is_success() {
        return Err(format!("{slug} http {}", response.status().as_u16()));
    }
    let raw = read_capped_text(response, SEARCH_MAX_RESPONSE_BYTES)
        .await
        .map_err(|err| {
            format!("{slug} response exceeded {SEARCH_MAX_RESPONSE_BYTES} bytes ({err})")
        })?;
    serde_json::from_str(&raw).map_err(|_| format!("{slug} returned invalid JSON"))
}

/// A capped body read that failed partway: the message plus, when the
/// failure is a positively identified interrupted transfer, its retry
/// class for the fetch ring's automatic single retry. `Display` keeps the
/// existing `{err}` call sites compiling.
pub struct BodyReadError {
    pub message: String,
    pub retry: Option<super::fetch_retry::FetchFailureClass>,
}

impl std::fmt::Display for BodyReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

/// Stream a response body to text, refusing past `cap` bytes.
pub async fn read_capped_text(
    response: reqwest::Response,
    cap: u64,
) -> Result<String, BodyReadError> {
    use futures::StreamExt as _;
    if let Some(length) = response.content_length()
        && length > cap
    {
        return Err(BodyReadError {
            message: format!("body is {length} bytes"),
            retry: None,
        });
    }
    let mut bytes: u64 = 0;
    let mut chunks: Vec<bytes::Bytes> = Vec::new();
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| BodyReadError {
            message: format!("body read failed: {err}"),
            retry: super::fetch_retry::classify_fetch_failure(&err),
        })?;
        bytes += chunk.len() as u64;
        if bytes > cap {
            return Err(BodyReadError {
                message: format!("body exceeds {cap} bytes"),
                retry: None,
            });
        }
        chunks.push(chunk);
    }
    let joined: Vec<u8> = chunks
        .into_iter()
        .flat_map(|chunk| chunk.to_vec())
        .collect();
    Ok(String::from_utf8_lossy(&joined).into_owned())
}
fn normalized_results(
    entries: Vec<&Value>,
    url_of: impl Fn(&serde_json::Map<String, Value>) -> Option<String>,
    snippet_of: impl Fn(&serde_json::Map<String, Value>) -> String,
    content_field: Option<&'static str>,
    summary_field: Option<&'static str>,
) -> Vec<SearchResult> {
    let mut normalized = Vec::new();
    for entry in entries {
        let Some(record) = entry.as_object() else {
            continue;
        };
        let Some(title) = record.get("title").and_then(Value::as_str) else {
            continue;
        };
        if title.is_empty() {
            continue;
        }
        let Some(url) = url_of(record) else { continue };
        if url.is_empty() {
            continue;
        }
        let content = content_field
            .map(|field| text_of(record.get(field)).to_owned())
            .unwrap_or_default();
        let summary = summary_field
            .map(|field| text_of(record.get(field)).to_owned())
            .unwrap_or_default();
        normalized.push(SearchResult::from_parts(
            normalized.len() + 1,
            title.to_owned(),
            url.to_owned(),
            snippet_of(record),
            (!content.is_empty()).then_some(content),
            (!summary.is_empty()).then_some(summary),
        ));
    }
    normalized
}
fn boxed<'a>(
    future: impl Future<Output = Result<Vec<SearchResult>, String>> + Send + 'a,
) -> Pin<Box<dyn Future<Output = Result<Vec<SearchResult>, String>> + Send + 'a>> {
    Box::pin(future)
}

fn iso_instant(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms)
        .map(|instant| instant.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_default()
}

fn brave_serving(ask: Option<&MemberAsk>) -> AskServing {
    let carries_goggles = ask
        .and_then(|ask| ask.native.as_ref())
        .and_then(Value::as_object)
        .is_some_and(|native| native.contains_key("goggles"));
    let escalated = ask.and_then(|ask| ask.content.as_ref()).is_some();
    AskServing {
        mode: if escalated {
            Some("brave:llm-context".into())
        } else if carries_goggles {
            Some("brave:goggles".into())
        } else {
            None
        },
        escalated,
        native_mode: carries_goggles,
        unmet: Vec::new(),
    }
}

#[derive(Clone)]
struct BraveProvider {
    api_key: Option<String>,
    base_url: String,
    top_n: usize,
    client: reqwest::Client,
}

impl BraveProvider {
    fn new(config: &SearchConfig, client: &reqwest::Client) -> Self {
        Self {
            api_key: config.brave_api_key.clone(),
            base_url: config.brave_base_url.clone(),
            top_n: config.top_result_count,
            client: client.clone(),
        }
    }
}

fn brave_freshness(since: &super::search::SinceWindow) -> String {
    match since.bucket.as_deref() {
        Some("hour") | Some("day") => "pd".into(),
        Some("week") => "pw".into(),
        Some("month") => "pm".into(),
        Some("year") => "py".into(),
        _ => {
            let day_of = |ms: i64| iso_instant(ms).get(0..10).unwrap_or("").to_owned();
            format!("{}to{}", day_of(since.start_ms), day_of(since.end_ms))
        }
    }
}

fn brave_goggles(native: Option<&Value>) -> Result<Vec<String>, String> {
    let Some(native) = native else {
        return Ok(Vec::new());
    };
    let Some(object) = native.as_object() else {
        return Ok(Vec::new());
    };
    for key in object.keys() {
        if key != "goggles" {
            return Err(native_ask_error(
                "brave",
                &format!("unknown key '{key}' (accepted: goggles)"),
            ));
        }
    }
    let Some(value) = object.get("goggles") else {
        return Ok(Vec::new());
    };
    let list: Vec<&str> = match value {
        Value::String(goggle) => vec![goggle.as_str()],
        Value::Array(items) => items.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    };
    if list.is_empty()
        || list.len() > 3
        || list.iter().any(|goggle| goggle.is_empty())
        || !matches!(value, Value::String(_) | Value::Array(_))
        || (value
            .as_array()
            .is_some_and(|items| items.len() != list.len()))
    {
        return Err(native_ask_error(
            "brave",
            "'goggles' must be a goggle string or an array of up to 3",
        ));
    }
    Ok(list.into_iter().map(str::to_owned).collect())
}

fn brave_context_tokens(budget: u64) -> u64 {
    budget.clamp(1024, 32_768)
}

fn brave_grounding_of(body: &Value) -> HashMap<String, String> {
    let mut grounding = HashMap::new();
    for entry in list_at(body, &["grounding", "generic"]) {
        let Some(record) = entry.as_object() else {
            continue;
        };
        let Some(url) = record.get("url").and_then(Value::as_str) else {
            continue;
        };
        if url.is_empty() {
            continue;
        }
        let Some(snippets) = record.get("snippets").and_then(Value::as_array) else {
            continue;
        };
        let chunks: Vec<&str> = snippets
            .iter()
            .filter_map(Value::as_str)
            .filter(|chunk| !chunk.is_empty())
            .collect();
        if chunks.is_empty() {
            continue;
        }
        let key = super::search::normalized_url(url);
        let joined = chunks.join("\n");
        grounding
            .entry(key)
            .and_modify(|prior: &mut String| {
                prior.push('\n');
                prior.push_str(&joined);
            })
            .or_insert(joined);
    }
    grounding
}

impl SearchProvider for BraveProvider {
    fn slug(&self) -> &'static str {
        "brave"
    }

    fn serve(&self, ask: Option<&MemberAsk>) -> AskServing {
        brave_serving(ask)
    }

    fn search<'a>(
        &'a self,
        query: &'a str,
        ask: Option<&'a MemberAsk>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SearchResult>, String>> + Send + 'a>> {
        boxed(async move {
            let Some(api_key) = self.api_key.as_deref() else {
                return Err(provider_not_configured("brave", "BRAVE_API_KEY"));
            };
            // Brave has no dedicated domain parameter, so domain filters
            // compose site:/-site: operators into q.
            let domains = ask.map(|ask| {
                (
                    ask.include_domains.as_slice(),
                    ask.exclude_domains.as_slice(),
                )
            });
            let mut steered = query.to_owned();
            if let Some((include, exclude)) = domains {
                for domain in include {
                    steered.push_str(" site:");
                    steered.push_str(domain);
                }
                for domain in exclude {
                    steered.push_str(" -site:");
                    steered.push_str(domain);
                }
            }
            let goggles = brave_goggles(ask.and_then(|ask| ask.native.as_ref()))?;
            let freshness = ask.and_then(|ask| ask.since.as_ref()).map(brave_freshness);
            let mut web_url = format!("{}/res/v1/web/search", self.base_url);
            {
                let mut pairs = url::Url::parse(&web_url)
                    .map_err(|_| "brave misconfigured: bad base URL".to_string())?;
                pairs
                    .query_pairs_mut()
                    .append_pair("q", &steered)
                    .append_pair("count", &self.top_n.to_string())
                    .append_pair("text_decorations", "false");
                if let Some(freshness) = &freshness {
                    pairs.query_pairs_mut().append_pair("freshness", freshness);
                }
                if ask.is_some_and(|ask| ask.snippets) {
                    pairs
                        .query_pairs_mut()
                        .append_pair("extra_snippets", "true");
                }
                for goggle in &goggles {
                    pairs.query_pairs_mut().append_pair("goggles", goggle);
                }
                web_url = pairs.to_string();
            }
            let headers = [
                ("accept", "application/json"),
                ("x-subscription-token", api_key),
            ];
            let content = ask.and_then(|ask| ask.content.as_ref());
            let Some(content) = content else {
                let body = request_json(
                    "brave",
                    self.client.get(&web_url).headers(build_headers(&headers)),
                )
                .await?;
                return Ok(normalized_results(
                    list_at(&body, &["web", "results"]),
                    |entry| entry.get("url").and_then(Value::as_str).map(str::to_owned),
                    |entry| {
                        let description = text_of(entry.get("description")).to_owned();
                        let extras: Vec<&str> = entry
                            .get("extra_snippets")
                            .and_then(Value::as_array)
                            .map(|items| {
                                items
                                    .iter()
                                    .filter_map(Value::as_str)
                                    .filter(|part| !part.is_empty())
                                    .collect()
                            })
                            .unwrap_or_default();
                        if extras.is_empty() {
                            return description;
                        }
                        if description.is_empty() {
                            return extras.join(" | ");
                        }
                        format!("{description} | {}", extras.join(" | "))
                    },
                    None,
                    None,
                ));
            };
            // A content ask issues web search and LLM Context in parallel,
            // joining chunks onto SERP rank order by normalized URL.
            let mut context_url = format!("{}/res/v1/llm/context", self.base_url);
            {
                let mut pairs = url::Url::parse(&context_url)
                    .map_err(|_| "brave misconfigured: bad base URL".to_string())?;
                pairs.query_pairs_mut().append_pair("q", &steered);
                if let Some(freshness) = &freshness {
                    pairs.query_pairs_mut().append_pair("freshness", freshness);
                }
                if let Some(budget) = content.budget_tokens {
                    pairs.query_pairs_mut().append_pair(
                        "maximum_number_of_tokens",
                        &brave_context_tokens(budget).to_string(),
                    );
                }
                for goggle in &goggles {
                    pairs.query_pairs_mut().append_pair("goggles", goggle);
                }
                context_url = pairs.to_string();
            }
            let (web_body, context_body) = tokio::join!(
                request_json(
                    "brave",
                    self.client.get(&web_url).headers(build_headers(&headers)),
                ),
                request_json(
                    "brave",
                    self.client
                        .get(&context_url)
                        .headers(build_headers(&headers)),
                )
            );
            let grounding = brave_grounding_of(&context_body?);
            let mut results = normalized_results(
                list_at(&web_body?, &["web", "results"]),
                |entry| entry.get("url").and_then(Value::as_str).map(str::to_owned),
                |entry| text_of(entry.get("description")).to_owned(),
                None,
                None,
            );
            for result in &mut results {
                if let Some(body) = grounding.get(&super::search::normalized_url(&result.url))
                    && !body.is_empty()
                {
                    result.content = Some(body.clone());
                }
            }
            Ok(results)
        })
    }
}

fn build_headers(pairs: &[(&str, &str)]) -> reqwest::header::HeaderMap {
    let mut headers = reqwest::header::HeaderMap::new();
    for (name, value) in pairs {
        if let (Ok(name), Ok(value)) = (
            reqwest::header::HeaderName::from_bytes(name.as_bytes()),
            reqwest::header::HeaderValue::from_str(value),
        ) {
            headers.insert(name, value);
        }
    }
    headers
}

fn exa_serving(ask: Option<&MemberAsk>) -> AskServing {
    let native_type = ask
        .and_then(|ask| ask.native.as_ref())
        .and_then(Value::as_object)
        .and_then(|native| native.get("type"));
    let carries_type = native_type.is_some();
    let escalated = ask
        .and_then(|ask| ask.content.as_ref())
        .is_some_and(|content| content.summaries);
    AskServing {
        mode: if escalated {
            Some("auto".into())
        } else if carries_type {
            Some(match native_type.and_then(Value::as_str) {
                Some(borrowed) => format!("exa:{borrowed}"),
                None => "exa:type".into(),
            })
        } else {
            None
        },
        escalated,
        native_mode: carries_type,
        unmet: if ask.is_some_and(|ask| ask.snippets) {
            vec!["snippets"]
        } else {
            Vec::new()
        },
    }
}

#[derive(Clone)]
struct ExaProvider {
    api_key: Option<String>,
    base_url: String,
    top_n: usize,
    client: reqwest::Client,
}

impl ExaProvider {
    fn new(config: &SearchConfig, client: &reqwest::Client) -> Self {
        Self {
            api_key: config.exa_api_key.clone(),
            base_url: config.exa_base_url.clone(),
            top_n: config.top_result_count,
            client: client.clone(),
        }
    }
}

fn exa_native_ask(native: Option<&Value>) -> Result<(Option<String>, Option<String>), String> {
    let Some(native) = native else {
        return Ok((None, None));
    };
    let Some(object) = native.as_object() else {
        return Ok((None, None));
    };
    for key in object.keys() {
        if key != "type" && key != "category" {
            return Err(native_ask_error(
                "exa",
                &format!("unknown key '{key}' (accepted: type, category)"),
            ));
        }
    }
    let kind = match object.get("type") {
        None => None,
        Some(Value::String(kind)) if kind == "lite" || kind == "auto" || kind == "deep" => {
            Some(kind.clone())
        }
        _ => {
            return Err(native_ask_error(
                "exa",
                "'type' must be one of: lite, auto, deep",
            ));
        }
    };
    let category = match object.get("category") {
        None => None,
        Some(Value::String(category)) if !category.is_empty() => Some(category.clone()),
        _ => {
            return Err(native_ask_error(
                "exa",
                "'category' must be a non-empty string",
            ));
        }
    };
    Ok((kind, category))
}

impl SearchProvider for ExaProvider {
    fn slug(&self) -> &'static str {
        "exa"
    }

    fn serve(&self, ask: Option<&MemberAsk>) -> AskServing {
        exa_serving(ask)
    }

    fn search<'a>(
        &'a self,
        query: &'a str,
        ask: Option<&'a MemberAsk>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SearchResult>, String>> + Send + 'a>> {
        boxed(async move {
            let Some(api_key) = self.api_key.as_deref() else {
                return Err(provider_not_configured("exa", "EXA_API_KEY"));
            };
            let (native_type, category) = exa_native_ask(ask.and_then(|ask| ask.native.as_ref()))?;
            let content = ask.and_then(|ask| ask.content.as_ref());
            let mut body = serde_json::Map::new();
            body.insert("query".into(), Value::String(query.to_owned()));
            body.insert("numResults".into(), Value::from(self.top_n));
            // Lite rejects contents.summary, so a summaries ask escalates to auto.
            body.insert(
                "type".into(),
                Value::String(if content.is_some_and(|content| content.summaries) {
                    "auto".into()
                } else {
                    native_type.unwrap_or_else(|| "lite".into())
                }),
            );
            if let Some(category) = category {
                body.insert("category".into(), Value::String(category));
            }
            if let Some(since) = ask.and_then(|ask| ask.since.as_ref()) {
                body.insert(
                    "startPublishedDate".into(),
                    Value::String(iso_instant(since.start_ms)),
                );
                body.insert(
                    "endPublishedDate".into(),
                    Value::String(iso_instant(since.end_ms)),
                );
            }
            let mut contents = serde_json::Map::new();
            contents.insert("highlights".into(), Value::Bool(true));
            if let Some(content) = content {
                contents.insert("text".into(), Value::Bool(true));
                if content.summaries {
                    contents.insert("summary".into(), serde_json::json!({"query": query}));
                }
            }
            body.insert("contents".into(), Value::Object(contents));
            if let Some(ask) = ask {
                if !ask.include_domains.is_empty() {
                    body.insert(
                        "includeDomains".into(),
                        Value::from(ask.include_domains.clone()),
                    );
                }
                if !ask.exclude_domains.is_empty() {
                    body.insert(
                        "excludeDomains".into(),
                        Value::from(ask.exclude_domains.clone()),
                    );
                }
            }
            let response = request_json(
                "exa",
                self.client
                    .post(format!("{}/search", self.base_url))
                    .headers(build_headers(&[
                        ("accept", "application/json"),
                        ("content-type", "application/json"),
                        ("x-api-key", api_key),
                    ]))
                    .json(&body),
            )
            .await?;
            let summaries = content.is_some_and(|content| content.summaries);
            Ok(normalized_results(
                list_at(&response, &["results"]),
                |entry| entry.get("url").and_then(Value::as_str).map(str::to_owned),
                |entry| {
                    entry
                        .get("highlights")
                        .and_then(Value::as_array)
                        .map(|highlights| {
                            highlights
                                .iter()
                                .filter_map(Value::as_str)
                                .filter(|part| !part.is_empty())
                                .collect::<Vec<_>>()
                                .join(" ")
                        })
                        .unwrap_or_default()
                },
                content.map(|_| "text"),
                summaries.then_some("summary"),
            ))
        })
    }
}

fn firecrawl_serving(ask: Option<&MemberAsk>) -> AskServing {
    let mut unmet = Vec::new();
    if ask.and_then(|ask| ask.native.as_ref()).is_some() {
        unmet.push("native");
    }
    if ask.is_some_and(|ask| ask.snippets) {
        unmet.push("snippets");
    }
    AskServing {
        mode: None,
        escalated: false,
        native_mode: false,
        unmet,
    }
}

fn firecrawl_tbs(since: &super::search::SinceWindow) -> String {
    match since.bucket.as_deref() {
        Some(bucket) => format!("qdr:{}", bucket.get(0..1).unwrap_or("")),
        None => {
            let us_day_of = |ms: i64| {
                let iso = iso_instant(ms);
                format!("{}/{}/{}", &iso[5..7], &iso[8..10], &iso[0..4])
            };
            format!(
                "cdr:1,cd_min:{},cd_max:{}",
                us_day_of(since.start_ms),
                us_day_of(since.end_ms)
            )
        }
    }
}

#[derive(Clone)]
struct FirecrawlProvider {
    api_key: Option<String>,
    base_url: String,
    top_n: usize,
    client: reqwest::Client,
}

impl FirecrawlProvider {
    fn new(config: &SearchConfig, client: &reqwest::Client) -> Self {
        Self {
            api_key: config.firecrawl_api_key.clone(),
            base_url: config.firecrawl_base_url.clone(),
            top_n: config.top_result_count,
            client: client.clone(),
        }
    }
}

impl SearchProvider for FirecrawlProvider {
    fn slug(&self) -> &'static str {
        "firecrawl"
    }

    fn serve(&self, ask: Option<&MemberAsk>) -> AskServing {
        firecrawl_serving(ask)
    }

    fn search<'a>(
        &'a self,
        query: &'a str,
        ask: Option<&'a MemberAsk>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SearchResult>, String>> + Send + 'a>> {
        boxed(async move {
            let Some(api_key) = self.api_key.as_deref() else {
                return Err(provider_not_configured("firecrawl", "FIRECRAWL_API_KEY"));
            };
            let content = ask.and_then(|ask| ask.content.as_ref());
            let mut body = serde_json::Map::new();
            body.insert("query".into(), Value::String(query.to_owned()));
            body.insert("limit".into(), Value::from(self.top_n));
            // includeDomains and excludeDomains are mutually exclusive;
            // include wins when the ask carries both.
            if let Some(ask) = ask {
                if !ask.include_domains.is_empty() {
                    body.insert(
                        "includeDomains".into(),
                        Value::from(ask.include_domains.clone()),
                    );
                } else if !ask.exclude_domains.is_empty() {
                    body.insert(
                        "excludeDomains".into(),
                        Value::from(ask.exclude_domains.clone()),
                    );
                }
                if let Some(since) = ask.since.as_ref() {
                    body.insert("tbs".into(), Value::String(firecrawl_tbs(since)));
                }
            }
            if let Some(content) = content {
                let mut formats = vec![Value::String("markdown".into())];
                if content.summaries {
                    formats.push(Value::String("summary".into()));
                }
                body.insert(
                    "scrapeOptions".into(),
                    serde_json::json!({"formats": formats}),
                );
            }
            let response = request_json(
                "firecrawl",
                self.client
                    .post(format!("{}/v2/search", self.base_url))
                    .headers(build_headers(&[
                        ("accept", "application/json"),
                        ("content-type", "application/json"),
                        ("authorization", &format!("Bearer {api_key}")),
                    ]))
                    .json(&body),
            )
            .await?;
            let summaries = content.is_some_and(|content| content.summaries);
            Ok(normalized_results(
                list_at(&response, &["data", "web"]),
                |entry| entry.get("url").and_then(Value::as_str).map(str::to_owned),
                |entry| text_of(entry.get("description")).to_owned(),
                content.map(|_| "markdown"),
                summaries.then_some("summary"),
            ))
        })
    }
}

fn octen_serving(ask: Option<&MemberAsk>) -> AskServing {
    let selection = ask
        .and_then(|ask| ask.native.as_ref())
        .and_then(Value::as_object)
        .and_then(|native| native.get("mode"));
    let carries = match selection.and_then(Value::as_str) {
        Some("pulse") | Some("broad") => selection.and_then(Value::as_str).unwrap_or("web"),
        _ => "web",
    };
    let mut unmet = Vec::new();
    if ask.is_some_and(|ask| ask.snippets) {
        unmet.push("snippets");
    }
    if carries != "web" {
        if ask.and_then(|ask| ask.since.as_ref()).is_some() {
            unmet.push("since");
        }
        if ask.is_some_and(|ask| !ask.include_domains.is_empty() || !ask.exclude_domains.is_empty())
        {
            unmet.push("domains");
        }
    }
    AskServing {
        mode: selection.map(|selection| match selection.as_str() {
            Some(mode) => format!("octen:{mode}"),
            None => "octen:mode".into(),
        }),
        escalated: false,
        native_mode: selection.is_some(),
        unmet,
    }
}

fn octen_native_mode(native: Option<&Value>) -> Result<&str, String> {
    let Some(native) = native else {
        return Ok("web");
    };
    let Some(object) = native.as_object() else {
        return Ok("web");
    };
    for key in object.keys() {
        if key != "mode" {
            return Err(native_ask_error(
                "octen",
                &format!("unknown key '{key}' (accepted: mode)"),
            ));
        }
    }
    match object.get("mode") {
        None => Ok("web"),
        Some(Value::String(mode)) if mode == "web" || mode == "pulse" || mode == "broad" => {
            Ok(mode.as_str())
        }
        _ => Err(native_ask_error(
            "octen",
            "'mode' must be one of: pulse, web, broad",
        )),
    }
}

pub fn octen_full_content_ask(content: &ContentAsk) -> Value {
    match content.budget_tokens {
        None => serde_json::json!({"enable": true}),
        Some(budget) => {
            serde_json::json!({"enable": true, "max_tokens": budget.clamp(100, 100_000)})
        }
    }
}

fn absolute_url(url: Option<&Value>) -> Option<String> {
    let url = url.and_then(Value::as_str)?;
    if url.is_empty() {
        return None;
    }
    if url.contains("://") || url.starts_with("//") {
        return Some(if url.starts_with("//") {
            format!("https:{url}")
        } else {
            url.to_owned()
        });
    }
    if let Some(first) = url.split(':').next()
        && first
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || "+.-".contains(character))
        && !first.is_empty()
    {
        // A scheme-looking prefix without `://` still counts as absolute.
        return Some(url.to_owned());
    }
    Some(format!("https://{url}"))
}

#[derive(Clone)]
struct OctenProvider {
    api_key: Option<String>,
    base_url: String,
    top_n: usize,
    client: reqwest::Client,
}

impl OctenProvider {
    fn new(config: &SearchConfig, client: &reqwest::Client) -> Self {
        Self {
            api_key: config.octen_api_key.clone(),
            base_url: config.octen_base_url.clone(),
            top_n: config.top_result_count,
            client: client.clone(),
        }
    }
}

impl SearchProvider for OctenProvider {
    fn slug(&self) -> &'static str {
        "octen"
    }

    fn serve(&self, ask: Option<&MemberAsk>) -> AskServing {
        octen_serving(ask)
    }

    fn search<'a>(
        &'a self,
        query: &'a str,
        ask: Option<&'a MemberAsk>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SearchResult>, String>> + Send + 'a>> {
        boxed(async move {
            let Some(api_key) = self.api_key.as_deref() else {
                return Err(provider_not_configured("octen", "OCTEN_API_KEY"));
            };
            let mode = octen_native_mode(ask.and_then(|ask| ask.native.as_ref()))?;
            let authorization = format!("Bearer {api_key}");
            let headers = || {
                build_headers(&[
                    ("accept", "application/json"),
                    ("content-type", "application/json"),
                    ("authorization", authorization.as_str()),
                ])
            };
            let content = ask.and_then(|ask| ask.content.as_ref());
            if mode == "pulse" {
                // Pulse caps count at 10 and takes a pinned lite body; a
                // content ask rides the web wire only, never pulse.
                let body = request_json(
                    "octen",
                    self.client
                        .post(format!("{}/pulse-search", self.base_url))
                        .headers(headers())
                        .json(&serde_json::json!({
                            "query": query,
                            "count": self.top_n.min(10),
                            "mode": "lite",
                        })),
                )
                .await?;
                return Ok(normalized_results(
                    list_at(&body, &["data", "results"]),
                    |entry| absolute_url(entry.get("url")),
                    |entry| text_of(entry.get("highlight")).to_owned(),
                    None,
                    None,
                ));
            }
            if mode == "broad" {
                // Broad returns per-subquery groups without ranking, so fuse.
                let body = request_json(
                    "octen",
                    self.client
                        .post(format!("{}/broad-search", self.base_url))
                        .headers(headers())
                        .json(&serde_json::json!({
                            "query": query,
                            "search_options": {"count": self.top_n, "highlight": {"enable": true}},
                        })),
                )
                .await?;
                let groups: Vec<Vec<SearchResult>> = list_at(&body, &["data", "search_results"])
                    .into_iter()
                    .map(|group| {
                        normalized_results(
                            list_at(group, &["results"]),
                            |entry| entry.get("url").and_then(Value::as_str).map(str::to_owned),
                            |entry| text_of(entry.get("highlight")).to_owned(),
                            None,
                            None,
                        )
                    })
                    .collect();
                let lists: Vec<Vec<(String, usize)>> = groups
                    .iter()
                    .map(|results| {
                        results
                            .iter()
                            .map(|result| (result.url.clone(), result.rank))
                            .collect()
                    })
                    .collect();
                let fused_urls: HashMap<String, &SearchResult> = HashMap::new();
                let _ = fused_urls;
                let order: HashMap<String, SearchResult> =
                    groups
                        .into_iter()
                        .flatten()
                        .fold(HashMap::new(), |mut best, result| {
                            let key = super::search::normalized_url(&result.url);
                            let replace = match best.get(&key) {
                                None => true,
                                Some(current) => result.rank < current.rank,
                            };
                            if replace {
                                best.insert(key, result);
                            }
                            best
                        });
                return Ok(super::search::rrf_fuse(&lists, self.top_n)
                    .into_iter()
                    .filter_map(|(url, rank)| {
                        order
                            .get(&super::search::normalized_url(&url))
                            .map(|result| {
                                SearchResult::from_parts(
                                    rank,
                                    result.title.clone(),
                                    result.url.clone(),
                                    result.snippet.clone(),
                                    None,
                                    None,
                                )
                            })
                    })
                    .collect());
            }
            let mut body = serde_json::Map::new();
            body.insert("query".into(), Value::String(query.to_owned()));
            body.insert("count".into(), Value::from(self.top_n));
            body.insert("highlight".into(), serde_json::json!({"enable": true}));
            if let Some(content) = content {
                body.insert("full_content".into(), octen_full_content_ask(content));
            }
            if let Some(ask) = ask {
                if !ask.include_domains.is_empty() {
                    body.insert(
                        "include_domains".into(),
                        Value::from(ask.include_domains.clone()),
                    );
                }
                if !ask.exclude_domains.is_empty() {
                    body.insert(
                        "exclude_domains".into(),
                        Value::from(ask.exclude_domains.clone()),
                    );
                }
                if let Some(since) = ask.since.as_ref() {
                    body.insert(
                        "start_time".into(),
                        Value::String(iso_instant(since.start_ms)),
                    );
                    body.insert("end_time".into(), Value::String(iso_instant(since.end_ms)));
                }
            }
            let response = request_json(
                "octen",
                self.client
                    .post(format!("{}/search", self.base_url))
                    .headers(headers())
                    .json(&body),
            )
            .await?;
            Ok(normalized_results(
                list_at(&response, &["data", "results"]),
                |entry| entry.get("url").and_then(Value::as_str).map(str::to_owned),
                |entry| text_of(entry.get("highlight")).to_owned(),
                content.map(|_| "full_content"),
                None,
            ))
        })
    }
}
