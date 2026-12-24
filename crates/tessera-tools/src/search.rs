//! The search ring (T12): provider selection, the content-ask gate, and
//! whole-result admission over a min-composition budget.
//!
//! Source parity: `generation/search/search.ts` (ladder, ask, fusion,
//! budget, since parsing), `generation/toolset/toolset.ts` (bind + execute),
//! and `generation/toolset/report.ts` content shapes. Providers live in
//! `super::search_providers`; the tool loop (T11) binds through
//! [`bind_search`] and executes through [`execute_search`].

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::future::join_all;
use serde_json::{Map, Value, json};
use tokio_util::sync::CancellationToken;

use super::search_providers::ProviderRegistry;
use tessera_core::envelope::{Envelope, SearchAsk as EnvelopeAsk};
use tessera_core::tools::{CallOutcome, error_observation};

/// Provider slugs in the operator default order. A push naming no provider
/// searches them in this order.
pub const IMPLEMENTED_PROVIDERS: &[&str] = &["brave", "exa", "firecrawl", "octen"];

/// Cap on one provider HTTP body; over it the member errors, never truncates.
pub const SEARCH_MAX_RESPONSE_BYTES: u64 = 2 * 1024 * 1024;

/// Fixed cap on either domain list; over it the bind trims with one WARN.
pub const DOMAIN_ASK_CAP: usize = 100;

/// The operator knobs the search ring binds against.
#[derive(Clone)]
pub struct SearchConfig {
    pub tool_timeout_ms: u64,
    pub top_result_count: usize,
    pub provider_allowlist: Vec<String>,
    pub content_gate: bool,
    pub content_token_ceiling: Option<u64>,
    pub brave_api_key: Option<String>,
    pub brave_base_url: String,
    pub exa_api_key: Option<String>,
    pub exa_base_url: String,
    pub firecrawl_api_key: Option<String>,
    pub firecrawl_base_url: String,
    pub octen_api_key: Option<String>,
    pub octen_base_url: String,
}

impl SearchConfig {
    /// Whether `slug` has a non-blank API key configured on the worker.
    pub fn has_provider_key(&self, slug: &str) -> bool {
        let key = match slug {
            "brave" => self.brave_api_key.as_deref(),
            "exa" => self.exa_api_key.as_deref(),
            "firecrawl" => self.firecrawl_api_key.as_deref(),
            "octen" => self.octen_api_key.as_deref(),
            _ => None,
        };
        key.is_some_and(|k| !k.trim().is_empty())
    }

    /// Allowed, implemented providers that have a non-blank API key
    /// configured, in operator allowlist order.
    pub fn configured_providers(&self) -> Vec<String> {
        self.provider_allowlist
            .iter()
            .filter(|slug| {
                IMPLEMENTED_PROVIDERS.contains(&slug.as_str()) && self.has_provider_key(slug)
            })
            .cloned()
            .collect()
    }
}

impl std::fmt::Debug for SearchConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SearchConfig")
            .field("tool_timeout_ms", &self.tool_timeout_ms)
            .field("top_result_count", &self.top_result_count)
            .field("provider_allowlist", &self.provider_allowlist)
            .field("content_gate", &self.content_gate)
            .field("content_token_ceiling", &self.content_token_ceiling)
            .field(
                "brave_api_key",
                &self.brave_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("brave_base_url", &self.brave_base_url)
            .field(
                "exa_api_key",
                &self.exa_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("exa_base_url", &self.exa_base_url)
            .field(
                "firecrawl_api_key",
                &self.firecrawl_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("firecrawl_base_url", &self.firecrawl_base_url)
            .field(
                "octen_api_key",
                &self.octen_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("octen_base_url", &self.octen_base_url)
            .finish()
    }
}

/// One rung of the resolved ladder: a single provider or a merge tier.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LadderEntry {
    Single(String),
    Tier(Vec<String>),
}

impl LadderEntry {
    fn slugs(&self) -> Vec<&str> {
        match self {
            LadderEntry::Single(slug) => vec![slug.as_str()],
            LadderEntry::Tier(tier) => tier.iter().map(String::as_str).collect(),
        }
    }
}

/// The envelope's `content` ask: page bodies riding search results.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ContentAsk {
    pub summaries: bool,
    pub budget_tokens: Option<u64>,
}

impl ContentAsk {
    /// The push's ask composes with the operator ceiling by minimum; either
    /// side unbounded leaves the other.
    pub fn effective_budget(&self, ceiling: Option<u64>) -> Option<u64> {
        match (self.budget_tokens, ceiling) {
            (Some(asked), Some(cap)) => Some(asked.min(cap)),
            (Some(asked), None) => Some(asked),
            (None, Some(cap)) => Some(cap),
            (None, None) => None,
        }
    }
}

/// One natural-bucket window naming when a result is fresh from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SinceWindow {
    pub bucket: Option<String>,
    pub start_ms: i64,
    pub end_ms: i64,
}

/// The push's resolved ask: every live member after the bind's drops.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResolvedAsk {
    pub content: Option<ContentAsk>,
    pub since: Option<SinceWindow>,
    pub include_domains: Vec<String>,
    pub exclude_domains: Vec<String>,
    pub snippets: bool,
    pub native: Map<String, Value>,
}

/// The per-provider slice of a resolved ask.
#[derive(Clone, Debug, Default)]
pub struct MemberAsk {
    pub content: Option<ContentAsk>,
    pub since: Option<SinceWindow>,
    pub include_domains: Vec<String>,
    pub exclude_domains: Vec<String>,
    pub snippets: bool,
    pub native: Option<Value>,
}

impl ResolvedAsk {
    fn member_ask(&self, slug: &str) -> MemberAsk {
        MemberAsk {
            content: self.content.clone(),
            since: self.since.clone(),
            include_domains: self.include_domains.clone(),
            exclude_domains: self.exclude_domains.clone(),
            snippets: self.snippets,
            native: self.native.get(slug).cloned(),
        }
    }
}

/// Ask features, named for reports and skip reasons.
pub mod feature {
    pub const CONTENT: &str = "content";
    pub const SINCE: &str = "since";
    pub const DOMAINS: &str = "domains";
    pub const SNIPPETS: &str = "snippets";
    pub const NATIVE: &str = "native";
}

/// What a provider declares it can serve for one member ask.
#[derive(Clone, Debug, Default)]
pub struct AskServing {
    pub mode: Option<String>,
    pub escalated: bool,
    pub native_mode: bool,
    pub unmet: Vec<&'static str>,
}

/// One provider's own capability check. Object-safe: the async search rides
/// a boxed future so the registry can hold every provider behind one trait.
pub trait SearchProvider: Send + Sync {
    fn slug(&self) -> &'static str;
    fn serve(&self, ask: Option<&MemberAsk>) -> AskServing;
    fn search<'a>(
        &'a self,
        query: &'a str,
        ask: Option<&'a MemberAsk>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<SearchResult>, String>> + Send + 'a>>;
}

/// One normalized provider hit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchResult {
    pub rank: usize,
    pub title: String,
    pub url: String,
    pub snippet: String,
    pub content: Option<String>,
    pub summary: Option<String>,
}

impl SearchResult {
    fn to_value(&self) -> Value {
        let mut result = Map::new();
        result.insert("rank".into(), json!(self.rank));
        result.insert("title".into(), json!(self.title));
        result.insert("url".into(), json!(self.url));
        result.insert("snippet".into(), json!(self.snippet));
        if let Some(content) = &self.content {
            result.insert("content".into(), json!(content));
        }
        if let Some(summary) = &self.summary {
            result.insert("summary".into(), json!(summary));
        }
        Value::Object(result)
    }
}

/// One fused tier hit, carrying the winning member's identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FusedSearchResult {
    pub rank: usize,
    pub title: String,
    pub url: String,
    pub snippet: String,
    pub provider: String,
    pub content: Option<String>,
    pub summary: Option<String>,
}

impl FusedSearchResult {
    fn to_value(&self) -> Value {
        let mut result = Map::new();
        result.insert("rank".into(), json!(self.rank));
        result.insert("title".into(), json!(self.title));
        result.insert("url".into(), json!(self.url));
        result.insert("snippet".into(), json!(self.snippet));
        result.insert("provider".into(), json!(self.provider));
        if let Some(content) = &self.content {
            result.insert("content".into(), json!(content));
        }
        if let Some(summary) = &self.summary {
            result.insert("summary".into(), json!(summary));
        }
        Value::Object(result)
    }
}

/// The bound tool one push searches through: the ladder, the resolved ask,
/// and the min-composed content budget.
#[derive(Clone, Debug)]
pub struct BoundSearch {
    pub with_content: bool,
    pub content_budget: Option<u64>,
    pub ladder: Vec<LadderEntry>,
    pub ask: Option<ResolvedAsk>,
}

/// One bind-time warning. Returned as data so the caller logs it once and
/// tests assert the count; never blown into the model turn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BindWarning {
    pub code: &'static str,
    pub message: String,
}

impl BindWarning {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// Emit the bind warnings on the tracing log: one line per warning.
pub fn log_bind_warnings(warnings: &[BindWarning]) {
    for warning in warnings {
        log::warn!(code = warning.code; "{}", warning.message);
    }
}

impl From<&EnvelopeAsk> for ParsedPreference {
    fn from(ask: &EnvelopeAsk) -> Self {
        ParsedPreference {
            provider: ask.provider.clone().map(|entries| {
                entries
                    .into_iter()
                    .map(|entry| match entry {
                        tessera_core::envelope::SearchEntry::Single(slug) => {
                            PreferenceEntry::Single(slug)
                        }
                        tessera_core::envelope::SearchEntry::Tier(tier) => {
                            PreferenceEntry::Tier(tier)
                        }
                    })
                    .collect()
            }),
            content: ask.content.clone().map(|content| ContentAsk {
                summaries: content.summaries,
                budget_tokens: content.budget_tokens,
            }),
            since: ask.since.clone(),
            include_domains: ask.include_domains.clone(),
            exclude_domains: ask.exclude_domains.clone(),
            snippets: ask.snippets,
            native: ask.native.clone(),
        }
    }
}

#[derive(Clone, Debug, Default)]
struct ParsedPreference {
    provider: Option<Vec<PreferenceEntry>>,
    content: Option<ContentAsk>,
    since: Option<String>,
    include_domains: Vec<String>,
    exclude_domains: Vec<String>,
    snippets: bool,
    native: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PreferenceEntry {
    Single(String),
    Tier(Vec<String>),
}

/// Resolve the push's provider preference against the operator allowlist.
/// Misses filter out and report; an unset preference searches the allowlist
/// in order.
pub fn resolve_search_ladder(
    config: &SearchConfig,
    search: Option<&EnvelopeAsk>,
) -> (Vec<LadderEntry>, Vec<String>) {
    let allowed: HashSet<&str> = config
        .provider_allowlist
        .iter()
        .map(String::as_str)
        .collect();
    let preference: Option<Vec<PreferenceEntry>> = search
        .map(ParsedPreference::from)
        .and_then(|parsed| parsed.provider);
    let Some(entries) = preference else {
        return (
            config
                .provider_allowlist
                .iter()
                .filter(|slug| IMPLEMENTED_PROVIDERS.contains(&slug.as_str()))
                .map(|slug| LadderEntry::Single(slug.clone()))
                .collect(),
            Vec::new(),
        );
    };
    let mut ladder = Vec::new();
    let mut misses = Vec::new();
    for entry in entries {
        match entry {
            PreferenceEntry::Single(slug) => {
                if allowed.contains(slug.as_str()) {
                    ladder.push(LadderEntry::Single(slug));
                } else {
                    misses.push(slug);
                }
            }
            PreferenceEntry::Tier(tier) => {
                let mut kept = Vec::new();
                for slug in tier {
                    if allowed.contains(slug.as_str()) {
                        kept.push(slug);
                    } else {
                        misses.push(slug);
                    }
                }
                if !kept.is_empty() {
                    ladder.push(LadderEntry::Tier(kept));
                }
            }
        }
    }
    (ladder, misses)
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct SinceComponents {
    years: i64,
    months: i64,
    weeks: i64,
    days: i64,
    hours: i64,
    minutes: i64,
    seconds: i64,
}

fn since_shorthand(since: &str) -> Option<SinceComponents> {
    let zeros = SinceComponents {
        years: 0,
        months: 0,
        weeks: 0,
        days: 0,
        hours: 0,
        minutes: 0,
        seconds: 0,
    };
    let (digits, unit) = since.split_at_checked(since.len().checked_sub(1)?)?;
    if unit != "h" && unit != "d" {
        return None;
    }
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let count: i64 = digits.parse().ok()?;
    if unit == "h" {
        Some(SinceComponents {
            hours: count,
            ..zeros
        })
    } else {
        Some(SinceComponents {
            days: count,
            ..zeros
        })
    }
}

fn take_count(rest: &str, unit: u8) -> Option<(i64, &str)> {
    let digits: String = rest
        .bytes()
        .take_while(u8::is_ascii_digit)
        .map(char::from)
        .collect();
    if digits.is_empty() {
        return None;
    }
    let tail = &rest[digits.len()..];
    if tail.as_bytes().first() != Some(&unit) {
        return None;
    }
    Some((digits.parse().ok()?, &tail[1..]))
}

/// Parse `P1Y2M3W4DT5H6M7S` exactly: fixed unit order, no decimals, no
/// stray `T`, at least one component present.
fn since_iso(since: &str) -> Option<SinceComponents> {
    let body = since.strip_prefix('P')?;
    if body.is_empty() {
        return None;
    }
    let (date, time) = match body.split_once('T') {
        Some((date, time)) => {
            if time.is_empty()
                || !time
                    .bytes()
                    .next()
                    .is_some_and(|byte| byte.is_ascii_digit())
            {
                return None;
            }
            (date, Some(time))
        }
        None => (body, None),
    };
    let mut rest = date;
    let mut components = SinceComponents {
        years: 0,
        months: 0,
        weeks: 0,
        days: 0,
        hours: 0,
        minutes: 0,
        seconds: 0,
    };
    let mut seen = false;
    for (unit, slot) in [
        (b'Y', &mut components.years),
        (b'M', &mut components.months),
        (b'W', &mut components.weeks),
        (b'D', &mut components.days),
    ] {
        if let Some((count, tail)) = take_count(rest, unit) {
            *slot = count;
            rest = tail;
            seen = true;
        }
    }
    if let Some(time) = time {
        rest = time;
        for (unit, slot) in [
            (b'H', &mut components.hours),
            (b'M', &mut components.minutes),
            (b'S', &mut components.seconds),
        ] {
            if let Some((count, tail)) = take_count(rest, unit) {
                *slot = count;
                rest = tail;
                seen = true;
            }
        }
    }
    if !rest.is_empty() || !seen {
        return None;
    }
    Some(components)
}

fn since_components_of(since: &str) -> Option<SinceComponents> {
    since_shorthand(since).or_else(|| since_iso(since))
}

fn since_bucket_of(components: SinceComponents) -> Option<String> {
    let counts = [
        components.years,
        components.months,
        components.weeks,
        components.days,
        components.hours,
        components.minutes,
        components.seconds,
    ];
    if counts.iter().filter(|value| **value > 0).count() != 1 {
        return None;
    }
    if components.hours == 1 {
        return Some("hour".into());
    }
    if components.days == 1 || components.hours == 24 {
        return Some("day".into());
    }
    if components.weeks == 1 || components.days == 7 || components.hours == 168 {
        return Some("week".into());
    }
    if components.months == 1 {
        return Some("month".into());
    }
    if components.years == 1 {
        return Some("year".into());
    }
    None
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        _ => {
            if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) {
                29
            } else {
                28
            }
        }
    }
}

const MINUTE_MS: i64 = 60_000;
const HOUR_MS: i64 = 3_600_000;
const DAY_MS: i64 = 86_400_000;
const WEEK_MS: i64 = 7 * DAY_MS;

/// Shift calendar months/years calendar-wise, clamping the day to the target
/// month's end so March 31 minus one month lands Feb 28, never March 2.
fn since_window_of(components: SinceComponents, now_ms: i64) -> Option<SinceWindow> {
    let mut start_ms = now_ms;
    if components.years > 0 || components.months > 0 {
        let seconds = now_ms.div_euclid(1000);
        let millis = now_ms.rem_euclid(1000);
        let days = seconds.div_euclid(86_400);
        let day_seconds = seconds.rem_euclid(86_400);
        let (year, month, day) = civil_from_days(days)?;
        let index =
            year as i64 * 12 + (month as i64 - 1) - components.years * 12 - components.months;
        let target_year = index.div_euclid(12) as i32;
        let target_month = (index.rem_euclid(12) + 1) as u32;
        if !(-999_999..=999_999).contains(&target_year) {
            return None;
        }
        let target_day = day.min(days_in_month(target_year, target_month));
        start_ms = days_from_civil(target_year, target_month, target_day)? * 86_400 * 1000
            + day_seconds * 1000
            + millis;
    }
    let shift = components
        .weeks
        .checked_mul(WEEK_MS)?
        .checked_add(components.days.checked_mul(DAY_MS)?)?
        .checked_add(components.hours.checked_mul(HOUR_MS)?)?
        .checked_add(components.minutes.checked_mul(MINUTE_MS)?)?
        .checked_add(components.seconds.checked_mul(1000)?)?;
    let start = start_ms.checked_sub(shift)?;
    Some(SinceWindow {
        bucket: None,
        start_ms: start,
        end_ms: now_ms,
    })
}

/// Howard Hinnant's civil-day algorithms, valid across the proleptic range.
fn civil_from_days(days: i64) -> Option<(i32, u32, u32)> {
    let era = days.div_euclid(146_097);
    let doe = days.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    year += i64::from(month <= 2);
    Some((i32::try_from(year).ok()?, month, day))
}

fn days_from_civil(year: i32, month: u32, day: u32) -> Option<i64> {
    if month == 0 || month > 12 || day == 0 || day > days_in_month(year, month) {
        return None;
    }
    let adjusted = i64::from(year) - i64::from(month <= 2);
    let era = adjusted.div_euclid(400);
    let yoe = adjusted.rem_euclid(400);
    let mp = i64::from((month + 9) % 12);
    let doy = (153 * mp + 2) / 5 + i64::from(day) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

/// Parse a duration the `since` ask accepts: `Nh`/`Nd` shorthand or an
/// ISO-8601 duration. Anything else is unparseable: dropped with one WARN.
pub fn parse_since_duration(since: &str, now_ms: i64) -> Option<SinceWindow> {
    let components = since_components_of(since)?;
    let mut window = since_window_of(components, now_ms)?;
    window.bucket = since_bucket_of(components);
    Some(window)
}

/// Resolve the push's ask against the ladder: `since` parses (else drops
/// with a flag), `native` entries off the ladder are dead weight, and an
/// empty composition resolves to no ask.
pub fn resolve_search_ask(
    search: &EnvelopeAsk,
    ladder: &[LadderEntry],
    now_ms: i64,
) -> (Option<ResolvedAsk>, Vec<String>, bool) {
    let parsed = ParsedPreference::from(search);
    let in_ladder: HashSet<&str> = ladder.iter().flat_map(LadderEntry::slugs).collect();
    let mut dead_weight = Vec::new();
    let mut native = Map::new();
    for (slug, value) in &parsed.native {
        if in_ladder.contains(slug.as_str()) {
            native.insert(slug.clone(), value.clone());
        } else {
            dead_weight.push(slug.clone());
        }
    }
    let since = parsed
        .since
        .as_deref()
        .and_then(|since| parse_since_duration(since, now_ms));
    let since_dropped = parsed.since.is_some() && since.is_none();
    let live = parsed.content.is_some()
        || since.is_some()
        || !parsed.include_domains.is_empty()
        || !parsed.exclude_domains.is_empty()
        || parsed.snippets
        || !native.is_empty();
    let ask = live.then(|| ResolvedAsk {
        content: parsed.content,
        since,
        include_domains: parsed.include_domains,
        exclude_domains: parsed.exclude_domains,
        snippets: parsed.snippets,
        native,
    });
    (ask, dead_weight, since_dropped)
}

/// The ask features riding one resolved ask, for reports and skip reasons.
pub fn asked_features(ask: &ResolvedAsk) -> Vec<&'static str> {
    let mut features = Vec::new();
    if ask.content.is_some() {
        features.push(feature::CONTENT);
    }
    if ask.since.is_some() {
        features.push(feature::SINCE);
    }
    if !ask.include_domains.is_empty() || !ask.exclude_domains.is_empty() {
        features.push(feature::DOMAINS);
    }
    if ask.snippets {
        features.push(feature::SNIPPETS);
    }
    if !ask.native.is_empty() {
        features.push(feature::NATIVE);
    }
    features
}

/// One provider's serving for the resolved ask: unmet names what it cannot do.
pub fn serving_of(provider: &dyn SearchProvider, ask: Option<&ResolvedAsk>) -> AskServing {
    match ask {
        None => AskServing::default(),
        Some(ask) => {
            let member = ask.member_ask(provider.slug());
            provider.serve(Some(&member))
        }
    }
}

/// Whether one ladder entry can serve the resolved ask. Native modes ride
/// flat entries only, never inside a merge tier.
pub fn entry_serves_ask(
    registry: &ProviderRegistry,
    entry: &LadderEntry,
    ask: Option<&ResolvedAsk>,
) -> bool {
    if ask.is_none() {
        return true;
    }
    let tier = matches!(entry, LadderEntry::Tier(_));
    entry.slugs().iter().any(|slug| {
        let Some(provider) = registry.get(*slug) else {
            return false;
        };
        let serving = serving_of(provider.as_ref(), ask);
        if !serving.unmet.is_empty() {
            return false;
        }
        !(tier && serving.native_mode)
    })
}

/// Preserve path and query so distinct resources never over-fuse.
pub fn normalized_url(url: &str) -> String {
    let Ok(mut parsed) = url::Url::parse(url) else {
        return url.to_owned();
    };
    if parsed.scheme() != "http" && parsed.scheme() != "https" {
        return url.to_owned();
    }
    let _ = parsed.set_username("");
    let _ = parsed.set_password(None);
    parsed.set_fragment(None);
    let host = parsed.host_str().unwrap_or_default().to_lowercase();
    if host.is_empty() {
        return url.to_owned();
    }
    let port = parsed.port();
    let default_port = if parsed.scheme() == "http" {
        Some(80)
    } else {
        Some(443)
    };
    if port == default_port {
        let _ = parsed.set_port(None);
    }
    let _ = parsed.set_host(Some(&host));
    parsed.to_string()
}

const RRF_K: f64 = 60.0;

/// Reciprocal rank fusion: URL-normalized duplicates sum `1 / (60 + rank)`,
/// metadata comes from the strictly best-ranked contributor, and the fused
/// list caps at `top_n` with ranks re-based from 1.
pub fn rrf_fuse(entries: &[Vec<(String, usize)>], top_n: usize) -> Vec<(String, usize)> {
    let mut scored: HashMap<String, (f64, usize, usize)> = HashMap::new();
    for (list_index, list) in entries.iter().enumerate() {
        for (url, rank) in list {
            let key = normalized_url(url);
            let contribution = 1.0 / (RRF_K + *rank as f64);
            match scored.get_mut(&key) {
                Some(slot) => {
                    slot.0 += contribution;
                    if (*rank, list_index) < (slot.1, slot.2) {
                        slot.1 = *rank;
                        slot.2 = list_index;
                    }
                }
                None => {
                    scored.insert(key, (contribution, *rank, list_index));
                }
            }
        }
    }
    let mut fused: Vec<(String, f64, usize)> = scored
        .into_iter()
        .map(|(url, (score, _, _))| (url, score, 0))
        .collect();
    fused.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    fused
        .into_iter()
        .take(top_n)
        .enumerate()
        .map(|(index, (url, _, _))| (url, index + 1))
        .collect()
}

/// Fuse one merge tier's member lists, carrying the winning member's
/// identity on each hit.
pub fn fuse_tier_results(
    members: &[(&str, Vec<SearchResult>)],
    top_n: usize,
) -> Vec<FusedSearchResult> {
    let lists: Vec<Vec<(String, usize)>> = members
        .iter()
        .map(|(_, results)| {
            results
                .iter()
                .map(|result| (result.url.clone(), result.rank))
                .collect()
        })
        .collect();
    let order: HashMap<String, (&str, &SearchResult)> = members
        .iter()
        .flat_map(|(slug, results)| {
            results
                .iter()
                .map(|result| (normalized_url(&result.url), (*slug, result)))
        })
        .fold(HashMap::new(), |mut best, (key, candidate)| {
            let replace = match best.get(&key) {
                None => true,
                Some((_, current)) => candidate.1.rank < current.rank,
            };
            if replace {
                best.insert(key, candidate);
            }
            best
        });
    // Ties between members break toward the earlier list; the fold keeps the
    // strictly best rank, so ties keep the first member's entry.
    rrf_fuse(&lists, top_n)
        .into_iter()
        .filter_map(|(url, rank)| {
            order
                .get(&normalized_url(&url))
                .map(|(slug, result)| FusedSearchResult {
                    rank,
                    title: result.title.clone(),
                    url: result.url.clone(),
                    snippet: result.snippet.clone(),
                    provider: (*slug).to_owned(),
                    content: result.content.clone(),
                    summary: result.summary.clone(),
                })
        })
        .collect()
}

fn estimate_tokens(body: &str) -> u64 {
    body.chars().count().div_ceil(4) as u64
}

/// Admit full bodies in rank order at ~4 chars per token. The first body
/// over the remaining budget closes admission for every lower-ranked result;
/// bodies drop whole, never truncated mid-body.
pub fn apply_content_budget(
    results: Vec<SearchResult>,
    budget_tokens: Option<u64>,
) -> Vec<SearchResult> {
    let Some(mut remaining) = budget_tokens else {
        return results;
    };
    let mut open = true;
    results
        .into_iter()
        .map(|mut result| {
            if result.content.is_some() && open {
                let estimate = result.content.as_deref().map(estimate_tokens).unwrap_or(0);
                if estimate <= remaining {
                    remaining -= estimate;
                } else {
                    open = false;
                    result.content = None;
                }
            } else if result.content.is_some() {
                result.content = None;
            }
            result
        })
        .collect()
}

/// The `web_search` tool definition. The content variant teaches page bodies;
/// the snippet variant teaches links and snippets only.
pub fn search_tool_definition(with_content: bool) -> Value {
    let description = if with_content {
        "Search the live web for current information — recent events, fresh facts, or specific lookups that may postdate your training. Call it with one focused query when the question genuinely needs fresh or verifiable sources; for chat, common knowledge, or anything you already know, answer directly without searching. Results are ranked links and snippets, and this push asked for page contents: a result may carry the page's own markdown body in its `content` member (a distilled `summary` member beside it) — quote page bodies from those members, rely only on what results state, and say plainly when they do not answer the question."
    } else {
        "Search the live web for current information — recent events, fresh facts, or specific lookups that may postdate your training. Call it with one focused query when the question genuinely needs fresh or verifiable sources; for chat, common knowledge, or anything you already know, answer directly without searching. Results are ranked links and snippets, never page contents: rely only on what they state, and say plainly when they do not answer the question."
    };
    json!({
        "type": "function",
        "function": {
            "name": "web_search",
            "description": description,
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "One focused web search query."}
                },
                "required": ["query"],
                "additionalProperties": false,
            },
        },
    })
}

/// Bind the push's search selection: an unset `search` field binds snippet
/// search across allowed, implemented providers with a non-blank API key in
/// allowlist order, `provider: []` unbinds without warnings even when other
/// fields are set, and explicit asks run allowlist filtering, ask resolution,
/// the content gate, the domain cap, and per-entry capability checks. `None`
/// soft-unbinds the tool for the push; the reply still delivers.
pub fn bind_search(
    config: &SearchConfig,
    envelope: &Envelope,
    now_ms: i64,
) -> (Option<BoundSearch>, Vec<BindWarning>) {
    let mut warnings = Vec::new();
    let search = envelope.search();
    let Some(search) = search.as_ref() else {
        let configured = config.configured_providers();
        if configured.is_empty() {
            return (None, warnings);
        }
        return (
            Some(BoundSearch {
                with_content: false,
                content_budget: None,
                ladder: configured.into_iter().map(LadderEntry::Single).collect(),
                ask: None,
            }),
            warnings,
        );
    };
    if search.provider.as_deref().is_some_and(<[_]>::is_empty) {
        return (None, warnings);
    }
    let (ladder, misses) = resolve_search_ladder(config, Some(search));
    for slug in misses {
        warnings.push(BindWarning::new(
            "search-provider-miss",
            format!(
                "search provider '{slug}' is not in the operator allowlist ({}) — filtered from the push preference",
                config.provider_allowlist.join(", "),
            ),
        ));
    }
    if ladder.is_empty() {
        warnings.push(BindWarning::new(
            "search-soft-unbind",
            if search.provider.is_none() {
                "no allowed search provider is configured — the search tool soft-unbinds for this push (the reply still delivers)".to_string()
            } else {
                "the push's search preference names no allowed provider — the search tool soft-unbinds for this push (the reply still delivers)".to_string()
            },
        ));
        return (None, warnings);
    }
    let (mut ask, dead_weight, since_dropped) = resolve_search_ask(search, &ladder, now_ms);
    if since_dropped {
        warnings.push(BindWarning::new(
            "search-since-dropped",
            format!(
                "the push's search since ask '{}' is not a parseable duration (an ISO-8601 duration or Nh/Nd shorthand) — the since ask is dropped, the search still binds",
                search.since.as_deref().unwrap_or(""),
            ),
        ));
    }
    for slug in dead_weight {
        warnings.push(BindWarning::new(
            "search-dead-weight",
            format!(
                "search native block names provider '{slug}' absent from the resolved ladder — the entry is dead weight and rides nothing"
            ),
        ));
    }
    ask = clamp_domain_ask(ask, envelope, &mut warnings);
    if !config.content_gate && ask.as_ref().is_some_and(|ask| ask.content.is_some()) {
        warnings.push(BindWarning::new(
            "search-content-gate",
            "the operator content gate is closed — the push's content ask is dropped with this one WARN; the push still binds snippet-level search".to_string(),
        ));
        if let Some(resolved) = ask.take() {
            let ResolvedAsk {
                content: _,
                since,
                include_domains,
                exclude_domains,
                snippets,
                native,
            } = resolved;
            let rest = ResolvedAsk {
                content: None,
                since,
                include_domains,
                exclude_domains,
                snippets,
                native,
            };
            ask = if asked_features(&rest).is_empty() {
                None
            } else {
                Some(rest)
            };
        }
    }
    if let (Some(ask), true) = (
        ask.as_ref(),
        ask.as_ref()
            .is_some_and(|ask| ask.include_domains.len() + ask.exclude_domains.len() > 0),
    ) && ladder
        .iter()
        .any(|entry| entry.slugs().contains(&"firecrawl"))
        && !ask.include_domains.is_empty()
        && !ask.exclude_domains.is_empty()
    {
        warnings.push(BindWarning::new(
            "search-domain-pair",
            "the push's domain ask carries both include and exclude lists — the pair is mutually exclusive on firecrawl, so the include side wins there and the exclude side rides nothing for that member (the ask rides the ladder unchanged)".to_string(),
        ));
    }
    if let Some(ask) = ask.as_ref()
        && !ladder.iter().any(|entry| entry_serves_static(entry, ask))
    {
        warnings.push(BindWarning::new(
            "search-soft-unbind",
            format!(
                "the push's search ask is beyond every resolved ladder member's declared capabilities ({}) — the search tool soft-unbinds for this push (the reply still delivers)",
                asked_features(ask).join(", "),
            ),
        ));
        return (None, warnings);
    }
    let with_content = ask.as_ref().is_some_and(|ask| ask.content.is_some());
    let content_budget = ask
        .as_ref()
        .and_then(|ask| ask.content.as_ref())
        .map(|content| content.effective_budget(config.content_token_ceiling))
        .unwrap_or(None);
    (
        Some(BoundSearch {
            with_content,
            content_budget,
            ladder,
            ask,
        }),
        warnings,
    )
}

/// Whether one ladder entry can serve the resolved ask without a live
/// provider: `serve()` is config-free, so the bind checks statically.
/// Native modes ride flat entries only, never inside a merge tier.
fn entry_serves_static(entry: &LadderEntry, ask: &ResolvedAsk) -> bool {
    let tier = matches!(entry, LadderEntry::Tier(_));
    entry.slugs().iter().any(|slug| {
        match super::search_providers::static_serving(slug, Some(&ask.member_ask(slug))) {
            None => false,
            Some(serving) => serving.unmet.is_empty() && !(tier && serving.native_mode),
        }
    })
}

fn clamp_domain_ask(
    ask: Option<ResolvedAsk>,
    envelope: &Envelope,
    warnings: &mut Vec<BindWarning>,
) -> Option<ResolvedAsk> {
    let mut ask = ask?;
    let _ = envelope;
    if ask.include_domains.len() > DOMAIN_ASK_CAP {
        warnings.push(BindWarning::new(
            "search-domain-cap",
            format!(
                "the push's includeDomains list exceeds the fixed {DOMAIN_ASK_CAP}-entry cap — trimmed to the cap"
            ),
        ));
        ask.include_domains.truncate(DOMAIN_ASK_CAP);
    }
    if ask.exclude_domains.len() > DOMAIN_ASK_CAP {
        warnings.push(BindWarning::new(
            "search-domain-cap",
            format!(
                "the push's excludeDomains list exceeds the fixed {DOMAIN_ASK_CAP}-entry cap — trimmed to the cap"
            ),
        ));
        ask.exclude_domains.truncate(DOMAIN_ASK_CAP);
    }
    Some(ask)
}

/// Execute one `web_search` call down the bound ladder: flat entries fall
/// through in order, merge tiers fan out and fuse, and a wedged member times
/// out into the next entry. Provider outages and empty lists are failures
/// the ladder walks past; the attempt deadline ends the call retryable.
/// What one `web_search` call served: the model observation plus the
/// report telemetry riding the delivered outcome (result count and the
/// search dialect: serving provider slug, ladder tier, escalated serving
/// mode) — the source per-member `toolReport` dialect.
pub struct SearchExecution {
    pub outcome: CallOutcome,
    pub result_count: usize,
    pub provider: Option<String>,
    pub tier: Option<Vec<String>>,
    pub served_mode: Option<String>,
}

impl SearchExecution {
    fn answered(
        content: String,
        result_count: usize,
        provider: Option<String>,
        tier: Option<Vec<String>>,
        served_mode: Option<String>,
    ) -> Self {
        Self {
            outcome: CallOutcome::Answered(content),
            result_count,
            provider,
            tier,
            served_mode,
        }
    }

    fn failed(message: String) -> Self {
        Self {
            outcome: CallOutcome::Answered(error_observation(&message)),
            result_count: 0,
            provider: None,
            tier: None,
            served_mode: None,
        }
    }

    fn deadline() -> Self {
        Self {
            outcome: CallOutcome::DeadlineExceeded,
            result_count: 0,
            provider: None,
            tier: None,
            served_mode: None,
        }
    }
}

pub async fn execute_search(
    query: &str,
    bound: &BoundSearch,
    providers: &ProviderRegistry,
    config: &SearchConfig,
    cancel: &CancellationToken,
) -> (SearchExecution, Vec<BindWarning>) {
    let mut warnings = Vec::new();
    if query.trim().is_empty() {
        return (
            SearchExecution::failed(
                "invalid tool arguments: a non-empty query string is required".into(),
            ),
            warnings,
        );
    }
    let content_budget = bound.ask.as_ref().and_then(|ask| {
        ask.content
            .as_ref()
            .and_then(|content| content.effective_budget(config.content_token_ceiling))
    });
    let failures: &mut Vec<String> = &mut Vec::new();
    // The last attempted member rides the failure report, like the source
    // failed-member dialect (provider for a single rung, tier for a merge).
    let mut last_attempted: Option<(Option<String>, Option<Vec<String>>)> = None;
    for entry in &bound.ladder {
        if cancel.is_cancelled() {
            return (SearchExecution::deadline(), warnings);
        }
        match entry {
            LadderEntry::Single(slug) => {
                last_attempted = Some((Some(slug.clone()), Some(vec![slug.clone()])));
                let Some(provider) = providers.get(slug.as_str()) else {
                    failures.push(format!("unknown search provider: {slug}"));
                    continue;
                };
                let member = bound.ask.as_ref().map(|ask| ask.member_ask(slug));
                let serving = provider.serve(member.as_ref());
                if !serving.unmet.is_empty() {
                    failures.push(format!(
                        "{} cannot serve the asked search features: {}",
                        slug,
                        serving.unmet.join(", ")
                    ));
                    continue;
                }
                match attempt_member(provider.as_ref(), query, member.as_ref(), config, cancel)
                    .await
                {
                    MemberOutcome::Results(found, served_mode) => {
                        if let Some(mode) = served_mode.as_deref() {
                            warnings.push(BindWarning::new(
                                "search-served-mode",
                                format!(
                                    "search provider {slug} escalated its serving mode to serve the push's ask; the served mode is {mode}"
                                ),
                            ));
                        }
                        let admitted = apply_content_budget(found, content_budget);
                        let values: Vec<Value> = admitted
                            .into_iter()
                            .map(|result| result.to_value())
                            .collect();
                        let content =
                            serde_json::to_string(&values).unwrap_or_else(|_| "[]".into());
                        return (
                            SearchExecution::answered(
                                content,
                                values.len(),
                                Some(slug.clone()),
                                Some(vec![slug.clone()]),
                                served_mode,
                            ),
                            warnings,
                        );
                    }
                    MemberOutcome::Failure(failure) => failures.push(failure),
                    MemberOutcome::Deadline => return (SearchExecution::deadline(), warnings),
                }
            }
            LadderEntry::Tier(tier) => {
                last_attempted = Some((None, Some(tier.clone())));
                let asked = bound.ask.as_ref();
                let attempts = tier.iter().map(|slug| {
                    let member = asked.map(|ask| ask.member_ask(slug));
                    attempt_tier_member(
                        providers.get(slug.as_str()),
                        slug,
                        query,
                        member,
                        asked,
                        config,
                        cancel,
                    )
                });
                let outcomes = join_all(attempts).await;
                let mut serving: Vec<(&str, Vec<SearchResult>)> = Vec::new();
                // The tier summary joins every member failure; members stay
                // out of the ladder backlog, so no member lists twice.
                let mut member_failures: Vec<String> = Vec::new();
                for outcome in outcomes {
                    match outcome {
                        TierOutcome::Results(slug, found, served_mode) => {
                            if let Some(mode) = served_mode {
                                warnings.push(BindWarning::new(
                                    "search-served-mode",
                                    format!(
                                        "search provider {slug} escalated its serving mode to serve the push's ask; the served mode is {mode}"
                                    ),
                                ));
                            }
                            serving.push((slug, found));
                        }
                        TierOutcome::Failure(failure) | TierOutcome::Skipped(failure) => {
                            member_failures.push(failure);
                        }
                        TierOutcome::Deadline => {
                            return (SearchExecution::deadline(), warnings);
                        }
                    }
                }
                if serving.is_empty() {
                    failures.push(format!(
                        "merge tier [{}] failed: {}",
                        tier.join(", "),
                        member_failures.join("; ")
                    ));
                    continue;
                }
                let fused = fuse_tier_results(
                    &serving
                        .iter()
                        .map(|(slug, results)| (*slug, results.clone()))
                        .collect::<Vec<_>>(),
                    config.top_result_count,
                );
                let values: Vec<Value> = fused.iter().map(FusedSearchResult::to_value).collect();
                let budgeted = apply_content_budget_values(values, content_budget);
                let content = serde_json::to_string(&budgeted).unwrap_or_else(|_| "[]".into());
                return (
                    SearchExecution::answered(
                        content,
                        budgeted.len(),
                        None,
                        Some(tier.clone()),
                        None,
                    ),
                    warnings,
                );
            }
        }
    }
    let (provider, tier) = last_attempted.unwrap_or((None, None));
    let mut failed =
        SearchExecution::failed(format!("web_search failed: {}", failures.join("; then ")));
    failed.provider = provider;
    failed.tier = tier;
    (failed, warnings)
}

fn apply_content_budget_values(values: Vec<Value>, budget_tokens: Option<u64>) -> Vec<Value> {
    let Some(mut remaining) = budget_tokens else {
        return values;
    };
    let mut open = true;
    values
        .into_iter()
        .map(|mut value| {
            let over = value
                .get("content")
                .and_then(Value::as_str)
                .map(estimate_tokens)
                .unwrap_or(0);
            if value.get("content").is_some() {
                if open {
                    if over <= remaining {
                        remaining -= over;
                    } else {
                        open = false;
                        value.as_object_mut().map(|object| object.remove("content"));
                    }
                } else {
                    value.as_object_mut().map(|object| object.remove("content"));
                }
            }
            value
        })
        .collect()
}

enum MemberOutcome {
    Results(Vec<SearchResult>, Option<String>),
    Failure(String),
    Deadline,
}

enum TierOutcome<'a> {
    Results(&'a str, Vec<SearchResult>, Option<String>),
    Failure(String),
    Skipped(String),
    Deadline,
}

async fn attempt_member(
    provider: &dyn SearchProvider,
    query: &str,
    member: Option<&MemberAsk>,
    config: &SearchConfig,
    cancel: &CancellationToken,
) -> MemberOutcome {
    let timeout = Duration::from_millis(config.tool_timeout_ms);
    let outcome = tokio::select! {
        biased;
        () = cancel.cancelled() => None,
        outcome = tokio::time::timeout(timeout, provider.search(query, member)) => Some(outcome),
    };
    match outcome {
        None => MemberOutcome::Deadline,
        Some(Err(_elapsed)) => {
            if cancel.is_cancelled() {
                MemberOutcome::Deadline
            } else {
                MemberOutcome::Failure(format!(
                    "the search provider timed out after {}ms",
                    config.tool_timeout_ms
                ))
            }
        }
        Some(Ok(Err(message))) => {
            if cancel.is_cancelled() {
                MemberOutcome::Deadline
            } else {
                MemberOutcome::Failure(message)
            }
        }
        Some(Ok(Ok(found))) => {
            if cancel.is_cancelled() {
                MemberOutcome::Deadline
            } else if found.is_empty() {
                MemberOutcome::Failure(format!("{} returned no results", provider.slug()))
            } else {
                let mode = provider
                    .serve(member)
                    .mode
                    .filter(|_| provider.serve(member).escalated);
                MemberOutcome::Results(found, mode)
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn attempt_tier_member<'a>(
    provider: Option<&'a Arc<dyn SearchProvider>>,
    slug: &'a str,
    query: &str,
    member: Option<MemberAsk>,
    asked: Option<&'a ResolvedAsk>,
    config: &SearchConfig,
    cancel: &CancellationToken,
) -> TierOutcome<'a> {
    let Some(provider) = provider else {
        return TierOutcome::Failure(format!("unknown search provider: {slug}"));
    };
    let serving = serving_of(provider.as_ref(), asked);
    if !serving.unmet.is_empty() {
        return TierOutcome::Skipped(format!(
            "{slug} cannot serve the asked search features: {}",
            serving.unmet.join(", ")
        ));
    }
    if serving.native_mode {
        return TierOutcome::Skipped(format!(
            "{slug} cannot serve a native mode inside a merge tier (modes are flat-only)"
        ));
    }
    match attempt_member(provider.as_ref(), query, member.as_ref(), config, cancel).await {
        MemberOutcome::Results(found, mode) => TierOutcome::Results(slug, found, mode),
        MemberOutcome::Failure(failure) => TierOutcome::Failure(failure),
        MemberOutcome::Deadline => TierOutcome::Deadline,
    }
}

impl SearchResult {
    pub(crate) fn from_parts(
        rank: usize,
        title: String,
        url: String,
        snippet: String,
        content: Option<String>,
        summary: Option<String>,
    ) -> Self {
        Self {
            rank,
            title,
            url,
            snippet,
            content,
            summary,
        }
    }
}
