//! Prompt serving over the Langfuse Prompt Management REST API (T10).
//!
//! Source parity: `generation/prompts.ts` `createPromptSource` — the core
//! walk (envelope selection, then the environment default, then the bundled
//! template) shares one fetch budget with the dynamic hop, while persona
//! and identity keep their own. Serving is on only while the Langfuse key
//! pair is set; without it the bundled bodies serve and no client exists.
//! A miss never fails a push: the level degrades behind a WARN, and an
//! expired budget serves bundled.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::Mutex;

use tessera_core::envelope::PromptSelection;
use tessera_core::types::{
    DEFAULT_CORE_PROMPT_NAME, DEFAULT_IDENTITY_PROMPT_NAME, DEFAULT_PERSONA_PROMPT_NAME,
    DEFAULT_TOOLS_GUIDE_PROMPT_NAME, DynamicProvenance, LangfuseConfig, PromptProvenance,
    PromptSourceKind,
};

use super::prompts::{
    BUNDLED_CORE_TEMPLATE, BUNDLED_IDENTITY_TEMPLATE, BUNDLED_PERSONA_TEMPLATE,
    BUNDLED_TOOLS_GUIDE_TEMPLATE, render_identity,
};

/// How long a fetched prompt stays cached, like the source 60 s TTL.
const CACHE_TTL: Duration = Duration::from_secs(60);
/// How long a dynamic miss stays cached, capped at 256 entries.
const DYNAMIC_MISS_TTL: Duration = Duration::from_secs(30);
const DYNAMIC_MISS_CAP: usize = 256;

/// The operator's prompt-serving knobs, resolved from the Langfuse config.
#[derive(Clone, Debug)]
pub struct PromptServingConfig {
    pub base_url: String,
    pub public_key: String,
    pub secret_key: String,
    pub core_name: String,
    pub identity_name: String,
    pub persona_name: String,
    pub tools_guide_name: String,
    pub label: String,
    pub budget: Duration,
}

impl PromptServingConfig {
    pub fn from_langfuse(config: &LangfuseConfig) -> Option<Self> {
        let credentials = config.credentials.as_ref()?;
        Some(Self {
            base_url: config.base_url.clone(),
            public_key: credentials.public_key.clone(),
            secret_key: credentials.secret_key.clone(),
            core_name: config.core_name.clone(),
            identity_name: config.identity_name.clone(),
            persona_name: config.persona_name.clone(),
            tools_guide_name: config.tools_guide_name.clone(),
            label: config.prompt_label.clone(),
            budget: config.fetch_budget,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedCore {
    pub body: String,
    pub name: String,
    pub version: u64,
    pub source: PromptSourceKind,
}

impl ResolvedCore {
    pub fn provenance(&self) -> PromptProvenance {
        PromptProvenance {
            name: self.name.clone(),
            version: self.version,
            source: self.source,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedIdentity {
    pub body: String,
    pub name: String,
    pub version: u64,
    pub source: PromptSourceKind,
}

impl ResolvedIdentity {
    pub fn provenance(&self) -> PromptProvenance {
        PromptProvenance {
            name: self.name.clone(),
            version: self.version,
            source: self.source,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedPersona {
    pub body: String,
    pub name: String,
    pub version: u64,
    pub source: PromptSourceKind,
}

impl ResolvedPersona {
    pub fn provenance(&self) -> PromptProvenance {
        PromptProvenance {
            name: self.name.clone(),
            version: self.version,
            source: self.source,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedToolsGuide {
    pub body: String,
    pub name: String,
    pub version: u64,
    pub source: PromptSourceKind,
}

impl ResolvedToolsGuide {
    pub fn provenance(&self) -> PromptProvenance {
        PromptProvenance {
            name: self.name.clone(),
            version: self.version,
            source: self.source,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedDynamic {
    pub body: String,
    pub name: String,
    pub version: u64,
    pub empty: bool,
}

impl ResolvedDynamic {
    pub fn provenance(&self) -> DynamicProvenance {
        DynamicProvenance {
            name: self.name.clone(),
            version: self.version,
            empty: self.empty,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedPrompts {
    pub core: ResolvedCore,
    pub persona: ResolvedPersona,
    pub tools_guide: ResolvedToolsGuide,
    pub identity: ResolvedIdentity,
    pub dynamic: Option<ResolvedDynamic>,
}

#[derive(Clone, Debug)]
struct FetchedPrompt {
    name: String,
    version: u64,
    body: String,
}

#[derive(Debug)]
enum FetchError {
    NotFound,
    Timeout,
    Failed(String),
}

impl std::fmt::Display for FetchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => write!(f, "404 — prompt not found"),
            Self::Timeout => write!(f, "fetch timed out"),
            Self::Failed(detail) => write!(f, "{detail}"),
        }
    }
}

#[derive(Debug)]
struct LiveInner {
    client: reqwest::Client,
    config: PromptServingConfig,
    cache: Mutex<HashMap<String, (FetchedPrompt, Instant)>>,
    dynamic_misses: Mutex<HashMap<String, Instant>>,
}

/// The prompt source: bundled bodies when serving is off, the Langfuse REST
/// hop with the bundled fallback when it is on. Cheap to clone across
/// workers; the caches ride inside.
#[derive(Clone, Debug)]
pub struct PromptSource {
    inner: Option<Arc<LiveInner>>,
    core_name: String,
    identity_name: String,
    persona_name: String,
    tools_guide_name: String,
}

impl PromptSource {
    /// Serving off: no client, no fetch; the bundled bodies serve under the
    /// default names.
    pub fn bundled() -> Self {
        Self::bundled_with_names(
            DEFAULT_CORE_PROMPT_NAME,
            DEFAULT_IDENTITY_PROMPT_NAME,
            DEFAULT_PERSONA_PROMPT_NAME,
            DEFAULT_TOOLS_GUIDE_PROMPT_NAME,
        )
    }

    fn bundled_with_names(core: &str, identity: &str, persona: &str, tools_guide: &str) -> Self {
        Self {
            inner: None,
            core_name: core.into(),
            identity_name: identity.into(),
            persona_name: persona.into(),
            tools_guide_name: tools_guide.into(),
        }
    }

    pub fn new(config: PromptServingConfig) -> Self {
        let client = reqwest::Client::builder()
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            inner: Some(Arc::new(LiveInner {
                client,
                config: config.clone(),
                cache: Mutex::new(HashMap::new()),
                dynamic_misses: Mutex::new(HashMap::new()),
            })),
            core_name: config.core_name,
            identity_name: config.identity_name,
            persona_name: config.persona_name,
            tools_guide_name: config.tools_guide_name,
        }
    }

    /// Build from the operator config: serving when the key pair is set,
    /// bundled under the configured names otherwise.
    pub fn from_langfuse(config: &LangfuseConfig) -> Self {
        match PromptServingConfig::from_langfuse(config) {
            Some(serving) => Self::new(serving),
            None => Self::bundled_with_names(
                &config.core_name,
                &config.identity_name,
                &config.persona_name,
                &config.tools_guide_name,
            ),
        }
    }
    pub fn enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// Resolve one push's prompts: the core walk (envelope selection, then
    /// the environment default, then bundled) shares one deadline with the
    /// dynamic hop; persona and identity keep their own budgets.
    pub async fn resolve(
        &self,
        agent_name: Option<&str>,
        selection: Option<&PromptSelection>,
        dynamic_name: Option<&str>,
    ) -> ResolvedPrompts {
        let Some(inner) = &self.inner else {
            if let Some(dynamic) = dynamic_name {
                log::warn!(
                    promptName = dynamic,
                    miss = "not-found";
                    "dynamic prompt '{dynamic}' miss (not-found): prompt serving is off, omitting the level"
                );
            }
            return ResolvedPrompts {
                core: bundled_core(&self.core_name),
                persona: bundled_persona(&self.persona_name),
                tools_guide: bundled_tools_guide(&self.tools_guide_name),
                identity: bundled_identity(&self.identity_name, agent_name),
                dynamic: None,
            };
        };
        let config = &inner.config;
        let walk_deadline = Instant::now() + config.budget;
        let (core, persona, tools_guide, identity, dynamic) = tokio::join!(
            walk_core(inner, selection, walk_deadline),
            resolve_persona(inner),
            resolve_tools_guide(inner),
            resolve_identity(inner, agent_name),
            resolve_dynamic(inner, dynamic_name, walk_deadline),
        );
        ResolvedPrompts {
            core,
            persona,
            tools_guide,
            identity,
            dynamic,
        }
    }

    /// Warm the core, persona, tools-guide, and identity fetches at boot.
    /// Each prompt degrades behind its own WARN; warming never refuses boot.
    pub async fn warm(&self) {
        let Some(inner) = &self.inner else {
            return;
        };
        let (core, persona, tools_guide, identity) = tokio::join!(
            fetch_with_budget(inner, &inner.config.core_name, &inner.config.label),
            fetch_with_budget(inner, &inner.config.persona_name, &inner.config.label),
            fetch_with_budget(inner, &inner.config.tools_guide_name, &inner.config.label),
            fetch_with_budget(inner, &inner.config.identity_name, &inner.config.label),
        );
        for (kind, name, outcome) in [
            ("core", inner.config.core_name.as_str(), core),
            ("persona", inner.config.persona_name.as_str(), persona),
            (
                "tools-guide",
                inner.config.tools_guide_name.as_str(),
                tools_guide,
            ),
            ("identity", inner.config.identity_name.as_str(), identity),
        ] {
            match outcome {
                Ok(fetched) => {
                    log::info!(
                        promptName = fetched.name,
                        promptVersion = fetched.version;
                        "{kind} prompt resolved"
                    );
                }
                Err(FetchError::Timeout) => {
                    log::warn!(
                        promptName = name,
                        budgetMs = inner.config.budget.as_millis() as u64;
                        "{kind} prompt degraded to the bundled default at boot (fetch exceeded the budget)"
                    );
                }
                Err(error) => {
                    log::warn!(
                        promptName = name,
                        err:% = error;
                        "{kind} prompt degraded to the bundled default at boot (Langfuse unreachable)"
                    );
                }
            }
        }
    }
}

fn bundled_core(name: &str) -> ResolvedCore {
    ResolvedCore {
        body: BUNDLED_CORE_TEMPLATE.into(),
        name: name.into(),
        version: 0,
        source: PromptSourceKind::Bundled,
    }
}

fn bundled_identity(name: &str, agent_name: Option<&str>) -> ResolvedIdentity {
    ResolvedIdentity {
        body: render_identity(BUNDLED_IDENTITY_TEMPLATE, agent_name),
        name: name.into(),
        version: 0,
        source: PromptSourceKind::Bundled,
    }
}

fn bundled_persona(name: &str) -> ResolvedPersona {
    ResolvedPersona {
        body: BUNDLED_PERSONA_TEMPLATE.into(),
        name: name.into(),
        version: 0,
        source: PromptSourceKind::Bundled,
    }
}

fn bundled_tools_guide(name: &str) -> ResolvedToolsGuide {
    ResolvedToolsGuide {
        body: BUNDLED_TOOLS_GUIDE_TEMPLATE.into(),
        name: name.into(),
        version: 0,
        source: PromptSourceKind::Bundled,
    }
}

/// One Langfuse Prompt API fetch, raced against `deadline`.
async fn race_fetch(
    inner: &LiveInner,
    name: &str,
    label: &str,
    deadline: Instant,
) -> Result<FetchedPrompt, FetchError> {
    if let Some(cached) = inner.cache.lock().await.get(&cache_key(name, label))
        && cached.1.elapsed() < CACHE_TTL
    {
        log::trace!(
            name,
            label,
            version = cached.0.version,
            cache = "hit";
            "prompt fetched"
        );
        return Ok(cached.0.clone());
    }
    log::debug!(name, label, cache = "miss"; "prompt fetching from langfuse");
    match tokio::time::timeout_at(deadline.into(), fetch_once(inner, name, label)).await {
        Ok(outcome) => outcome,
        Err(_) => Err(FetchError::Timeout),
    }
}

/// One Langfuse Prompt API fetch under its own fresh budget (persona and
/// identity hops, boot warming).
async fn fetch_with_budget(
    inner: &LiveInner,
    name: &str,
    label: &str,
) -> Result<FetchedPrompt, FetchError> {
    race_fetch(inner, name, label, Instant::now() + inner.config.budget).await
}

fn cache_key(name: &str, label: &str) -> String {
    format!("{name}\0{label}")
}

/// `GET /api/public/v2/prompts/{name}?label={label}` with the key pair as
/// basic auth. A non-string body (a chat prompt's message array) is a miss:
/// Tessera's levels are text bodies, and a miss degrades to bundled.
async fn fetch_once(
    inner: &LiveInner,
    name: &str,
    label: &str,
) -> Result<FetchedPrompt, FetchError> {
    let mut url = url::Url::parse(&format!(
        "{}/api/public/v2/prompts/{name}",
        inner.config.base_url.trim_end_matches('/')
    ))
    .map_err(|error| FetchError::Failed(format!("the prompt base URL is not a URL ({error})")))?;
    url.query_pairs_mut().append_pair("label", label);
    let response = inner
        .client
        .get(url)
        .basic_auth(&inner.config.public_key, Some(&inner.config.secret_key))
        .send()
        .await
        .map_err(|error| {
            if error.is_timeout() {
                FetchError::Timeout
            } else if error.status() == Some(reqwest::StatusCode::NOT_FOUND) {
                FetchError::NotFound
            } else {
                FetchError::Failed(error.to_string())
            }
        })?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        log::debug!(name, label, status = 404; "prompt not found");
        return Err(FetchError::NotFound);
    }
    let status = response.status();
    if !status.is_success() {
        log::debug!(name, label, status = status.as_u16(); "prompt fetch failed");
        return Err(FetchError::Failed(format!("Langfuse answered {status}")));
    }
    let body: serde_json::Value = response
        .json()
        .await
        .map_err(|error| FetchError::Failed(error.to_string()))?;
    let served_name = body
        .get("name")
        .and_then(serde_json::Value::as_str)
        .unwrap_or(name)
        .to_owned();
    let version = body
        .get("version")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0);
    let Some(prompt) = body.get("prompt").and_then(serde_json::Value::as_str) else {
        return Err(FetchError::Failed(format!(
            "prompt '{served_name}' is not a text body — serving the bundled default"
        )));
    };
    let fetched = FetchedPrompt {
        name: served_name,
        version,
        body: prompt.to_owned(),
    };
    inner
        .cache
        .lock()
        .await
        .insert(cache_key(name, label), (fetched.clone(), Instant::now()));
    Ok(fetched)
}

async fn walk_core(
    inner: &LiveInner,
    selection: Option<&PromptSelection>,
    walk_deadline: Instant,
) -> ResolvedCore {
    let budget_ms = inner.config.budget.as_millis() as u64;
    let chain: Vec<(&str, &str, PromptSourceKind)> = match selection {
        Some(selection) => vec![
            (
                selection.name.as_str(),
                selection
                    .label
                    .as_deref()
                    .unwrap_or(inner.config.label.as_str()),
                PromptSourceKind::Envelope,
            ),
            (
                inner.config.core_name.as_str(),
                inner.config.label.as_str(),
                PromptSourceKind::Env,
            ),
        ],
        None => vec![(
            inner.config.core_name.as_str(),
            inner.config.label.as_str(),
            PromptSourceKind::Env,
        )],
    };
    for (name, label, source) in chain.iter() {
        let next_serves = if *source == PromptSourceKind::Envelope {
            "serving the default"
        } else {
            "serving the bundled default"
        };
        match race_fetch(inner, name, label, walk_deadline).await {
            Ok(fetched) => {
                let envelope = if *source == PromptSourceKind::Envelope {
                    " (envelope selection)"
                } else {
                    ""
                };
                log::info!(
                    promptName = fetched.name,
                    promptVersion = fetched.version;
                    "core prompt resolved{envelope}"
                );
                return ResolvedCore {
                    body: fetched.body,
                    name: fetched.name,
                    version: fetched.version,
                    source: *source,
                };
            }
            Err(FetchError::Timeout) => {
                log::warn!(
                    promptName = *name,
                    label = *label,
                    budgetMs = budget_ms;
                    "core selection '{name}' @ '{label}' exceeded the core fetch budget ({budget_ms} ms)"
                );
            }
            Err(error) => {
                log::warn!(
                    promptName = *name,
                    label = *label,
                    err:% = error;
                    "core selection '{name}' @ '{label}' degraded, {next_serves} ({error})"
                );
            }
        }
    }
    bundled_core(&inner.config.core_name)
}

async fn resolve_identity(inner: &LiveInner, agent_name: Option<&str>) -> ResolvedIdentity {
    let name = inner.config.identity_name.clone();
    let label = inner.config.label.clone();
    match fetch_with_budget(inner, &name, &label).await {
        Ok(fetched) => {
            log::info!(
                promptName = fetched.name,
                promptVersion = fetched.version;
                "identity prompt resolved"
            );
            ResolvedIdentity {
                body: render_identity(&fetched.body, agent_name),
                name: fetched.name,
                version: fetched.version,
                source: PromptSourceKind::Env,
            }
        }
        Err(FetchError::Timeout) => {
            log::warn!(
                promptName = name,
                label = label,
                budgetMs = inner.config.budget.as_millis() as u64;
                "identity selection '{name}' @ '{label}' exceeded the identity fetch budget"
            );
            bundled_identity(&inner.config.identity_name, agent_name)
        }
        Err(error) => {
            log::warn!(
                promptName = name,
                label = label,
                err:% = error;
                "identity selection '{name}' @ '{label}' degraded, serving the bundled default ({error})"
            );
            bundled_identity(&inner.config.identity_name, agent_name)
        }
    }
}

async fn resolve_persona(inner: &LiveInner) -> ResolvedPersona {
    let name = inner.config.persona_name.clone();
    let label = inner.config.label.clone();
    match fetch_with_budget(inner, &name, &label).await {
        Ok(fetched) => {
            log::info!(
                promptName = fetched.name,
                promptVersion = fetched.version;
                "persona prompt resolved"
            );
            ResolvedPersona {
                body: fetched.body,
                name: fetched.name,
                version: fetched.version,
                source: PromptSourceKind::Env,
            }
        }
        Err(FetchError::Timeout) => {
            log::warn!(
                promptName = name,
                label = label,
                budgetMs = inner.config.budget.as_millis() as u64;
                "persona selection '{name}' @ '{label}' exceeded the persona fetch budget"
            );
            bundled_persona(&inner.config.persona_name)
        }
        Err(error) => {
            log::warn!(
                promptName = name,
                label = label,
                err:% = error;
                "persona selection '{name}' @ '{label}' degraded, serving the bundled default ({error})"
            );
            bundled_persona(&inner.config.persona_name)
        }
    }
}

/// The tools-guide hop ignores the selection like the persona hop: one hop
/// at the configured label, and the body serves verbatim — the operator
/// authors it, an empty body leaves the level inert.
async fn resolve_tools_guide(inner: &LiveInner) -> ResolvedToolsGuide {
    let name = inner.config.tools_guide_name.clone();
    let label = inner.config.label.clone();
    match fetch_with_budget(inner, &name, &label).await {
        Ok(fetched) => {
            log::info!(
                promptName = fetched.name,
                promptVersion = fetched.version;
                "tools-guide prompt resolved"
            );
            ResolvedToolsGuide {
                body: fetched.body,
                name: fetched.name,
                version: fetched.version,
                source: PromptSourceKind::Env,
            }
        }
        Err(FetchError::Timeout) => {
            log::warn!(
                promptName = name,
                label = label,
                budgetMs = inner.config.budget.as_millis() as u64;
                "tools-guide selection '{name}' @ '{label}' exceeded the tools-guide fetch budget"
            );
            bundled_tools_guide(&inner.config.tools_guide_name)
        }
        Err(error) => {
            log::warn!(
                promptName = name,
                label = label,
                err:% = error;
                "tools-guide selection '{name}' @ '{label}' degraded, serving the bundled default ({error})"
            );
            bundled_tools_guide(&inner.config.tools_guide_name)
        }
    }
}

/// The inlet-selected dynamic hop: one name, the configured label, and no
/// fallback — a miss omits the level with a WARN and the push delivers
/// normally. Misses cache for 30 s, capped at 256 entries.
async fn resolve_dynamic(
    inner: &LiveInner,
    dynamic_name: Option<&str>,
    walk_deadline: Instant,
) -> Option<ResolvedDynamic> {
    let dynamic_name = dynamic_name?;
    let omit = |miss: &str, detail: String| {
        log::warn!(
            promptName = dynamic_name,
            miss = miss;
            "dynamic prompt '{dynamic_name}' miss ({miss}): {detail}"
        );
    };
    {
        let misses = inner.dynamic_misses.lock().await;
        if let Some(until) = misses.get(dynamic_name)
            && *until > Instant::now()
        {
            omit("not-found", "cached miss".into());
            return None;
        }
    }
    match race_fetch(inner, dynamic_name, &inner.config.label, walk_deadline).await {
        Ok(fetched) => {
            log::info!(
                promptName = fetched.name,
                promptVersion = fetched.version;
                "dynamic prompt resolved"
            );
            Some(ResolvedDynamic {
                empty: fetched.body.trim().is_empty(),
                body: fetched.body,
                name: fetched.name,
                version: fetched.version,
            })
        }
        Err(FetchError::Timeout) => {
            remember_dynamic_miss(inner, dynamic_name).await;
            omit(
                "timeout",
                format!(
                    "the shared prompt fetch budget ({} ms) expired",
                    inner.config.budget.as_millis()
                ),
            );
            None
        }
        Err(FetchError::NotFound) => {
            remember_dynamic_miss(inner, dynamic_name).await;
            omit("not-found", "404".into());
            None
        }
        Err(FetchError::Failed(detail)) => {
            remember_dynamic_miss(inner, dynamic_name).await;
            let miss = if detail.to_lowercase().contains("timeout") {
                "timeout"
            } else {
                "not-found"
            };
            omit(miss, detail);
            None
        }
    }
}

async fn remember_dynamic_miss(inner: &LiveInner, name: &str) {
    let mut misses = inner.dynamic_misses.lock().await;
    misses.retain(|_, until| *until > Instant::now());
    misses.insert(name.to_owned(), Instant::now() + DYNAMIC_MISS_TTL);
    if misses.len() > DYNAMIC_MISS_CAP
        && let Some(evict) = misses.keys().next().cloned()
    {
        misses.remove(&evict);
    }
}
