//! Subsystem config parsers: Isoquant pricing, MCP, outlet, Langfuse, search, fetch, and inference routing.

use std::time::Duration;

use serde_json::Value;

use super::{ConfigError, WorkerArgs, invalid, on_off, present};
use crate::envelope::{InferencePolicy, parse_inference_policy};
use crate::generation::{IsoquantModelPricing, IsoquantPricing, default_isoquant_pricing};
use crate::outlet::{OUTLET_ATTEMPTS_MAX, StreamKnobs};
use tessera_core::types::{
    DEFAULT_CORE_PROMPT_NAME, DEFAULT_IDENTITY_PROMPT_NAME, DEFAULT_LANGFUSE_BASE_URL,
    DEFAULT_PERSONA_PROMPT_NAME, DEFAULT_PROMPT_LABEL, DEFAULT_TOOLS_GUIDE_PROMPT_NAME,
    LangfuseConfig, LangfuseCredentials,
};

/// Parses `ISOQUANT_PRICING` / `--isoquant-pricing`: a strict JSON object
/// `{ "<model>": { inputUsdPerMillion, outputUsdPerMillion,
/// cachedInputUsdPerMillion? } }` with finite non-negative rates.
pub fn parse_isoquant_pricing(raw: Option<&str>) -> Result<IsoquantPricing, ConfigError> {
    const WANT: &str = "ISOQUANT_PRICING must be a JSON object string";
    let Some(raw) = raw.filter(|raw| !raw.trim().is_empty()) else {
        return Ok(default_isoquant_pricing());
    };
    let value: Value = serde_json::from_str(raw)
        .map_err(|_| invalid(format!("invalid configuration: isoquantPricing ({WANT})")))?;
    let Value::Object(map) = value else {
        return Err(invalid(format!(
            "invalid configuration: isoquantPricing ({WANT})"
        )));
    };
    let mut pricing = default_isoquant_pricing();
    for (model, rates) in &map {
        let fail = || {
            invalid(format!(
                "invalid configuration: isoquantPricing.{model} (ISOQUANT_PRICING / --isoquant-pricing): expected {{ inputUsdPerMillion, outputUsdPerMillion, cachedInputUsdPerMillion? }} with finite non-negative rates"
            ))
        };
        let Value::Object(rates) = rates else {
            return Err(fail());
        };
        let rate = |name: &str, optional: bool| -> Result<Option<f64>, ConfigError> {
            match rates.get(name) {
                None if optional => Ok(None),
                None => Err(fail()),
                Some(Value::Number(n)) => {
                    let rate = n.as_f64().ok_or_else(fail)?;
                    if !rate.is_finite() || rate < 0.0 {
                        return Err(fail());
                    }
                    Ok(Some(rate))
                }
                Some(_) => Err(fail()),
            }
        };
        let explicit = IsoquantModelPricing {
            input_usd_per_million: rate("inputUsdPerMillion", false)?.unwrap_or_default(),
            output_usd_per_million: rate("outputUsdPerMillion", false)?.unwrap_or_default(),
            cached_input_usd_per_million: rate("cachedInputUsdPerMillion", true)?,
        };
        pricing.insert(model.clone(), explicit);
    }
    Ok(pricing)
}

/// The MCP registry plus knobs. The registry parses strictly (stdio refused,
/// unknown keys rejected, pins validated); the knobs carry operator floors.
pub(super) fn parse_mcp(
    args: &WorkerArgs,
) -> Result<crate::generation::mcp::McpConfig, ConfigError> {
    use crate::generation::mcp::McpConfig;
    let mut config = McpConfig::from_env(args.mcp_server_registry_json.as_deref(), &|name| {
        std::env::var(name).ok()
    })
    .map_err(|e| invalid(e.0))?;
    config.envelope_servers = on_off(
        "MCP_INLINE_SERVERS_ENABLED",
        &args.mcp_inline_servers_enabled,
    )?;
    config.tool_result_shrink_enabled = parse_on_off(
        "TOOL_RESULT_SHRINK_ENABLED",
        &args.tool_result_shrink_enabled,
    )?;
    config.tool_catalog_cache_enabled = on_off(
        "MCP_TOOL_CATALOG_CACHE_ENABLED",
        &args.mcp_tool_catalog_cache_enabled,
    )?;
    config.tool_cache_ttl_ms = match args.mcp_tool_catalog_ttl_ms {
        Some(ttl) if ttl < 1_000 => {
            return Err(invalid("MCP_TOOL_CATALOG_TTL_MS must be at least 1000"));
        }
        Some(ttl) => ttl,
        None => crate::generation::mcp::DEFAULT_TOOL_CACHE_TTL_MS,
    };
    if args.mcp_operation_timeout_ms < 100 {
        return Err(invalid("MCP_OPERATION_TIMEOUT_MS must be at least 100"));
    }
    config.tool_timeout_ms = args.mcp_operation_timeout_ms;
    if args.mcp_fallback_tool_result_max_bytes < 1024 {
        return Err(invalid(
            "MCP_FALLBACK_TOOL_RESULT_MAX_BYTES must be at least 1024",
        ));
    }
    config.tool_result_max_bytes = args.mcp_fallback_tool_result_max_bytes;
    if args.mcp_tool_definition_max_bytes < 1024 {
        return Err(invalid(
            "MCP_TOOL_DEFINITION_MAX_BYTES must be at least 1024",
        ));
    }
    config.tool_definition_max_bytes = args.mcp_tool_definition_max_bytes;
    if args.mcp_tools_max_per_server < 1 {
        return Err(invalid("MCP_TOOLS_MAX_PER_SERVER must be at least 1"));
    }
    config.tools_max_per_server = args.mcp_tools_max_per_server;
    if args.mcp_tools_max_bound < 1 {
        return Err(invalid("MCP_TOOLS_MAX_BOUND must be at least 1"));
    }
    config.tools_max_bound = args.mcp_tools_max_bound;
    if config.tools_max_per_server > config.tools_max_bound {
        return Err(invalid(format!(
            "MCP_TOOLS_MAX_PER_SERVER ({}) must be <= MCP_TOOLS_MAX_BOUND ({})",
            config.tools_max_per_server, config.tools_max_bound
        )));
    }
    config.domain_allowlist = args
        .mcp_trusted_hosts
        .as_deref()
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|host| !host.is_empty())
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    config.allowlist_only = on_off("MCP_TRUSTED_HOSTS_ONLY", &args.mcp_trusted_hosts_only)?;
    if config.allowlist_only && config.domain_allowlist.is_empty() {
        return Err(invalid(
            "MCP_TRUSTED_HOSTS_ONLY is on but MCP_TRUSTED_HOSTS is empty — allowlist-only mode needs a non-empty list",
        ));
    }
    config.skip_ssrf_check_for_actor = on_off(
        "MCP_SKIP_SSRF_CHECK_FOR_ACTOR",
        &args.mcp_skip_ssrf_check_for_actor,
    )?;
    if args.tool_turn_suggestion_default < 1 {
        return Err(invalid("TOOL_TURN_SUGGESTION_DEFAULT must be at least 1"));
    }
    config.tool_max_turns = args.tool_turn_suggestion_default;
    Ok(config)
}

pub(super) fn parse_outlet(args: &WorkerArgs) -> Result<StreamKnobs, ConfigError> {
    if !(1..=OUTLET_ATTEMPTS_MAX).contains(&args.callback_attempts) {
        return Err(invalid(format!(
            "CALLBACK_ATTEMPTS must be between 1 and {OUTLET_ATTEMPTS_MAX}"
        )));
    }
    if args.callback_timeout_ms < 100 {
        return Err(invalid("CALLBACK_TIMEOUT_MS must be at least 100"));
    }
    if args.callback_retry_backoff_base_ms < 10 {
        return Err(invalid(
            "CALLBACK_RETRY_BACKOFF_BASE_MS must be at least 10",
        ));
    }
    if args.outlet_flush_timeout_ms < 10 {
        return Err(invalid("OUTLET_FLUSH_TIMEOUT_MS must be at least 10"));
    }
    if args.outlet_channel_capacity < 1 {
        return Err(invalid("OUTLET_CHANNEL_CAPACITY must be at least 1"));
    }
    Ok(StreamKnobs {
        report_plan_enabled: on_off(
            "WORKING_LINE_REPORTING_ENABLED",
            &args.working_line_reporting_enabled,
        )?,
        attempts: args.callback_attempts,
        attempt_timeout: Duration::from_millis(args.callback_timeout_ms),
        backoff_base: Duration::from_millis(args.callback_retry_backoff_base_ms),
        flush_timeout: Duration::from_millis(args.outlet_flush_timeout_ms),
        channel_capacity: args.outlet_channel_capacity,
    })
}

/// Resolve the Langfuse knobs: the key pair gates tracing and serving
/// together, the mask defaults to `on`, and the prompt names and label
/// default while the pair is set. An explicit name or label without the pair
/// refuses boot, like the source.
pub(super) fn parse_langfuse(args: &WorkerArgs) -> Result<LangfuseConfig, ConfigError> {
    let public_key = present(&args.langfuse_public_key).map(str::to_owned);
    let secret_key = present(&args.langfuse_secret_key).map(str::to_owned);
    if public_key.is_some() != secret_key.is_some() {
        return Err(invalid(
            "LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY must be set together (tracing stays off while both are absent)",
        ));
    }
    let credentials = match (public_key, secret_key) {
        (Some(public_key), Some(secret_key)) => Some(LangfuseCredentials {
            public_key,
            secret_key,
        }),
        _ => None,
    };
    let base_url = match present(&args.langfuse_base_url) {
        Some(url) => {
            if reqwest::Url::parse(url).is_err() {
                return Err(invalid("LANGFUSE_BASE_URL must be a URL"));
            }
            url.to_owned()
        }
        None => DEFAULT_LANGFUSE_BASE_URL.into(),
    };
    let mask_ambient = match args.langfuse_mask_ambient.as_str() {
        "on" => true,
        "off" => false,
        _ => {
            return Err(invalid("LANGFUSE_MASK_AMBIENT must be on or off"));
        }
    };
    let prompt_name = |raw: &Option<String>,
                       env: &str,
                       fallback: &str|
     -> Result<String, ConfigError> {
        match present(raw) {
            Some(name) => {
                if credentials.is_none() {
                    return Err(invalid(format!(
                        "{env} requires LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY (prompt serving shares the tracing credentials)"
                    )));
                }
                Ok(name.to_owned())
            }
            None => Ok(fallback.to_owned()),
        }
    };
    let core_name = prompt_name(
        &args.langfuse_core_prompt_name,
        "LANGFUSE_CORE_PROMPT_NAME",
        DEFAULT_CORE_PROMPT_NAME,
    )?;
    let identity_name = prompt_name(
        &args.langfuse_identity_prompt_name,
        "LANGFUSE_IDENTITY_PROMPT_NAME",
        DEFAULT_IDENTITY_PROMPT_NAME,
    )?;
    let persona_name = prompt_name(
        &args.langfuse_persona_prompt_name,
        "LANGFUSE_PERSONA_PROMPT_NAME",
        DEFAULT_PERSONA_PROMPT_NAME,
    )?;
    let tools_guide_name = prompt_name(
        &args.langfuse_tools_guide_prompt_name,
        "LANGFUSE_TOOLS_GUIDE_PROMPT_NAME",
        DEFAULT_TOOLS_GUIDE_PROMPT_NAME,
    )?;
    let prompt_label = match present(&args.langfuse_prompt_label) {
        Some(label) => {
            if credentials.is_none() {
                return Err(invalid(
                    "LANGFUSE_PROMPT_LABEL requires LANGFUSE_PUBLIC_KEY and LANGFUSE_SECRET_KEY (prompt serving shares the tracing credentials)",
                ));
            }
            label.to_owned()
        }
        None => DEFAULT_PROMPT_LABEL.into(),
    };
    if args.langfuse_prompt_resolution_budget_ms < 100 {
        return Err(invalid(
            "LANGFUSE_PROMPT_RESOLUTION_BUDGET_MS must be at least 100",
        ));
    }
    Ok(LangfuseConfig {
        credentials,
        base_url,
        environment: present(&args.langfuse_environment).map(str::to_owned),
        mask_ambient,
        core_name,
        identity_name,
        persona_name,
        tools_guide_name,
        prompt_label,
        fetch_budget: Duration::from_millis(args.langfuse_prompt_resolution_budget_ms),
    })
}

/// The search provider base URLs the daemon talks to unless overridden.
pub const DEFAULT_BRAVE_BASE_URL: &str = "https://api.search.brave.com";
pub const DEFAULT_EXA_BASE_URL: &str = "https://api.exa.ai";
pub const DEFAULT_FIRECRAWL_BASE_URL: &str = "https://api.firecrawl.dev";
pub const DEFAULT_OCTEN_BASE_URL: &str = "https://api.octen.ai";

fn parse_on_off(option: &str, raw: &str) -> Result<bool, ConfigError> {
    match raw.trim() {
        "on" => Ok(true),
        "off" => Ok(false),
        _ => Err(invalid(format!("{option} must be 'on' or 'off'"))),
    }
}

/// Comma-separated non-empty identifiers; blank means the default.
fn parse_identifier_list(
    option: &str,
    raw: Option<&str>,
    default: &[&str],
) -> Result<Vec<String>, ConfigError> {
    let raw = raw.map(str::trim).filter(|entry| !entry.is_empty());
    let Some(raw) = raw else {
        return Ok(default.iter().map(|entry| (*entry).to_owned()).collect());
    };
    let mut out = Vec::new();
    for entry in raw.split(',') {
        let entry = entry.trim();
        if entry.is_empty() {
            return Err(invalid(format!(
                "{option} must be comma-separated non-empty identifiers"
            )));
        }
        out.push(entry.to_owned());
    }
    Ok(out)
}

/// Comma-separated hostnames, normalized for exact match; blank means none.
fn parse_hostname_list(option: &str, raw: Option<&str>) -> Result<Vec<String>, ConfigError> {
    let raw = raw.map(str::trim).filter(|entry| !entry.is_empty());
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    for entry in raw.split(',') {
        if entry.trim().is_empty() {
            return Err(invalid(format!(
                "{option} must be comma-separated non-empty hostnames"
            )));
        }
        let normalized = crate::generation::fetch::normalize_hostname(entry);
        if normalized.is_empty() {
            return Err(invalid(format!(
                "{option} entry '{entry}' normalizes to an empty hostname — remove the entry"
            )));
        }
        out.push(normalized);
    }
    Ok(out)
}

fn parse_base_url(option: &str, raw: Option<&str>, default: &str) -> Result<String, ConfigError> {
    let Some(url) = raw.map(str::trim).filter(|entry| !entry.is_empty()) else {
        return Ok(default.to_owned());
    };
    if reqwest::Url::parse(url).is_err() {
        return Err(invalid(format!("{option} must be a URL")));
    }
    Ok(url.to_owned())
}

pub(super) fn parse_search_config(
    args: &WorkerArgs,
) -> Result<crate::generation::SearchConfig, ConfigError> {
    if args.search_provider_timeout_ms < 100 {
        return Err(invalid("SEARCH_PROVIDER_TIMEOUT_MS must be at least 100"));
    }
    if args.search_max_results < 1 {
        return Err(invalid("SEARCH_MAX_RESULTS must be at least 1"));
    }
    let provider_allowlist = parse_identifier_list(
        "SEARCH_ALLOWED_PROVIDER_ORDER",
        args.search_allowed_provider_order.as_deref(),
        crate::generation::search::IMPLEMENTED_PROVIDERS,
    )?;
    let content_gate = parse_on_off(
        "SEARCH_PAGE_BODIES_ENABLED",
        &args.search_page_bodies_enabled,
    )?;
    if args
        .search_page_body_token_ceiling
        .is_some_and(|ceiling| ceiling < 1)
    {
        return Err(invalid("SEARCH_CONTENT_TOKEN_CEILING must be at least 1"));
    }
    Ok(crate::generation::SearchConfig {
        tool_timeout_ms: args.search_provider_timeout_ms,
        top_result_count: args.search_max_results as usize,
        provider_allowlist,
        content_gate,
        content_token_ceiling: args.search_page_body_token_ceiling,
        brave_api_key: present(&args.brave_api_key).map(str::to_owned),
        brave_base_url: parse_base_url(
            "BRAVE_BASE_URL",
            args.brave_base_url.as_deref(),
            DEFAULT_BRAVE_BASE_URL,
        )?,
        exa_api_key: present(&args.exa_api_key).map(str::to_owned),
        exa_base_url: parse_base_url(
            "EXA_BASE_URL",
            args.exa_base_url.as_deref(),
            DEFAULT_EXA_BASE_URL,
        )?,
        firecrawl_api_key: present(&args.firecrawl_api_key).map(str::to_owned),
        firecrawl_base_url: parse_base_url(
            "FIRECRAWL_BASE_URL",
            args.firecrawl_base_url.as_deref(),
            DEFAULT_FIRECRAWL_BASE_URL,
        )?,
        octen_api_key: present(&args.octen_api_key).map(str::to_owned),
        octen_base_url: parse_base_url(
            "OCTEN_BASE_URL",
            args.octen_base_url.as_deref(),
            DEFAULT_OCTEN_BASE_URL,
        )?,
    })
}

pub(super) fn parse_fetch_config(
    args: &WorkerArgs,
    search_provider_timeout_ms: u64,
) -> Result<crate::generation::FetchConfig, ConfigError> {
    let bundle_enabled = parse_on_off(
        "FETCH_IMPLICIT_BINDING_ENABLED",
        &args.fetch_implicit_binding_enabled,
    )?;
    let methods = parse_identifier_list(
        "FETCH_EXTRA_METHODS",
        args.fetch_extra_methods.as_deref(),
        &["POST", "PUT", "DELETE"],
    )?;
    if args.fetch_timeout_ms < 100 {
        return Err(invalid("FETCH_TIMEOUT_MS must be at least 100"));
    }
    if args.fetch_timeout_ms >= search_provider_timeout_ms {
        return Err(invalid(format!(
            "FETCH_TIMEOUT_MS ({}) must be under SEARCH_PROVIDER_TIMEOUT_MS ({search_provider_timeout_ms}) — an HTTP timeout lands as the request's own Error observation, never the tool watchdog's cut",
            args.fetch_timeout_ms
        )));
    }
    if args.fetch_max_response_bytes < 1024 {
        return Err(invalid("FETCH_MAX_RESPONSE_BYTES must be at least 1024"));
    }
    if args.fetch_shrink_threshold_bytes < 11 {
        return Err(invalid("FETCH_SHRINK_THRESHOLD_BYTES must be at least 11"));
    }
    if args.fetch_signer != "none" {
        return Err(invalid(format!(
            "FETCH_SIGNER '{}' — reserved, unimplemented in this build (the only value this build accepts is 'none')",
            args.fetch_signer
        )));
    }
    Ok(crate::generation::FetchConfig {
        bundle_enabled,
        methods,
        max_hops: args.fetch_max_hops,
        timeout_ms: args.fetch_timeout_ms,
        max_response_bytes: args.fetch_max_response_bytes,
        shrink_threshold_bytes: args.fetch_shrink_threshold_bytes,
        domain_blocklist: parse_hostname_list(
            "FETCH_HOST_BLOCKLIST",
            args.fetch_host_blocklist.as_deref(),
        )?,
        domain_allowlist: parse_hostname_list(
            "FETCH_HOST_ALLOWLIST",
            args.fetch_host_allowlist.as_deref(),
        )?,
        domain_allowlist_mode: parse_on_off(
            "FETCH_HOST_ALLOWLIST_ONLY",
            &args.fetch_host_allowlist_only,
        )?,
        skip_ssrf_check_for_allowed_hosts: parse_on_off(
            "FETCH_SKIP_SSRF_CHECK_FOR_ALLOWED_HOSTS",
            &args.fetch_skip_ssrf_check_for_allowed_hosts,
        )?,
        signer: args.fetch_signer.clone(),
        signer_key_ref: present(&args.fetch_signer_key_ref).map(str::to_owned),
    })
}

pub(super) fn parse_inference_routing(raw: &str) -> Result<InferencePolicy, ConfigError> {
    const WANT: &str =
        "GENERATION_INFERENCE_ROUTING must be a non-empty JSON array of inference routes";
    let value: Value = serde_json::from_str(raw).map_err(|e| invalid(format!("{WANT} ({e})")))?;
    if !value.is_array() {
        return Err(invalid(WANT));
    }
    parse_inference_policy(&value).map_err(|detail| invalid(format!("{WANT} ({detail})")))
}
