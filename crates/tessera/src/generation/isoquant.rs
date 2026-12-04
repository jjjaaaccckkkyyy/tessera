//! Isoquant legs: pricing, cost estimation, and the request evidence the
//! OpenAI-compatible wire needs. Source parity: `platform/inference.ts`
//! (`IsoquantPricingV1`, `DEFAULT_ISOQUANT_PRICING`, `ISOQUANT_BASE_URL`) and
//! `generation/inference-runner.ts` `estimateIsoquantCost`.

use std::collections::BTreeMap;

pub const DEFAULT_ISOQUANT_BASE_URL: &str = "https://api.isoquant.ai/v1";

/// One Isoquant model's USD rates per million tokens.
#[derive(Clone, Debug, PartialEq)]
pub struct IsoquantModelPricing {
    pub input_usd_per_million: f64,
    pub output_usd_per_million: f64,
    pub cached_input_usd_per_million: Option<f64>,
}

/// Per-model Isoquant rates: the built-in defaults overlaid with the
/// operator's explicit entries.
pub type IsoquantPricing = BTreeMap<String, IsoquantModelPricing>;

pub fn default_isoquant_pricing() -> IsoquantPricing {
    IsoquantPricing::from([
        (
            "deepseek-v4.1-flash-1017-fast".to_owned(),
            IsoquantModelPricing {
                input_usd_per_million: 0.035,
                output_usd_per_million: 0.37,
                cached_input_usd_per_million: Some(0.005),
            },
        ),
        (
            "glm-5.3-flash".to_owned(),
            IsoquantModelPricing {
                input_usd_per_million: 0.07,
                output_usd_per_million: 0.15,
                cached_input_usd_per_million: Some(0.025),
            },
        ),
    ])
}

/// What an operator runs one Isoquant leg against: the key, the Chat
/// Completions base URL, and the pricing that estimates its cost.
#[derive(Clone, Debug)]
pub struct IsoquantConfig {
    pub api_key: String,
    pub base_url: String,
    pub pricing: IsoquantPricing,
}

impl IsoquantConfig {
    pub fn new(api_key: impl Into<String>, base_url: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: base_url.into(),
            pricing: default_isoquant_pricing(),
        }
    }

    pub fn with_pricing(mut self, pricing: IsoquantPricing) -> Self {
        self.pricing = pricing;
        self
    }
}

/// The priced cost of one Isoquant turn, broken into the source
/// `generation-cost.ts` detail members: `input` prices fresh input,
/// `output` prices output, and `input_cache_read` prices cache reads when
/// any rode the cached rate. `total` is the billed sum, like the settled
/// usage. Unlisted models report nothing, like the source: tokens without
/// cost. A cached count above the input count fails closed, like the
/// negative-fresh guard.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CostDetails {
    pub total: Option<f64>,
    pub input: Option<f64>,
    pub output: Option<f64>,
    pub input_cache_read: Option<f64>,
}

impl CostDetails {
    /// The span attribute payload: only priced members ride, so an
    /// unmeasured leg serializes to nothing instead of zero-filled cost.
    pub fn to_json(&self) -> serde_json::Map<String, serde_json::Value> {
        let mut members = serde_json::Map::new();
        for (name, value) in [
            ("total", self.total),
            ("input", self.input),
            ("output", self.output),
            ("input_cache_read", self.input_cache_read),
        ] {
            if let Some(value) = value {
                members.insert(name.into(), serde_json::Value::from(value));
            }
        }
        members
    }

    /// A provider-reported total, like the source `measuredCost`.
    pub fn measured(total: f64) -> Option<Self> {
        if total.is_finite() && total >= 0.0 {
            Some(Self {
                total: Some(total),
                ..Self::default()
            })
        } else {
            None
        }
    }
}

/// The priced cost of one Isoquant turn: cached input rides the cached rate
/// (falling back to the input rate), fresh input and output ride theirs.
/// Unlisted models report nothing, like the source: tokens without cost.
pub fn estimate_cost_details(
    pricing: &IsoquantPricing,
    model: &str,
    input_tokens: u64,
    cached_input_tokens: u64,
    output_tokens: u64,
) -> Option<CostDetails> {
    let rate = pricing.get(model)?;
    let cached = cached_input_tokens.min(input_tokens);
    let fresh = input_tokens - cached;
    if cached_input_tokens > input_tokens {
        return None;
    }
    let cached_rate = rate
        .cached_input_usd_per_million
        .unwrap_or(rate.input_usd_per_million);
    let input = fresh as f64 * rate.input_usd_per_million / 1_000_000.0;
    let output = output_tokens as f64 * rate.output_usd_per_million / 1_000_000.0;
    let input_cache_read = (cached > 0).then(|| cached as f64 * cached_rate / 1_000_000.0);
    let total = input + output + input_cache_read.unwrap_or(0.0);
    Some(CostDetails {
        total: Some(total),
        input: Some(input),
        output: Some(output),
        input_cache_read,
    })
}

/// The priced cost of one Isoquant turn: cached input rides the cached rate
/// (falling back to the input rate), fresh input and output ride theirs.
/// Unlisted models report nothing, like the source: tokens without cost.
pub fn estimate_cost(
    pricing: &IsoquantPricing,
    model: &str,
    input_tokens: u64,
    cached_input_tokens: u64,
    output_tokens: u64,
) -> Option<f64> {
    estimate_cost_details(
        pricing,
        model,
        input_tokens,
        cached_input_tokens,
        output_tokens,
    )
    .and_then(|details| details.total)
}
