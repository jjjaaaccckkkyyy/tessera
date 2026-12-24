//! Isoquant Rig provider client (`https://rig.rs/docs/concepts/provider_clients`),
//! dialect policy, pricing, and cost estimation.
//!
//! Isoquant speaks the OpenAI Chat Completions format with `reasoning_content`
//! replay (`Quirks::reasoning_field = Some("reasoning_content")`). Declaring it
//! as a Rig [`Dialect`] and [`Isoquant`] provider client lets Rig's driver own
//! transport, framing, reasoning replay, and GenAI telemetry (`gen_ai.provider.name = "isoquant"`).

use std::collections::BTreeMap;

use rig_core::client::env::EnvError;
use rig_core::driver::Model;
use rig_core::error::ProviderError;
use rig_core::http_client::HttpClientExt;
use rig_core::model::ModelList;
use rig_core::providers::openai::OpenAI;
use rig_core::providers::openai::wire::{Chat, Dialect, OpenAIConfig, Quirks};

/// Provider key: the dialect name, `Origin::provider`, and `gen_ai.provider.name`.
pub const PROVIDER_NAME: &str = "isoquant";

pub const DEFAULT_ISOQUANT_BASE_URL: &str = "https://api.isoquant.ai/v1";

const fn isoquant_quirks() -> Quirks {
    let mut quirks = Quirks::openai();
    // Isoquant thinking models replay assistant reasoning under `reasoning_content`.
    quirks.reasoning_field = Some("reasoning_content");
    quirks
}

const fn isoquant_dialect() -> Dialect {
    let mut dialect =
        Dialect::gateway(PROVIDER_NAME, DEFAULT_ISOQUANT_BASE_URL, "ISOQUANT_API_KEY");
    dialect.base_url_env = Some("ISOQUANT_BASE_URL");
    dialect.request_id_header = Some("x-request-id");
    dialect.with_quirks(isoquant_quirks())
}

/// Rig OpenAI-compatible dialect for Isoquant Chat Completions.
pub const ISOQUANT: Dialect = isoquant_dialect();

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
            "deepseek-v4.1-flash".to_owned(),
            IsoquantModelPricing {
                input_usd_per_million: 0.060,
                output_usd_per_million: 0.390,
                cached_input_usd_per_million: Some(0.005),
            },
        ),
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

fn parse_nano_usd_per_million(value: Option<&serde_json::Value>) -> Option<f64> {
    let raw = match value? {
        serde_json::Value::String(s) => s.trim().parse::<f64>().ok()?,
        serde_json::Value::Number(n) => n.as_f64()?,
        _ => return None,
    };
    (raw.is_finite() && raw >= 0.0).then_some(raw / 1_000.0)
}

/// Parse Isoquant `GET /v1/models` JSON into per-model USD/million rates.
///
/// Isoquant encodes prices under `data[].isoquant.pricing` in nano-USD per
/// token (1 nano-USD/token = $0.001/M tokens), as strings or JSON numbers.
pub fn parse_models_pricing(body: &serde_json::Value) -> IsoquantPricing {
    let mut pricing = IsoquantPricing::new();
    let Some(models) = body.get("data").and_then(serde_json::Value::as_array) else {
        return pricing;
    };
    for entry in models {
        let Some(id) = entry
            .get("id")
            .and_then(serde_json::Value::as_str)
            .filter(|id| !id.is_empty())
        else {
            continue;
        };
        let Some(rates) = entry.pointer("/isoquant/pricing") else {
            continue;
        };
        let (Some(input), Some(output)) = (
            parse_nano_usd_per_million(rates.get("input_nano_usd_per_token")),
            parse_nano_usd_per_million(rates.get("output_nano_usd_per_token")),
        ) else {
            continue;
        };
        let cached_input = parse_nano_usd_per_million(rates.get("cached_input_nano_usd_per_token"));
        pricing.insert(
            id.to_owned(),
            IsoquantModelPricing {
                input_usd_per_million: input,
                output_usd_per_million: output,
                cached_input_usd_per_million: cached_input,
            },
        );
    }
    pricing
}

/// Configuration for the [`Isoquant`] Rig provider client: API key, Chat
/// Completions base URL, and per-model fallback pricing.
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

    /// Build a config targeting [`DEFAULT_ISOQUANT_BASE_URL`].
    pub fn with_key(api_key: impl Into<String>) -> Self {
        Self::new(api_key, DEFAULT_ISOQUANT_BASE_URL)
    }

    /// Read `ISOQUANT_API_KEY` (and optional `ISOQUANT_BASE_URL`) from the
    /// environment using Rig's [`ISOQUANT`] dialect rules.
    pub fn from_env() -> Result<Self, EnvError> {
        let openai = OpenAIConfig::from_env_with(&ISOQUANT)?;
        Ok(Self {
            api_key: openai.api_key.expose().to_owned(),
            base_url: openai.base_url,
            pricing: default_isoquant_pricing(),
        })
    }

    pub fn with_base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    pub fn with_pricing(mut self, pricing: IsoquantPricing) -> Self {
        self.pricing = pricing;
        self
    }

    /// Fetch live per-model pricing from `GET {base_url}/models`.
    pub async fn fetch_pricing(&self) -> Result<IsoquantPricing, String> {
        let url = format!("{}/models", self.base_url.trim_end_matches('/'));
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .map_err(|err| format!("build http client: {err}"))?;
        let resp = client
            .get(&url)
            .bearer_auth(&self.api_key)
            .send()
            .await
            .map_err(|err| format!("fetch {url}: {err}"))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(format!("fetch {url}: HTTP {status}"));
        }
        let body: serde_json::Value = resp
            .json()
            .await
            .map_err(|err| format!("decode {url}: {err}"))?;
        Ok(parse_models_pricing(&body))
    }

    /// Convert into Rig's [`OpenAIConfig`] bound to the [`ISOQUANT`] dialect.
    pub fn to_openai_config(&self) -> OpenAIConfig {
        OpenAIConfig::with_key(&ISOQUANT, self.api_key.clone()).with_base_url(self.base_url.clone())
    }

    /// Connect this configuration to a custom Rig HTTP transport.
    pub fn connect(self, http: impl HttpClientExt + 'static) -> Isoquant {
        let inner = self.to_openai_config().connect(http);
        Isoquant {
            config: self,
            inner,
        }
    }

    /// Build an [`Isoquant`] client on Rig's shared reqwest transport.
    pub fn client(self) -> Isoquant {
        let inner = self.to_openai_config().client();
        Isoquant {
            config: self,
            inner,
        }
    }
}

/// First-class Rig provider client for Isoquant.
///
/// Mirrors Rig's provider client contract (`new`, `from_env`, `with_http`,
/// `config`, `completion`, `chat`, `list_models`, `verify`) on top of the
/// [`ISOQUANT`] OpenAI-compatible dialect. Cheap to clone and share.
#[derive(Clone, Debug)]
pub struct Isoquant {
    config: IsoquantConfig,
    inner: OpenAI,
}

impl Isoquant {
    /// Isoquant client with `api_key` at [`DEFAULT_ISOQUANT_BASE_URL`], on Rig's
    /// shared reqwest transport.
    pub fn new(api_key: impl Into<String>) -> Self {
        IsoquantConfig::with_key(api_key).client()
    }

    /// Isoquant client from `ISOQUANT_API_KEY` (and optional `ISOQUANT_BASE_URL`),
    /// on Rig's shared reqwest transport.
    pub fn from_env() -> Result<Self, EnvError> {
        Ok(IsoquantConfig::from_env()?.client())
    }

    /// Isoquant client from an explicit [`IsoquantConfig`].
    pub fn from_config(config: IsoquantConfig) -> Self {
        config.client()
    }

    /// Isoquant client bound to a custom Rig HTTP transport.
    pub fn connect(config: IsoquantConfig, http: impl HttpClientExt + 'static) -> Self {
        config.connect(http)
    }

    /// Replace the underlying HTTP transport (for custom timeouts, middleware,
    /// or test doubles).
    pub fn with_http(self, http: impl HttpClientExt + 'static) -> Self {
        self.config.connect(http)
    }

    /// Override the base URL and rebuild the underlying client.
    pub fn with_base_url(self, base_url: impl Into<String>) -> Self {
        self.config.with_base_url(base_url).client()
    }

    /// Override per-model fallback pricing.
    pub fn with_pricing(mut self, pricing: IsoquantPricing) -> Self {
        self.config.pricing = pricing;
        self
    }

    /// The configuration this client sends with.
    pub fn config(&self) -> &IsoquantConfig {
        &self.config
    }

    /// Per-model USD pricing table for cost estimation when Isoquant omits cost.
    pub fn pricing(&self) -> &IsoquantPricing {
        &self.config.pricing
    }

    /// Build a completion model (Isoquant's primary route is Chat Completions).
    pub fn completion(&self, model: impl Into<String>) -> Model<Chat> {
        self.chat(model)
    }

    /// Build a Chat Completions model for `model`.
    pub fn chat(&self, model: impl Into<String>) -> Model<Chat> {
        self.inner.chat(model)
    }

    /// List models served by this Isoquant endpoint.
    pub async fn list_models(&self) -> Result<ModelList, Box<ProviderError>> {
        self.inner.list_models().await.map_err(Box::new)
    }

    /// Verify that the configured Isoquant credential is accepted.
    pub async fn verify(&self) -> Result<(), Box<ProviderError>> {
        self.inner.verify().await.map_err(Box::new)
    }
}

/// Module-level constructor matching `rig_core::providers::<vendor>::from_env`.
pub fn from_env() -> Result<Isoquant, EnvError> {
    Isoquant::from_env()
}

/// Module-level constructor matching `rig_core::providers::<vendor>::new`.
pub fn new(api_key: impl Into<String>) -> Isoquant {
    Isoquant::new(api_key)
}

/// The priced cost of one Isoquant turn, broken into the source
/// `generation-cost.ts` detail members: `input` prices fresh input,
/// `output` prices output, and `input_cache_read` prices cache reads when
/// any rode the cached rate. `total` is the billed sum, like the settled
/// usage. Unlisted models report nothing, like the source: tokens without
/// cost. A cached count above the input count fails closed, like the
/// negative-fresh guard.
pub use tessera_core::types::CostDetails;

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
    let Some(rate) = pricing.get(model) else {
        log::debug!(model; "isoquant pricing lookup missed");
        return None;
    };
    let cached = cached_input_tokens.min(input_tokens);
    let fresh = input_tokens - cached;
    if cached_input_tokens > input_tokens {
        log::debug!(
            model,
            input_tokens,
            cached_input_tokens;
            "isoquant cached tokens exceed input"
        );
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

#[cfg(test)]
mod tests {
    use super::*;
    use rig_core::completion::ReplayTarget;
    use rig_core::wire::Wire;

    #[test]
    fn isoquant_dialect_identifies_provider_and_replays_reasoning_content() {
        assert_eq!(ISOQUANT.name, "isoquant");
        assert_eq!(ISOQUANT.base_url, DEFAULT_ISOQUANT_BASE_URL);
        assert_eq!(ISOQUANT.api_key_env, "ISOQUANT_API_KEY");
        assert_eq!(ISOQUANT.base_url_env, Some("ISOQUANT_BASE_URL"));
        assert_eq!(ISOQUANT.request_id_header, Some("x-request-id"));
        assert_eq!(ISOQUANT.quirks.reasoning_field, Some("reasoning_content"));

        let client = Isoquant::new("sk-iq-test");
        let model = client.completion("glm-5.3-flash");
        assert_eq!(model.wire.provider(), "isoquant");
        assert_eq!(model.wire.describe().name, "isoquant");
        assert!(model.wire.accepts("glm-5.3-flash").foreign_reasoning);
    }

    #[test]
    fn default_pricing_includes_deepseek_v4_1_flash() {
        let pricing = default_isoquant_pricing();
        let deepseek = pricing
            .get("deepseek-v4.1-flash")
            .expect("deepseek-v4.1-flash rate present");
        assert_eq!(deepseek.input_usd_per_million, 0.060);
        assert_eq!(deepseek.output_usd_per_million, 0.390);
        assert_eq!(deepseek.cached_input_usd_per_million, Some(0.005));
    }

    #[test]
    fn parse_models_pricing_reads_string_and_numeric_nano_usd_rates() {
        let body = serde_json::json!({
            "data": [
                {
                    "id": "deepseek-v4.1-flash",
                    "isoquant": {
                        "pricing": {
                            "input_nano_usd_per_token": "60",
                            "output_nano_usd_per_token": "390",
                            "cached_input_nano_usd_per_token": "5"
                        }
                    }
                },
                {
                    "id": "glm-5.3-flash",
                    "isoquant": {
                        "pricing": {
                            "input_nano_usd_per_token": 70,
                            "output_nano_usd_per_token": 150,
                            "cached_input_nano_usd_per_token": 29
                        }
                    }
                },
                {
                    "id": "missing-pricing"
                },
                {
                    "id": "bad-rate",
                    "isoquant": {
                        "pricing": {
                            "input_nano_usd_per_token": "-1",
                            "output_nano_usd_per_token": "100"
                        }
                    }
                }
            ]
        });
        let pricing = parse_models_pricing(&body);
        assert_eq!(pricing.len(), 2);
        assert_eq!(
            pricing["deepseek-v4.1-flash"],
            IsoquantModelPricing {
                input_usd_per_million: 0.060,
                output_usd_per_million: 0.390,
                cached_input_usd_per_million: Some(0.005),
            }
        );
        assert_eq!(
            pricing["glm-5.3-flash"],
            IsoquantModelPricing {
                input_usd_per_million: 0.070,
                output_usd_per_million: 0.150,
                cached_input_usd_per_million: Some(0.029),
            }
        );
    }
}
