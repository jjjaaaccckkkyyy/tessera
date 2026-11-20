//! Operator configuration. Every knob is a clap flag with an env twin, so the
//! precedence is flag > env > default; `RunConfig::from_args` then applies the
//! boot validations clap cannot express and reports the env name that failed.

use std::fmt;

use serde_json::Value;

use crate::envelope::{
    InferencePolicy, InferenceRoute, https_or_loopback_http, parse_inference_policy,
};
use crate::keys::DEFAULT_KEY_PREFIX;

/// Db 24 on the shared dev server; dbs 0..=23 belong to other projects.
pub const DEV_REDIS_URI: &str = "redis://:password@localhost:6382/24";
pub const DEFAULT_OPENROUTER_MODEL: &str = "deepseek/deepseek-v4.1-flash-1017";
pub const DEFAULT_INTAKE_PORT: u16 = 8090;
/// The SQS visibility timeout plus the reclaim margin; a stale budget at or
/// under it would expire envelopes that are still being worked.
pub const STALE_ENVELOPE_FLOOR_MS: u64 = 35_000;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("missing required configuration: {0}")]
    Missing(String),
    #[error("invalid configuration: {0}")]
    Invalid(String),
}

fn invalid(message: impl Into<String>) -> ConfigError {
    ConfigError::Invalid(message.into())
}

#[derive(Debug, Clone, clap::Args)]
pub struct RunArgs {
    /// Intake keys: a JSON array of `{name, key, actor?}`.
    #[arg(long = "keys-json", env = "INTAKE_KEYS_JSON", hide_env_values = true)]
    pub keys_json: Option<String>,
    /// Intake listen port; 0 asks the kernel for one.
    #[arg(long, env = "INTAKE_PORT", default_value_t = DEFAULT_INTAKE_PORT)]
    pub port: u16,
    /// Request bodies above this size are logged at WARN and still processed.
    #[arg(long, env = "INTAKE_BODY_WARN_BYTES", default_value_t = 1_048_576)]
    pub body_warn_bytes: usize,
    /// How long a committed messageId absorbs retries.
    #[arg(long, env = "INTAKE_SEEN_TTL_SECONDS", default_value_t = 3600)]
    pub seen_ttl_seconds: u64,
    /// Queue depth at which intake answers 503; derived from the drain tier when unset.
    #[arg(long, env = "INTAKE_MAX_BACKLOG")]
    pub max_backlog: Option<u64>,
    #[arg(long, env = "WORKER_CONCURRENCY", default_value_t = 4)]
    pub worker_concurrency: u64,
    #[arg(long, env = "STALE_ENVELOPE_MS", default_value_t = 120_000)]
    pub stale_envelope_ms: u64,
    #[arg(long, env = "SQS_QUEUE_URL")]
    pub sqs_queue_url: Option<String>,
    /// Bucket for envelopes over the SQS inline bound; unset disables the claim-check.
    #[arg(long, env = "SQS_CLAIM_BUCKET")]
    pub sqs_claim_bucket: Option<String>,
    /// Endpoint override for SQS and S3 (LocalStack).
    #[arg(long, env = "SQS_ENDPOINT_URL")]
    pub sqs_endpoint_url: Option<String>,
    #[arg(long, env = "REDIS_URI", default_value = DEV_REDIS_URI, hide_env_values = true)]
    pub redis_uri: String,
    #[arg(long, env = "REDIS_KEY_PREFIX", default_value = DEFAULT_KEY_PREFIX)]
    pub redis_key_prefix: String,
    #[arg(long, env = "OPENROUTER_API_KEY", hide_env_values = true)]
    pub openrouter_api_key: Option<String>,
    /// The default route when neither the envelope nor INFERENCE_ROUTING names one.
    #[arg(long, env = "OPENROUTER_MODEL", default_value = DEFAULT_OPENROUTER_MODEL)]
    pub openrouter_model: String,
    /// The operator default inference policy, as an Envelope `inference` JSON array.
    #[arg(long, env = "INFERENCE_ROUTING")]
    pub inference_routing: Option<String>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct IntakeKey {
    pub name: String,
    pub key: String,
    /// May send `actor` and inline MCP servers with `actor: true`.
    pub actor: bool,
}

impl fmt::Debug for IntakeKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IntakeKey")
            .field("name", &self.name)
            .field("key", &"<redacted>")
            .field("actor", &self.actor)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct IntakeConfig {
    pub port: u16,
    pub keys: Vec<IntakeKey>,
    pub body_warn_bytes: usize,
    pub seen_ttl_seconds: u64,
    pub max_backlog: u64,
}

#[derive(Clone)]
pub struct InferenceConfig {
    pub openrouter_api_key: Option<String>,
    pub default_route: InferencePolicy,
}

impl fmt::Debug for InferenceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InferenceConfig")
            .field(
                "openrouter_api_key",
                &self.openrouter_api_key.as_ref().map(|_| "<redacted>"),
            )
            .field("default_route", &self.default_route)
            .finish()
    }
}

#[derive(Clone, Debug)]
pub struct RedisConfig {
    pub uri: String,
    pub key_prefix: String,
}

#[derive(Clone, Debug)]
pub struct SqsConfig {
    pub queue_url: String,
    pub claim_bucket: Option<String>,
    pub endpoint_url: Option<String>,
}

#[derive(Clone, Debug)]
pub struct WorkerConfig {
    pub concurrency: u64,
    pub stale_envelope_ms: u64,
}

#[derive(Clone, Debug)]
pub struct RunConfig {
    pub intake: IntakeConfig,
    pub redis: RedisConfig,
    pub sqs: SqsConfig,
    pub inference: InferenceConfig,
    pub worker: WorkerConfig,
}

fn present(value: &Option<String>) -> Option<&str> {
    value.as_deref().filter(|v| !v.trim().is_empty())
}

impl RunConfig {
    pub fn from_args(args: &RunArgs) -> Result<Self, ConfigError> {
        let keys = parse_intake_keys("INTAKE_KEYS_JSON", args.keys_json.as_deref())?;
        let queue_url = present(&args.sqs_queue_url)
            .ok_or_else(|| ConfigError::Missing("SQS_QUEUE_URL".into()))?
            .to_owned();
        if !https_or_loopback_http(&queue_url) {
            return Err(invalid(
                "SQS_QUEUE_URL must be https (loopback http allowed)",
            ));
        }
        let claim_bucket = present(&args.sqs_claim_bucket).map(str::to_owned);
        if let Some(bucket) = &claim_bucket
            && !is_bucket_name(bucket)
        {
            return Err(invalid(
                "SQS_CLAIM_BUCKET must be a bucket name, not a URL or path",
            ));
        }
        let endpoint_url = present(&args.sqs_endpoint_url).map(str::to_owned);
        if let Some(endpoint) = &endpoint_url
            && url::Url::parse(endpoint).is_err()
        {
            return Err(invalid("SQS_ENDPOINT_URL must be a URL"));
        }
        if args.seen_ttl_seconds < 1 {
            return Err(invalid("INTAKE_SEEN_TTL_SECONDS must be at least 1"));
        }
        if args.worker_concurrency < 1 {
            return Err(invalid("WORKER_CONCURRENCY must be at least 1"));
        }
        if args.stale_envelope_ms <= STALE_ENVELOPE_FLOOR_MS {
            return Err(invalid(format!(
                "STALE_ENVELOPE_MS must be greater than {STALE_ENVELOPE_FLOOR_MS}"
            )));
        }
        let max_backlog = match args.max_backlog {
            Some(0) => return Err(invalid("INTAKE_MAX_BACKLOG must be at least 1")),
            Some(explicit) => explicit,
            None => intake_max_backlog_default(args.worker_concurrency, args.stale_envelope_ms),
        };
        let default_route = match present(&args.inference_routing) {
            Some(raw) => parse_inference_routing(raw)?,
            None => {
                if args.openrouter_model.trim().is_empty() {
                    return Err(invalid("OPENROUTER_MODEL must not be empty"));
                }
                vec![InferenceRoute::openrouter(args.openrouter_model.trim())]
            }
        };
        Ok(Self {
            intake: IntakeConfig {
                port: args.port,
                keys,
                body_warn_bytes: args.body_warn_bytes,
                seen_ttl_seconds: args.seen_ttl_seconds,
                max_backlog,
            },
            redis: RedisConfig {
                uri: args.redis_uri.clone(),
                key_prefix: args.redis_key_prefix.clone(),
            },
            sqs: SqsConfig {
                queue_url,
                claim_bucket,
                endpoint_url,
            },
            inference: InferenceConfig {
                openrouter_api_key: present(&args.openrouter_api_key).map(str::to_owned),
                default_route,
            },
            worker: WorkerConfig {
                concurrency: args.worker_concurrency,
                stale_envelope_ms: args.stale_envelope_ms,
            },
        })
    }
}

fn parse_inference_routing(raw: &str) -> Result<InferencePolicy, ConfigError> {
    const WANT: &str = "INFERENCE_ROUTING must be a non-empty JSON array of inference routes";
    let value: Value = serde_json::from_str(raw).map_err(|e| invalid(format!("{WANT} ({e})")))?;
    if !value.is_array() {
        return Err(invalid(WANT));
    }
    parse_inference_policy(&value).map_err(|detail| invalid(format!("{WANT} ({detail})")))
}

/// Half of what the drain tier can work through inside the stale budget at
/// one envelope per 15 s per worker, and never below 1.
pub fn intake_max_backlog_default(worker_concurrency: u64, stale_envelope_ms: u64) -> u64 {
    (worker_concurrency.saturating_mul(stale_envelope_ms) / 15_000 / 2).max(1)
}

/// S3 general-purpose bucket naming: 3..=63 of `a-z0-9.-`, alphanumeric at
/// both ends.
fn is_bucket_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (3..=63).contains(&bytes.len())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'.' || *b == b'-')
        && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
}

/// Parses an intake key registry. `option` names the setting in errors.
pub fn parse_intake_keys(option: &str, raw: Option<&str>) -> Result<Vec<IntakeKey>, ConfigError> {
    let raw = raw
        .filter(|r| !r.trim().is_empty())
        .ok_or_else(|| ConfigError::Missing(option.into()))?;
    let value: Value =
        serde_json::from_str(raw).map_err(|_| invalid(format!("{option} is not valid JSON")))?;
    let Value::Array(entries) = value else {
        return Err(invalid(format!(
            "{option} must be a JSON array of key entries"
        )));
    };
    if entries.is_empty() {
        return Err(invalid(format!(
            "{option} must contain at least one key entry"
        )));
    }
    let mut keys: Vec<IntakeKey> = Vec::with_capacity(entries.len());
    for (i, entry) in entries.iter().enumerate() {
        let Value::Object(map) = entry else {
            return Err(invalid(format!("{option}[{i}] must be an object")));
        };
        let unknown: Vec<&str> = map
            .keys()
            .map(String::as_str)
            .filter(|k| !["name", "key", "actor"].contains(k))
            .collect();
        if !unknown.is_empty() {
            return Err(invalid(format!(
                "{option}[{i}] has unknown key(s): {}",
                unknown.join(", ")
            )));
        }
        let text = |field: &str| match map.get(field) {
            Some(Value::String(s)) if !s.is_empty() => Ok(s.clone()),
            _ => Err(invalid(format!(
                "{option}[{i}].{field} must be a non-empty string"
            ))),
        };
        let name = text("name")?;
        let key = text("key")?;
        let actor = match map.get("actor") {
            None => false,
            Some(Value::Bool(actor)) => *actor,
            Some(_) => return Err(invalid(format!("{option}[{i}].actor must be a boolean"))),
        };
        if let Some(j) = keys.iter().position(|k| k.name == name) {
            return Err(invalid(format!(
                "{option}[{i}].name ('{name}') duplicates {option}[{j}].name — key names must be unique"
            )));
        }
        if let Some(j) = keys.iter().position(|k| k.key == key) {
            return Err(invalid(format!(
                "{option}[{i}].key duplicates {option}[{j}].key — key values must be unique"
            )));
        }
        keys.push(IntakeKey { name, key, actor });
    }
    Ok(keys)
}
