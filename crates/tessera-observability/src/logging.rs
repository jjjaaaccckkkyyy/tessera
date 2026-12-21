use std::io::Write;

use chrono::{SecondsFormat, Utc};
use log::kv::{Key, Value as KvValue, VisitSource};
use serde_json::{Map, Value, json};
use tessera_core::log_context;

pub const RUST_LOG_ENV: &str = "RUST_LOG";
pub const LOG_FORMAT_ENV: &str = "LOG_FORMAT";
pub const DEFAULT_LOG_FILTER: &str = "info";

pub type EnvLogger = env_logger::Logger;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogInitOutcome {
    Initialized,
    AlreadyInitialized,
    Skipped,
}

#[derive(Debug, thiserror::Error)]
pub enum LogInitError {
    #[error("invalid {RUST_LOG_ENV} filter `{value}`: {reason}")]
    InvalidFilter { value: String, reason: String },
    #[error("invalid {RUST_LOG_ENV} value `{value}`: not valid UTF-8")]
    NonUnicodeFilter { value: String },
    #[error("invalid {LOG_FORMAT_ENV} value `{value}`: expected text, compact, or json")]
    InvalidFormat { value: String },
}

impl LogFormat {
    pub fn parse(raw: Option<&str>) -> Result<Self, LogInitError> {
        let Some(raw) = raw else {
            return Ok(Self::Text);
        };
        match raw.trim().to_ascii_lowercase().as_str() {
            "text" | "compact" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            _ => Err(LogInitError::InvalidFormat {
                value: raw.to_owned(),
            }),
        }
    }
}

fn is_valid_level(level: &str) -> bool {
    matches!(
        level.to_ascii_lowercase().as_str(),
        "off" | "error" | "warn" | "info" | "debug" | "trace"
    )
}

fn is_valid_target(target: &str) -> bool {
    !target.is_empty()
        && target
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b':'))
}

/// Strictly validate a `RUST_LOG` filter expression before handing it to
/// `env_logger`, because `env_logger::Builder::parse_filters` silently warns
/// and ignores invalid directives instead of returning an error.
pub fn validate_rust_log(raw: &str) -> Result<(), LogInitError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let (directives, _regex) = trimmed.split_once('/').unwrap_or((trimmed, ""));
    for part in directives.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((target, rest)) = part.split_once('=') {
            if rest.contains('=') {
                return Err(LogInitError::InvalidFilter {
                    value: raw.to_owned(),
                    reason: format!("malformed directive `{part}`"),
                });
            }
            if !is_valid_target(target) {
                return Err(LogInitError::InvalidFilter {
                    value: raw.to_owned(),
                    reason: format!("invalid module target `{target}`"),
                });
            }
            if !is_valid_level(rest) {
                return Err(LogInitError::InvalidFilter {
                    value: raw.to_owned(),
                    reason: format!("unknown log level `{rest}`"),
                });
            }
        } else if !is_valid_level(part) && !is_valid_target(part) {
            return Err(LogInitError::InvalidFilter {
                value: raw.to_owned(),
                reason: format!("invalid directive `{part}`"),
            });
        }
    }
    Ok(())
}

struct JsonKvVisitor<'a>(&'a mut Map<String, Value>);

impl<'kvs> VisitSource<'kvs> for JsonKvVisitor<'_> {
    fn visit_pair(&mut self, key: Key<'kvs>, value: KvValue<'kvs>) -> Result<(), log::kv::Error> {
        let json_val = if let Some(b) = value.to_bool() {
            Value::Bool(b)
        } else if let Some(i) = value.to_i64() {
            Value::from(i)
        } else if let Some(u) = value.to_u64() {
            Value::from(u)
        } else if let Some(f) = value.to_f64() {
            serde_json::Number::from_f64(f)
                .map_or_else(|| Value::String(value.to_string()), Value::Number)
        } else {
            Value::String(value.to_string())
        };
        self.0.insert(key.as_str().to_owned(), json_val);
        Ok(())
    }
}

struct TextKvVisitor<'a>(&'a mut Vec<(String, String)>);

impl<'kvs> VisitSource<'kvs> for TextKvVisitor<'_> {
    fn visit_pair(&mut self, key: Key<'kvs>, value: KvValue<'kvs>) -> Result<(), log::kv::Error> {
        let key_str = key.as_str();
        let val_str = value.to_string();
        if let Some(existing) = self.0.iter_mut().find(|(k, _)| k == key_str) {
            existing.1 = val_str;
        } else {
            self.0.push((key_str.to_owned(), val_str));
        }
        Ok(())
    }
}

/// Format one `log::Record` as a single structured JSON line, merging active
/// `log_context` fields with the record's own key-value pairs and message.
pub fn format_record_json(record: &log::Record<'_>) -> String {
    let mut fields = Map::new();
    for (k, v) in log_context::current_fields() {
        fields.insert(k.to_owned(), Value::String(v));
    }
    let mut visitor = JsonKvVisitor(&mut fields);
    let _ = record.key_values().visit(&mut visitor);
    fields.insert(
        "message".to_owned(),
        Value::String(record.args().to_string()),
    );

    let line = json!({
        "timestamp": Utc::now().to_rfc3339_opts(SecondsFormat::Micros, true),
        "level": record.level().as_str(),
        "target": record.target(),
        "fields": fields,
    });
    serde_json::to_string(&line).unwrap_or_else(|_| {
        format!(
            "{{\"level\":\"{}\",\"target\":\"{}\",\"fields\":{{\"message\":\"<json encode failed>\"}}}}",
            record.level(),
            record.target()
        )
    })
}

/// Format one `log::Record` as a compact single-line text entry with trailing
/// context and key-value fields.
pub fn format_record_text(record: &log::Record<'_>) -> String {
    let ts = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
    let mut pairs: Vec<(String, String)> = log_context::current_fields()
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v))
        .collect();
    let mut visitor = TextKvVisitor(&mut pairs);
    let _ = record.key_values().visit(&mut visitor);

    let mut out = format!(
        "{ts} {:<5} {}: {}",
        record.level(),
        record.target(),
        record.args()
    );
    for (k, v) in pairs {
        out.push(' ');
        out.push_str(&k);
        out.push('=');
        out.push_str(&v);
    }
    out
}

/// Build an `env_logger::Logger` after strictly validating `filter_raw`.
pub fn build_logger(
    filter_raw: Option<&str>,
    default_directive: &str,
    format: LogFormat,
    is_test: bool,
) -> Result<env_logger::Logger, LogInitError> {
    let spec = filter_raw.unwrap_or(default_directive);
    validate_rust_log(spec)?;

    let mut builder = env_logger::Builder::new();
    builder
        .is_test(is_test)
        .target(env_logger::Target::Stderr)
        .parse_filters(spec);
    match format {
        LogFormat::Text => {
            builder.format(|buf, record| writeln!(buf, "{}", format_record_text(record)));
        }
        LogFormat::Json => {
            builder.format(|buf, record| writeln!(buf, "{}", format_record_json(record)));
        }
    }
    Ok(builder.build())
}

fn read_env(name: &str) -> Result<Option<String>, LogInitError> {
    match std::env::var(name) {
        Ok(val) => Ok(Some(val)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(os)) => {
            let value = os.to_string_lossy().into_owned();
            if name == RUST_LOG_ENV {
                Err(LogInitError::NonUnicodeFilter { value })
            } else {
                Err(LogInitError::InvalidFormat { value })
            }
        }
    }
}

pub fn init_logging(default_directive: &str) -> Result<LogInitOutcome, LogInitError> {
    let rust_log = read_env(RUST_LOG_ENV)?;
    let log_format = read_env(LOG_FORMAT_ENV)?;
    let format = LogFormat::parse(log_format.as_deref())?;
    let logger = build_logger(rust_log.as_deref(), default_directive, format, false)?;
    let max_level = logger.filter();
    match log::set_boxed_logger(Box::new(logger)) {
        Ok(()) => {
            log::set_max_level(max_level);
            Ok(LogInitOutcome::Initialized)
        }
        Err(_) => Ok(LogInitOutcome::AlreadyInitialized),
    }
}

/// Opt-in test logger for local debugging: no-op unless `RUST_LOG` is set.
/// Uses `env_logger`'s test writer so `cargo test` captures output per test
/// unless run with `--nocapture`.
pub fn init_test_logging() -> LogInitOutcome {
    let Ok(rust_log) = std::env::var(RUST_LOG_ENV) else {
        return LogInitOutcome::Skipped;
    };
    let format =
        LogFormat::parse(std::env::var(LOG_FORMAT_ENV).ok().as_deref()).unwrap_or(LogFormat::Text);
    let Ok(logger) = build_logger(Some(&rust_log), DEFAULT_LOG_FILTER, format, true) else {
        return LogInitOutcome::Skipped;
    };
    let max_level = logger.filter();
    match log::set_boxed_logger(Box::new(logger)) {
        Ok(()) => {
            log::set_max_level(max_level);
            LogInitOutcome::Initialized
        }
        Err(_) => LogInitOutcome::AlreadyInitialized,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_format_defaults_to_text_and_accepts_known_variants() {
        assert_eq!(LogFormat::parse(None).expect("default"), LogFormat::Text);
        for raw in ["text", "compact", " TEXT ", "Compact"] {
            assert_eq!(
                LogFormat::parse(Some(raw)).expect("valid text format"),
                LogFormat::Text,
                "raw={raw}"
            );
        }
        for raw in ["json", " JSON ", "Json"] {
            assert_eq!(
                LogFormat::parse(Some(raw)).expect("valid json format"),
                LogFormat::Json,
                "raw={raw}"
            );
        }
    }

    #[test]
    fn log_format_rejects_empty_and_unknown_values_naming_the_env_var() {
        for raw in ["", "   ", "xml", "yaml", "pretty"] {
            let err = LogFormat::parse(Some(raw)).expect_err("invalid format must fail");
            assert!(matches!(err, LogInitError::InvalidFormat { .. }));
            let msg = err.to_string();
            assert!(msg.contains(LOG_FORMAT_ENV), "missing env var name: {msg}");
        }
    }

    #[test]
    fn validate_rust_log_accepts_valid_specs_and_rejects_bad_levels_naming_rust_log() {
        assert!(validate_rust_log(DEFAULT_LOG_FILTER).is_ok());
        assert!(validate_rust_log("tessera=debug,warn").is_ok());
        assert!(validate_rust_log("info,tessera_http=debug,tessera_worker=trace").is_ok());
        assert!(validate_rust_log("debug/envelope").is_ok());

        for bad in ["tessera=notalevel", "=info", "a=b=c", "bad space"] {
            let err = validate_rust_log(bad).expect_err("invalid directive must fail");
            assert!(matches!(err, LogInitError::InvalidFilter { .. }));
            let msg = err.to_string();
            assert!(msg.contains(RUST_LOG_ENV), "missing env var name: {msg}");
        }
    }

    #[tokio::test]
    async fn format_record_json_and_text_merge_task_local_context_and_kv_fields() {
        log_context::with_fields(
            [
                ("generation_id", "gen-42".into()),
                ("agent_id", "agent-7".into()),
            ],
            async {
                let kvs: &[(&str, KvValue<'_>)] = &[
                    ("outlet_id", KvValue::from("out-9")),
                    ("turns", KvValue::from(3u64)),
                    ("ok", KvValue::from(true)),
                ];
                let record = log::Record::builder()
                    .args(format_args!("llm turn finished"))
                    .level(log::Level::Debug)
                    .target("tessera_llm::runner")
                    .key_values(&kvs)
                    .build();

                let json_line = format_record_json(&record);
                let parsed: Value = serde_json::from_str(&json_line).expect("valid JSON");
                assert_eq!(parsed["level"], "DEBUG");
                assert_eq!(parsed["target"], "tessera_llm::runner");
                assert_eq!(parsed["fields"]["generation_id"], "gen-42");
                assert_eq!(parsed["fields"]["agent_id"], "agent-7");
                assert_eq!(parsed["fields"]["outlet_id"], "out-9");
                assert_eq!(parsed["fields"]["turns"], 3);
                assert_eq!(parsed["fields"]["ok"], true);
                assert_eq!(parsed["fields"]["message"], "llm turn finished");

                let text_line = format_record_text(&record);
                assert!(text_line.contains("DEBUG tessera_llm::runner: llm turn finished"));
                assert!(text_line.contains("generation_id=gen-42"));
                assert!(text_line.contains("outlet_id=out-9"));
                assert!(text_line.contains("turns=3"));
            },
        )
        .await;
    }

    #[test]
    fn init_test_logging_skips_when_rust_log_is_unset() {
        if std::env::var_os(RUST_LOG_ENV).is_none() {
            assert_eq!(init_test_logging(), LogInitOutcome::Skipped);
        }
    }
}
