use std::path::PathBuf;

pub const NO_DOTENV_ENV: &str = "TESSERA_NO_DOTENV";
pub const ENV_FILE_ENV: &str = "TESSERA_ENV_FILE";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DotenvOutcome {
    Disabled,
    Loaded(PathBuf),
    NotFound,
}

#[derive(Debug, thiserror::Error)]
pub enum DotenvError {
    #[error("invalid {NO_DOTENV_ENV} value `{value}`: expected one of 1, true, on, 0, false, off")]
    InvalidDisableFlag { value: String },
    #[error("{ENV_FILE_ENV} must not be empty")]
    EmptyEnvFilePath,
    #[error("failed to load {ENV_FILE_ENV} at `{}`: {source}", path.display())]
    ExplicitFile {
        path: PathBuf,
        #[source]
        source: dotenvy::Error,
    },
    #[error("failed to load .env: {source}")]
    DefaultFile {
        #[source]
        source: dotenvy::Error,
    },
}

pub fn parse_disable_flag(raw: Option<&str>) -> Result<bool, DotenvError> {
    let Some(raw) = raw else {
        return Ok(false);
    };
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "on" => Ok(true),
        "0" | "false" | "off" => Ok(false),
        _ => Err(DotenvError::InvalidDisableFlag {
            value: raw.to_owned(),
        }),
    }
}

/// Load environment variables from an explicit `TESSERA_ENV_FILE` or `.env`
/// discovered from the current directory, without overwriting existing process
/// environment variables.
pub fn load_dotenv() -> Result<DotenvOutcome, DotenvError> {
    let disable_raw = match std::env::var(NO_DOTENV_ENV) {
        Ok(raw) => Some(raw),
        Err(std::env::VarError::NotPresent) => None,
        Err(std::env::VarError::NotUnicode(os)) => {
            return Err(DotenvError::InvalidDisableFlag {
                value: os.to_string_lossy().into_owned(),
            });
        }
    };
    if parse_disable_flag(disable_raw.as_deref())? {
        return Ok(DotenvOutcome::Disabled);
    }

    if let Some(raw) = std::env::var_os(ENV_FILE_ENV) {
        if raw.to_string_lossy().trim().is_empty() {
            return Err(DotenvError::EmptyEnvFilePath);
        }
        let path = PathBuf::from(raw);
        return match dotenvy::from_path(&path) {
            Ok(()) => Ok(DotenvOutcome::Loaded(path)),
            Err(source) => Err(DotenvError::ExplicitFile { path, source }),
        };
    }

    match dotenvy::dotenv() {
        Ok(path) => Ok(DotenvOutcome::Loaded(path)),
        Err(dotenvy::Error::Io(err)) if err.kind() == std::io::ErrorKind::NotFound => {
            Ok(DotenvOutcome::NotFound)
        }
        Err(source) => Err(DotenvError::DefaultFile { source }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disable_flag_defaults_to_false_and_parses_truthy_and_falsy_values() {
        assert!(!parse_disable_flag(None).expect("unset defaults false"));
        for raw in ["1", "true", "on", " TRUE ", "On"] {
            assert!(
                parse_disable_flag(Some(raw)).expect("truthy value parses"),
                "expected `{raw}` to disable dotenv"
            );
        }
        for raw in ["0", "false", "off", " False ", "OFF"] {
            assert!(
                !parse_disable_flag(Some(raw)).expect("falsy value parses"),
                "expected `{raw}` to keep dotenv enabled"
            );
        }
    }

    #[test]
    fn disable_flag_rejects_empty_and_unknown_values_naming_the_env_var() {
        for raw in ["", "   ", "yes", "no", "2"] {
            let err = parse_disable_flag(Some(raw)).expect_err("invalid flag must fail");
            assert!(matches!(err, DotenvError::InvalidDisableFlag { .. }));
            let msg = err.to_string();
            assert!(msg.contains(NO_DOTENV_ENV), "missing env var name: {msg}");
        }
    }
}
