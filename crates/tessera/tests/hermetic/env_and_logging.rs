use crate::support;

use std::path::Path;

use tokio::process::Command;

fn spike_cmd(cwd: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tessera-spike"));
    cmd.current_dir(cwd)
        .env_remove("TESSERA_NO_DOTENV")
        .env_remove("TESSERA_ENV_FILE")
        .env_remove("OPENROUTER_API_KEY")
        .env_remove("OPENROUTER_BASE_URL")
        .env_remove("RUST_LOG")
        .env_remove("LOG_FORMAT");
    cmd
}

fn tessera_cmd(cwd: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tessera"));
    cmd.current_dir(cwd)
        .env_remove("TESSERA_NO_DOTENV")
        .env_remove("TESSERA_ENV_FILE")
        .env_remove("AUTH_CONFIG_FILE")
        .env_remove("ENVELOPE_QUEUE_URL")
        .env_remove("RUST_LOG")
        .env_remove("LOG_FORMAT");
    cmd
}

#[tokio::test]
async fn dotenv_in_cwd_provides_spike_credentials() {
    let server = support::mock_openai::start().await;
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(
        temp.path().join(".env"),
        format!(
            "OPENROUTER_API_KEY=sk-or-dotenv\nOPENROUTER_BASE_URL={}\n",
            server.base_url
        ),
    )
    .unwrap();

    let out = spike_cmd(temp.path())
        .args(["--model", "mock/direct"])
        .output()
        .await
        .unwrap();

    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&out.stdout).contains("Hello world"),
        "stdout: {}",
        String::from_utf8_lossy(&out.stdout)
    );
    let (headers, _) = server.recorded.last().await;
    assert_eq!(headers["authorization"], "Bearer sk-or-dotenv");
}

#[tokio::test]
async fn process_env_overrides_dotenv() {
    let server = support::mock_openai::start().await;
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(
        temp.path().join(".env"),
        "OPENROUTER_API_KEY=sk-or-from-dotenv\nOPENROUTER_BASE_URL=http://127.0.0.1:1\n",
    )
    .unwrap();

    let out = spike_cmd(temp.path())
        .env("OPENROUTER_API_KEY", "sk-or-from-process")
        .env("OPENROUTER_BASE_URL", &server.base_url)
        .args(["--model", "mock/direct"])
        .output()
        .await
        .unwrap();

    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let (headers, _) = server.recorded.last().await;
    assert_eq!(headers["authorization"], "Bearer sk-or-from-process");
}

#[tokio::test]
async fn no_dotenv_skips_dotenv_in_cwd() {
    let server = support::mock_openai::start().await;
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(
        temp.path().join(".env"),
        format!(
            "OPENROUTER_API_KEY=sk-or-dotenv\nOPENROUTER_BASE_URL={}\n",
            server.base_url
        ),
    )
    .unwrap();

    let out = spike_cmd(temp.path())
        .env("TESSERA_NO_DOTENV", "1")
        .args(["--model", "mock/direct"])
        .output()
        .await
        .unwrap();

    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("OPENROUTER_API_KEY") || stderr.contains("--api-key"),
        "{stderr}"
    );
}

#[tokio::test]
async fn explicit_env_file_loads_outside_cwd_and_fails_when_missing() {
    let server = support::mock_openai::start().await;
    let cwd = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let env_path = other.path().join("custom.env");
    std::fs::write(
        &env_path,
        format!(
            "OPENROUTER_API_KEY=sk-or-explicit\nOPENROUTER_BASE_URL={}\n",
            server.base_url
        ),
    )
    .unwrap();

    let ok = spike_cmd(cwd.path())
        .env("TESSERA_ENV_FILE", &env_path)
        .args(["--model", "mock/direct"])
        .output()
        .await
        .unwrap();

    assert!(
        ok.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let (headers, _) = server.recorded.last().await;
    assert_eq!(headers["authorization"], "Bearer sk-or-explicit");

    let missing_path = other.path().join("does-not-exist.env");
    let bad = spike_cmd(cwd.path())
        .env("TESSERA_ENV_FILE", &missing_path)
        .args(["--model", "mock/direct"])
        .output()
        .await
        .unwrap();

    assert!(!bad.status.success());
    let stderr = String::from_utf8_lossy(&bad.stderr);
    assert!(stderr.contains("TESSERA_ENV_FILE"), "{stderr}");
    assert!(
        stderr.contains(&missing_path.display().to_string()),
        "{stderr}"
    );
}

#[tokio::test]
async fn malformed_dotenv_fails_loudly_naming_dotenv() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(temp.path().join(".env"), "NOT A VALID = \"unterminated\n").unwrap();

    let out = tessera_cmd(temp.path())
        .args(["http"])
        .output()
        .await
        .unwrap();

    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains(".env"), "{stderr}");
}

#[tokio::test]
async fn tessera_http_loads_auth_config_file_from_dotenv_and_skips_when_disabled() {
    let temp = tempfile::tempdir().unwrap();
    std::fs::write(
        temp.path().join(".env"),
        "AUTH_CONFIG_FILE=/tmp/tessera-nonexistent-auth.json\n",
    )
    .unwrap();

    let with_dotenv = tessera_cmd(temp.path())
        .args(["http"])
        .output()
        .await
        .unwrap();
    assert!(!with_dotenv.status.success());
    let stderr_with = String::from_utf8_lossy(&with_dotenv.stderr);
    assert!(
        stderr_with.contains("reading AUTH_CONFIG_FILE")
            || stderr_with.contains("tessera-nonexistent-auth.json"),
        "expected AUTH_CONFIG_FILE from .env to pass clap and fail while reading the file: {stderr_with}"
    );

    let without_dotenv = tessera_cmd(temp.path())
        .env("TESSERA_NO_DOTENV", "1")
        .args(["http"])
        .output()
        .await
        .unwrap();
    assert!(!without_dotenv.status.success());
    let stderr_without = String::from_utf8_lossy(&without_dotenv.stderr);
    assert!(
        stderr_without.contains("reading AUTH_CONFIG_FILE")
            && !stderr_without.contains("tessera-nonexistent-auth.json"),
        "expected TESSERA_NO_DOTENV=1 to skip .env and fall back to default config/auth.json (absent in tempdir): {stderr_without}"
    );
}

#[tokio::test]
async fn invalid_rust_log_fails_loudly_naming_rust_log() {
    let server = support::mock_openai::start().await;
    let temp = tempfile::tempdir().unwrap();

    let out = spike_cmd(temp.path())
        .env("OPENROUTER_API_KEY", "sk-or-test")
        .env("OPENROUTER_BASE_URL", &server.base_url)
        .env("RUST_LOG", "tessera=notalevel")
        .args(["--model", "mock/direct"])
        .output()
        .await
        .unwrap();

    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("RUST_LOG"), "{stderr}");
}

#[tokio::test]
async fn invalid_log_format_fails_loudly_naming_log_format() {
    let server = support::mock_openai::start().await;
    let temp = tempfile::tempdir().unwrap();

    let out = spike_cmd(temp.path())
        .env("OPENROUTER_API_KEY", "sk-or-test")
        .env("OPENROUTER_BASE_URL", &server.base_url)
        .env("LOG_FORMAT", "xml")
        .args(["--model", "mock/direct"])
        .output()
        .await
        .unwrap();

    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("LOG_FORMAT"), "{stderr}");
}

#[tokio::test]
async fn json_log_format_with_debug_rust_log_emits_valid_json_lines_on_stderr() {
    let server = support::mock_openai::start().await;
    let temp = tempfile::tempdir().unwrap();

    let out = spike_cmd(temp.path())
        .env("OPENROUTER_API_KEY", "sk-or-test")
        .env("OPENROUTER_BASE_URL", &server.base_url)
        .env("RUST_LOG", "debug")
        .env("LOG_FORMAT", "json")
        .args(["--model", "mock/direct"])
        .output()
        .await
        .unwrap();

    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    let log_lines: Vec<&str> = stderr
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("model="))
        .collect();
    assert!(
        !log_lines.is_empty(),
        "expected debug JSON log lines on stderr, got:\n{stderr}"
    );
    for line in &log_lines {
        let parsed: serde_json::Value = serde_json::from_str(line)
            .unwrap_or_else(|err| panic!("expected JSON line on stderr, got `{line}`: {err}"));
        assert!(parsed.get("level").is_some(), "missing level field: {line}");
    }
}
