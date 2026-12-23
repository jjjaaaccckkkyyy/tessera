use crate::support;

use std::time::{Duration, Instant};

use support::mock_openai;
use tokio::process::Command;

fn spike(base_url: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tessera-spike"));
    cmd.env("TESSERA_NO_DOTENV", "1")
        .env_remove("TESSERA_ENV_FILE")
        .env_remove("OPENROUTER_API_KEY")
        .env_remove("OPENROUTER_BASE_URL")
        .args(["--api-key", "sk-or-spike", "--base-url", base_url]);
    cmd
}

#[tokio::test(flavor = "multi_thread")]
async fn spike_replies_from_canned_context_with_per_run_overrides() {
    let server = mock_openai::start().await;
    let out = spike(&server.base_url)
        .args([
            "--model",
            "openai/gpt-5.5",
            "--effort",
            "low",
            "--temperature",
            "0.3",
        ])
        .output()
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim_end(),
        "Hello world"
    );

    let (headers, body) = server.recorded.last().await;
    assert_eq!(headers["authorization"], "Bearer sk-or-spike");
    assert_eq!(body["model"], "openai/gpt-5.5");
    assert_eq!(body["reasoning"]["effort"], "low");
    assert_eq!(body["temperature"], 0.3);

    let messages = body["messages"].as_array().unwrap();
    assert_eq!(messages.first().unwrap()["role"], "system");
    assert_eq!(messages.last().unwrap()["role"], "user");
    assert!(
        messages.iter().any(|m| m["role"] == "assistant"),
        "canned context replays history: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn spike_defaults_to_low_effort_and_4096_max_tokens() {
    let server = mock_openai::start().await;
    let out = spike(&server.base_url).output().await.unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let (_, body) = server.recorded.last().await;
    assert_eq!(body["reasoning"]["effort"], "low");
    assert_eq!(body["temperature"], 0.9);
    assert_eq!(body["max_tokens"], 4096);
}

#[tokio::test(flavor = "multi_thread")]
async fn spike_aborts_a_silent_stream_within_the_shortened_idle_window() {
    let server = mock_openai::start().await;
    let started = Instant::now();
    let out = spike(&server.base_url)
        .args(["--model", "mock/silent", "--idle-ms", "300"])
        .output()
        .await
        .unwrap();
    let elapsed = started.elapsed();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("idle"), "{stderr}");
    assert!(elapsed < Duration::from_secs(3), "took {elapsed:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn spike_refuses_an_out_of_vocabulary_effort() {
    let server = mock_openai::start().await;
    let out = spike(&server.base_url)
        .args(["--effort", "ultra"])
        .output()
        .await
        .unwrap();
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(stderr.contains("xhigh"), "{stderr}");
    assert!(server.recorded.bodies().await.is_empty());
}
