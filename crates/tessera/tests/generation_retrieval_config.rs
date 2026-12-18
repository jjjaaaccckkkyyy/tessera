//! T12 config: retrieval operator knobs — defaults and boot refusals.

use clap::Parser;
use tessera::cli::{Cli, Command as Sub};
use tessera::config::RunConfig;

fn run_config(args: &[&str]) -> Result<RunConfig, String> {
    let mut argv = vec![
        "tessera",
        "run",
        "--callback-url",
        "http://127.0.0.1:9/cb",
        "--callback-secret",
        "callback-secret-0123456789",
        "--openrouter-api-key",
        "test-openrouter-key",
    ];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).map_err(|e| e.to_string())?;
    let Sub::Run(run) = cli.command else {
        panic!("not run")
    };
    RunConfig::from_args(&run).map_err(|e| e.to_string())
}

const KEYS: &str = r#"[{"name":"local","key":"change-me-intake-key"}]"#;
const QUEUE: &str = "http://localhost:4566/000000000000/tessera-envelopes";

fn run_with(extra: &[&str]) -> Result<RunConfig, String> {
    let mut owned: Vec<String> = vec![
        "--keys-json".into(),
        KEYS.into(),
        "--envelope-queue-url".into(),
        QUEUE.into(),
    ];
    owned.extend(extra.iter().map(|s| (*s).to_owned()));
    let argv: Vec<&str> = owned.iter().map(String::as_str).collect();
    run_config(&argv)
}

#[test]
fn retrieval_defaults_match_the_source_tier() {
    let config = run_with(&[]).unwrap();
    assert_eq!(config.search.tool_timeout_ms, 15_000);
    assert_eq!(config.search.top_result_count, 5);
    assert_eq!(
        config.search.provider_allowlist,
        vec!["brave", "exa", "firecrawl", "octen"]
    );
    assert!(!config.search.content_gate);
    assert_eq!(config.search.content_token_ceiling, None);
    assert_eq!(config.search.brave_base_url, "https://api.search.brave.com");
    assert_eq!(config.search.exa_base_url, "https://api.exa.ai");
    assert_eq!(
        config.search.firecrawl_base_url,
        "https://api.firecrawl.dev"
    );
    assert_eq!(config.search.octen_base_url, "https://api.octen.ai");
    assert!(config.fetch.bundle_enabled);
    assert_eq!(config.fetch.methods, vec!["POST", "PUT", "DELETE"]);
    assert_eq!(config.fetch.max_hops, 8);
    assert_eq!(config.fetch.timeout_ms, 8_000);
    assert_eq!(config.fetch.max_response_bytes, 5_242_880);
    assert!(config.fetch.domain_blocklist.is_empty());
    assert!(!config.fetch.domain_allowlist_mode);
    assert!(!config.fetch.skip_ssrf_check_for_allowed_hosts);
    assert_eq!(config.fetch.signer, "none");
}

#[test]
fn the_fetch_timeout_must_sit_under_the_search_tool_timeout() {
    let err = run_with(&["--fetch-timeout-ms", "15000"]).unwrap_err();
    assert!(
        err.contains("FETCH_TIMEOUT_MS (15000) must be under SEARCH_PROVIDER_TIMEOUT_MS"),
        "{err}"
    );
}

#[test]
fn only_none_signs_in_this_build() {
    let err = run_with(&["--fetch-signer", "hmac"]).unwrap_err();
    assert!(err.contains("FETCH_SIGNER"), "{err}");
}

#[test]
fn provider_base_urls_must_parse() {
    let err = run_with(&["--brave-base-url", "not a url"]).unwrap_err();
    assert!(err.contains("BRAVE_BASE_URL must be a URL"), "{err}");
}

#[test]
fn retrieval_floors_refuse_boot() {
    for (flag, value, knob) in [
        (
            "--search-provider-timeout-ms",
            "50",
            "SEARCH_PROVIDER_TIMEOUT_MS",
        ),
        ("--search-max-results", "0", "SEARCH_MAX_RESULTS"),
        ("--fetch-timeout-ms", "50", "FETCH_TIMEOUT_MS"),
        (
            "--fetch-max-response-bytes",
            "512",
            "FETCH_MAX_RESPONSE_BYTES",
        ),
    ] {
        let err = run_with(&[flag, value]).unwrap_err();
        assert!(err.contains(knob), "{flag}: {err}");
    }
}

#[test]
fn on_off_gates_reject_anything_else() {
    let err = run_with(&["--search-page-bodies-enabled", "yes"]).unwrap_err();
    assert!(err.contains("SEARCH_PAGE_BODIES_ENABLED"), "{err}");
    let err = run_with(&["--fetch-implicit-binding-enabled", "2"]).unwrap_err();
    assert!(err.contains("FETCH_IMPLICIT_BINDING_ENABLED"), "{err}");
}

#[test]
fn blank_lists_fall_back_to_defaults() {
    let config = run_with(&["--fetch-extra-methods", ""]).unwrap();
    assert_eq!(config.fetch.methods, vec!["POST", "PUT", "DELETE"]);
    let config = run_with(&["--search-allowed-provider-order", "octen,exa"]).unwrap();
    assert_eq!(config.search.provider_allowlist, vec!["octen", "exa"]);
}
