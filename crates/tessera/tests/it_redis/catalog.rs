//! The Redis tool catalog against real Redis: a hint-less server still
//! publishes under the fixed default TTL. `cargo test --features it-redis`
//! (needs TEST_REDIS_URL).

use crate::it_support;

use it_support::{redis_url, run_suffix};
use tessera::generation::mcp::client::ListedTool;
use tessera::generation::mcp::{Catalog, CatalogKeyContext, DEFAULT_TOOL_CACHE_TTL_MS};

fn tool(name: &str) -> ListedTool {
    ListedTool {
        name: name.into(),
        description: "d".into(),
        input_schema: serde_json::json!({"type": "object"}),
    }
}

fn ctx(url: &str) -> CatalogKeyContext<'_> {
    static HEADERS: &[(String, String)] = &[];
    static TRUSTED: &[String] = &[];
    CatalogKeyContext {
        url,
        protocol_version: None,
        actor: false,
        headers: HEADERS,
        auth_identity: None,
        trusted_hosts_only: false,
        trusted_hosts: TRUSTED,
        skip_ssrf_check_for_actor: true,
        tools_max_per_server: 32,
        tool_definition_max_bytes: 16_384,
        allowlist: None,
    }
}

#[tokio::test]
async fn a_hintless_server_caches_under_the_default_ttl() {
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let catalog = Catalog::new(redis.clone(), prefix.clone(), DEFAULT_TOOL_CACHE_TTL_MS);
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let url = "https://mcp.example.com/mcp";
    assert!(
        catalog.put(&ctx(url), &[tool("lookup")], now_ms, &[]).await,
        "a hint-less server still publishes under the fixed default"
    );
    let entry = catalog
        .get(&ctx(url), now_ms + 1_000)
        .await
        .expect("the hint-less publish reads back");
    assert_eq!(entry.tools, vec![tool("lookup")]);
    assert_eq!(
        entry.expires_at_ms,
        now_ms + DEFAULT_TOOL_CACHE_TTL_MS,
        "the fixed default bounds the entry, not a hint"
    );
    let key = tessera::generation::mcp::catalog::key_for(&prefix, &ctx(url));
    let pttl: i64 = redis::cmd("PTTL")
        .arg(&key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
    assert!(
        pttl > DEFAULT_TOOL_CACHE_TTL_MS as i64 - 60_000
            && pttl <= DEFAULT_TOOL_CACHE_TTL_MS as i64 + 5_000,
        "the Redis expiry rides the fixed default: {pttl}"
    );
    let _: i64 = redis::cmd("UNLINK")
        .arg(&key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_reserved_name_filters_before_the_write_instead_of_poisoning_it() {
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let catalog = Catalog::new(redis.clone(), prefix.clone(), DEFAULT_TOOL_CACHE_TTL_MS);
    let url = "https://mcp.example.com/reserved";
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let reserved = ListedTool {
        name: "register_task".into(),
        ..tool("lookup")
    };
    assert!(
        catalog
            .put(&ctx(url), &[tool("lookup"), reserved], now_ms, &[])
            .await,
        "a discovery containing a reserved name still publishes"
    );
    let entry = catalog
        .get(&ctx(url), now_ms + 1_000)
        .await
        .expect("the filtered entry reads back instead of strict-decode missing");
    assert_eq!(entry.tools, vec![tool("lookup")]);
    let key = tessera::generation::mcp::catalog::key_for(&prefix, &ctx(url));
    let _: i64 = redis::cmd("UNLINK")
        .arg(&key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_server_ttl_hint_shortens_but_never_extends_the_operator_ttl() {
    let redis = tessera::redis_client::connect(&redis_url())
        .await
        .expect("connect to test redis");
    let prefix = format!("tessera-test-{}:", run_suffix());
    let catalog = Catalog::new(redis.clone(), prefix.clone(), DEFAULT_TOOL_CACHE_TTL_MS);
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;

    let short_url = "https://mcp.example.com/short-hint";
    assert!(
        catalog
            .put_with_ttl(
                &ctx(short_url),
                &[tool("lookup")],
                now_ms,
                &[],
                Some(300_000)
            )
            .await
    );
    let short_entry = catalog
        .get(&ctx(short_url), now_ms + 1_000)
        .await
        .expect("short-hint entry reads back");
    assert_eq!(short_entry.expires_at_ms, now_ms + 300_000);
    let short_key = tessera::generation::mcp::catalog::key_for(&prefix, &ctx(short_url));
    let short_pttl: i64 = redis::cmd("PTTL")
        .arg(&short_key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
    assert!(
        short_pttl > 0 && short_pttl <= 305_000,
        "shorter server hint bounds Redis PTTL: {short_pttl}"
    );

    let long_url = "https://mcp.example.com/long-hint";
    assert!(
        catalog
            .put_with_ttl(
                &ctx(long_url),
                &[tool("lookup")],
                now_ms,
                &[],
                Some(DEFAULT_TOOL_CACHE_TTL_MS * 4)
            )
            .await
    );
    let long_entry = catalog
        .get(&ctx(long_url), now_ms + 1_000)
        .await
        .expect("long-hint entry reads back");
    assert_eq!(
        long_entry.expires_at_ms,
        now_ms + DEFAULT_TOOL_CACHE_TTL_MS,
        "longer server hint must clamp to operator ceiling"
    );
    let long_key = tessera::generation::mcp::catalog::key_for(&prefix, &ctx(long_url));

    let zero_url = "https://mcp.example.com/zero-hint";
    assert!(
        !catalog
            .put_with_ttl(&ctx(zero_url), &[tool("lookup")], now_ms, &[], Some(0))
            .await,
        "zero ttl hint must not publish"
    );
    assert!(catalog.get(&ctx(zero_url), now_ms + 1_000).await.is_none());

    let _: i64 = redis::cmd("UNLINK")
        .arg(&short_key)
        .arg(&long_key)
        .query_async(&mut redis.clone())
        .await
        .unwrap();
}
