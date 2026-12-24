//! T12: the search ring — provider allowlists, capability checks, the
//! content-ask gate, the min-composition budget, and whole-result admission.
//! Failing first: `bind_search`, ladder/ask resolution, fusion, and budget.

use crate::support;
use serde_json::{Map, Value, json};

use std::{future::Future, pin::Pin, sync::Arc};
use tessera::envelope::{SearchAsk, SearchEntry};

use tessera::generation::search::{
    AskServing, BoundSearch, MemberAsk, SearchProvider, execute_search,
};
use tessera::generation::search::{
    ContentAsk, LadderEntry, SearchConfig, apply_content_budget, bind_search, fuse_tier_results,
    normalized_url, parse_since_duration, resolve_search_ask, resolve_search_ladder, rrf_fuse,
};
use tessera::generation::{CallOutcome, search_providers::ProviderRegistry};
use tokio_util::sync::CancellationToken;

fn search_config() -> SearchConfig {
    SearchConfig {
        tool_timeout_ms: 15_000,
        top_result_count: 5,
        provider_allowlist: vec![
            "brave".into(),
            "exa".into(),
            "firecrawl".into(),
            "octen".into(),
        ],
        content_gate: false,
        content_token_ceiling: None,
        brave_api_key: Some("brave-key".into()),
        brave_base_url: "https://api.search.brave.com".into(),
        exa_api_key: Some("exa-key".into()),
        exa_base_url: "https://api.exa.ai".into(),
        firecrawl_api_key: Some("firecrawl-key".into()),
        firecrawl_base_url: "https://api.firecrawl.dev".into(),
        octen_api_key: Some("octen-key".into()),
        octen_base_url: "https://api.octen.ai".into(),
    }
}

fn envelope(wire: Value) -> tessera::envelope::Envelope {
    crate::support::envelope_from_wire(wire)
}

fn base(generation_id: &str) -> Value {
    crate::support::envelope_wire("agent-t12", "what is new", generation_id)
}

fn with_search(generation_id: &str, search: Value) -> tessera::envelope::Envelope {
    let mut wire = base(generation_id);
    wire["search"] = search;
    envelope(wire)
}

fn ask() -> SearchAsk {
    SearchAsk {
        provider: None,
        content: None,
        since: None,
        include_domains: vec![],
        exclude_domains: vec![],
        snippets: false,
        native: Map::new(),
    }
}

#[test]
fn silent_pushes_bind_configured_providers_in_allowlist_order() {
    let (bound, warnings) = bind_search(&search_config(), &envelope(base("m-silent")), 0);
    let bound = bound.expect("configured providers bind snippet search on silent pushes");
    assert!(!bound.with_content);
    assert!(bound.ask.is_none());
    assert_eq!(
        bound.ladder,
        vec![
            LadderEntry::Single("brave".into()),
            LadderEntry::Single("exa".into()),
            LadderEntry::Single("firecrawl".into()),
            LadderEntry::Single("octen".into()),
        ]
    );
    assert!(warnings.is_empty());

    let mut narrowed = search_config();
    narrowed.provider_allowlist = vec!["octen".into(), "exa".into()];
    let (bound, warnings) = bind_search(&narrowed, &envelope(base("m-silent-narrow")), 0);
    let bound = bound.expect("allowlist-narrowed providers still bind");
    assert!(!bound.with_content);
    assert!(bound.ask.is_none());
    assert_eq!(
        bound.ladder,
        vec![
            LadderEntry::Single("octen".into()),
            LadderEntry::Single("exa".into()),
        ]
    );
    assert!(warnings.is_empty());
}

#[test]
fn silent_pushes_only_bind_providers_with_non_blank_keys() {
    let mut config = search_config();
    config.brave_api_key = Some("   ".into());
    config.exa_api_key = Some("exa-key".into());
    config.firecrawl_api_key = None;
    config.octen_api_key = None;
    let (bound, warnings) = bind_search(&config, &envelope(base("m-silent-partial")), 0);
    let bound = bound.expect("non-blank exa key binds snippet search");
    assert!(!bound.with_content);
    assert!(bound.ask.is_none());
    assert_eq!(bound.ladder, vec![LadderEntry::Single("exa".into())]);
    assert!(warnings.is_empty());
}

#[test]
fn silent_pushes_bind_nothing_when_no_allowed_provider_is_configured() {
    let mut all_none = search_config();
    all_none.brave_api_key = None;
    all_none.exa_api_key = None;
    all_none.firecrawl_api_key = None;
    all_none.octen_api_key = None;
    let (bound, warnings) = bind_search(&all_none, &envelope(base("m-silent-none")), 0);
    assert!(bound.is_none(), "no keys configured binds nothing");
    assert!(warnings.is_empty());

    let mut disallowed = all_none;
    disallowed.exa_api_key = Some("exa-key".into());
    disallowed.provider_allowlist = vec!["brave".into()];
    let (bound, warnings) = bind_search(&disallowed, &envelope(base("m-silent-disallowed")), 0);
    assert!(
        bound.is_none(),
        "keyed provider outside allowlist binds nothing"
    );
    assert!(warnings.is_empty());
}

#[test]
fn empty_provider_list_unbinds_without_warnings() {
    let env = with_search("m-empty", json!({"provider": []}));
    let (bound, warnings) = bind_search(&search_config(), &env, 0);
    assert!(bound.is_none(), "provider: [] unbinds web_search");
    assert!(warnings.is_empty(), "provider: [] emits no warnings");

    let env = with_search("m-empty-since", json!({"provider": [], "since": "24h"}));
    let (bound, warnings) = bind_search(&search_config(), &env, 0);
    assert!(
        bound.is_none(),
        "provider: [] unbinds even when other fields are set"
    );
    assert!(
        warnings.is_empty(),
        "provider: [] with since emits no warnings"
    );

    let mut off_wire = base("m-off-rejected");
    off_wire["search"] = json!({"off": true});
    assert!(
        tessera::envelope::validate_envelope(&off_wire, &[]).is_err(),
        "search.off is rejected by strict schema"
    );

    let mut empty_tier_wire = base("m-empty-tier-rejected");
    empty_tier_wire["search"] = json!({"provider": [[]]});
    assert!(
        tessera::envelope::validate_envelope(&empty_tier_wire, &[]).is_err(),
        "nested empty tier is still invalid"
    );
}

#[test]
fn a_snippet_push_binds_the_default_ladder_in_allowlist_order() {
    let env = with_search("m-default", json!({}));
    let (bound, warnings) = bind_search(&search_config(), &env, 0);
    let bound = bound.expect("empty search still binds snippet search");
    assert!(!bound.with_content);
    assert_eq!(
        bound.ladder,
        vec![
            LadderEntry::Single("brave".into()),
            LadderEntry::Single("exa".into()),
            LadderEntry::Single("firecrawl".into()),
            LadderEntry::Single("octen".into()),
        ]
    );
    assert!(warnings.is_empty());
}

#[test]
fn preference_misses_filter_with_a_warn_and_all_miss_soft_unbinds() {
    let env = with_search("m-miss", json!({"provider": ["nope"]}));
    let (bound, warnings) = bind_search(&search_config(), &env, 0);
    assert!(bound.is_none(), "nothing allowed left soft-unbinds");
    assert_eq!(warnings.len(), 2, "the miss and the soft-unbind each WARN");
    assert!(warnings[0].message.contains("nope"));

    let env = with_search("m-partial", json!({"provider": ["exa", "nope"]}));
    let (bound, warnings) = bind_search(&search_config(), &env, 0);
    let bound = bound.expect("the allowed member still binds");
    assert_eq!(bound.ladder, vec![LadderEntry::Single("exa".into())]);
    assert_eq!(warnings.len(), 1);
}

#[test]
fn an_operator_allowlist_narrows_the_default_ladder() {
    let mut config = search_config();
    config.provider_allowlist = vec!["octen".into(), "exa".into()];
    let env = with_search("m-narrow", json!({}));
    let (bound, _) = bind_search(&config, &env, 0);
    let bound = bound.unwrap();
    assert_eq!(
        bound.ladder,
        vec![
            LadderEntry::Single("octen".into()),
            LadderEntry::Single("exa".into()),
        ]
    );
}

#[test]
fn merge_tiers_ride_the_ladder_unchanged() {
    let env = with_search(
        "m-tier",
        json!({"provider": [["exa", "firecrawl"], "octen"]}),
    );
    let (bound, warnings) = bind_search(&search_config(), &env, 0);
    let bound = bound.expect("tier ladder binds");
    assert_eq!(
        bound.ladder,
        vec![
            LadderEntry::Tier(vec!["exa".into(), "firecrawl".into()]),
            LadderEntry::Single("octen".into()),
        ]
    );
    assert!(warnings.is_empty());
}

#[test]
fn an_unparseable_since_warns_and_drops_while_the_push_still_binds() {
    let env = with_search("m-since", json!({"since": "soonish"}));
    let (bound, warnings) = bind_search(&search_config(), &env, 1_000_000);
    let bound = bound.expect("the push still binds snippet search");
    assert!(bound.ask.is_none() || bound.ask.as_ref().unwrap().since.is_none());
    assert_eq!(warnings.len(), 1, "exactly one WARN for the bad since");
    assert!(warnings[0].message.contains("soonish"));
}

#[test]
fn dead_weight_native_warns_per_provider_but_still_binds() {
    let env = with_search(
        "m-dead",
        json!({"provider": ["exa"], "native": {"brave": {"goggles": "x"}}}),
    );
    let (bound, warnings) = bind_search(&search_config(), &env, 0);
    assert!(bound.is_some());
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].message.contains("brave"));
}

#[test]
fn a_closed_content_gate_drops_the_ask_with_one_warn_and_keeps_snippets() {
    let env = with_search("m-gate", json!({"content": {"budgetTokens": 4000}}));
    let (bound, warnings) = bind_search(&search_config(), &env, 0);
    let bound = bound.expect("snippet search survives the closed gate");
    assert!(!bound.with_content);
    assert_eq!(warnings.len(), 1);
}

#[test]
fn an_open_gate_binds_content_with_the_minimum_budget() {
    let mut config = search_config();
    config.content_gate = true;
    config.content_token_ceiling = Some(1_000);
    let env = with_search("m-min", json!({"content": {"budgetTokens": 4_000}}));
    let (bound, warnings) = bind_search(&config, &env, 0);
    let bound = bound.expect("content binds behind the open gate");
    assert!(bound.with_content);
    assert_eq!(bound.content_budget, Some(1_000), "minimum wins");
    assert!(warnings.is_empty());
}
#[test]
fn content_without_either_budget_is_unbounded() {
    let mut config = search_config();
    config.content_gate = true;
    let env = with_search("m-unbounded", json!({"content": {}}));
    let (bound, _) = bind_search(&config, &env, 0);
    assert_eq!(bound.unwrap().content_budget, None);
}

#[test]
fn an_ask_beyond_every_members_capabilities_soft_unbinds() {
    // exa cannot serve snippets; a ladder of only exa with snippets asked
    // serves nothing, so the tool soft-unbinds instead of failing.
    let env = with_search(
        "m-unserveable",
        json!({"provider": ["exa"], "snippets": true}),
    );
    let (bound, warnings) = bind_search(&search_config(), &env, 0);
    assert!(bound.is_none());
    assert_eq!(warnings.len(), 1);
}

#[test]
fn overlong_domain_lists_trim_to_the_cap_with_one_warn() {
    let domains: Vec<Value> = (0..120).map(|i| json!(format!("example{i}.com"))).collect();
    let env = with_search("m-domains", json!({"includeDomains": domains}));
    let (bound, warnings) = bind_search(&search_config(), &env, 0);
    let bound = bound.expect("trimmed ask still binds");
    let ask = bound.ask.expect("domains are a live ask");
    assert_eq!(ask.include_domains.len(), 100);
    assert_eq!(warnings.len(), 1);
}

#[test]
fn since_shorthands_and_iso_durations_resolve() {
    let now = 1_764_000_000_000_i64;
    let hour = parse_since_duration("24h", now).expect("24h parses");
    assert_eq!(hour.end_ms, now);
    assert_eq!(hour.start_ms, now - 24 * 3_600_000);
    assert_eq!(hour.bucket.as_deref(), Some("day"));

    let week = parse_since_duration("P1W", now).expect("P1W parses");
    assert_eq!(week.bucket.as_deref(), Some("week"));
    assert_eq!(week.start_ms, now - 7 * 86_400_000);

    let month = parse_since_duration("P1M", now).expect("P1M parses");
    assert_eq!(month.bucket.as_deref(), Some("month"));

    assert!(
        parse_since_duration("P1H", now).is_none(),
        "ISO hours need the T designator"
    );
    assert!(parse_since_duration("soonish", now).is_none());
    assert!(parse_since_duration("", now).is_none());
    assert!(parse_since_duration("P", now).is_none());
}

#[test]
fn ladder_resolution_reports_misses_without_binding() {
    let mut search = ask();
    search.provider = Some(vec![
        SearchEntry::Single("exa".into()),
        SearchEntry::Single("ghost".into()),
        SearchEntry::Tier(vec!["firecrawl".into(), "phantom".into()]),
    ]);
    let (ladder, misses) = resolve_search_ladder(&search_config(), Some(&search));
    assert_eq!(
        ladder,
        vec![
            LadderEntry::Single("exa".into()),
            LadderEntry::Tier(vec!["firecrawl".into()]),
        ]
    );
    assert_eq!(misses, vec!["ghost".to_string(), "phantom".to_string()]);
}

#[test]
fn ask_resolution_keeps_live_members_and_names_dead_weight() {
    let mut search = ask();
    search.since = Some("7d".into());
    search.snippets = true;
    search.native = Map::from_iter([("octen".to_string(), json!({"mode": "broad"}))]);
    let ladder = vec![
        LadderEntry::Single("octen".into()),
        LadderEntry::Single("exa".into()),
    ];
    let (resolved, dead_weight, since_dropped) =
        resolve_search_ask(&search, &ladder, 1_764_000_000_000);
    assert!(!since_dropped);
    assert!(dead_weight.is_empty(), "octen rides the ladder");
    let resolved = resolved.unwrap();
    assert!(resolved.snippets);
    assert!(resolved.since.is_some());
}

#[test]
fn whole_results_admit_in_rank_order_and_never_truncate() {
    use tessera::generation::search::SearchResult;
    let results = vec![
        SearchResult {
            rank: 1,
            title: "a".into(),
            url: "https://a.example/".into(),
            snippet: "sa".into(),
            content: Some("x".repeat(400)),
            summary: None,
        },
        SearchResult {
            rank: 2,
            title: "b".into(),
            url: "https://b.example/".into(),
            snippet: "sb".into(),
            content: Some("y".repeat(400)),
            summary: None,
        },
        SearchResult {
            rank: 3,
            title: "c".into(),
            url: "https://c.example/".into(),
            snippet: "sc".into(),
            content: None,
            summary: None,
        },
    ];
    // ~100 tokens each: the first admits, the second closes admission, the
    // content-free third rides untouched.
    let admitted = apply_content_budget(results, Some(150));
    assert_eq!(admitted[0].content.as_deref().map(str::len), Some(400));
    assert!(
        admitted[1].content.is_none(),
        "over budget drops the body whole"
    );
    assert_eq!(admitted[1].snippet, "sb", "the snippet survives");
    assert_eq!(admitted[2].snippet, "sc");

    let unbounded = apply_content_budget(
        vec![SearchResult {
            rank: 1,
            title: "a".into(),
            url: "https://a.example/".into(),
            snippet: "sa".into(),
            content: Some("z".repeat(10_000)),
            summary: None,
        }],
        None,
    );
    assert_eq!(unbounded[0].content.as_deref().map(str::len), Some(10_000));
}

#[test]
fn url_normalization_keeps_path_and_query_but_drops_case_port_and_fragment() {
    assert_eq!(
        normalized_url("HTTPS://Example.COM:443/a?x=1#frag"),
        "https://example.com/a?x=1"
    );
    assert_eq!(
        normalized_url("https://example.com/a?x=1"),
        normalized_url("https://example.com:443/a?x=1#other")
    );
    assert_ne!(
        normalized_url("https://example.com/a?x=1"),
        normalized_url("https://example.com/a?x=2")
    );
    assert_eq!(normalized_url("not a url"), "not a url");
}

#[test]
fn reciprocal_rank_fusion_sums_ranks_and_caps_at_top_n() {
    let fused: Vec<(String, usize)> = rrf_fuse(
        &[
            vec![
                ("https://a.example/".to_string(), 1),
                ("https://b.example/".to_string(), 2),
            ],
            vec![
                ("https://b.example/".to_string(), 1),
                ("https://c.example/".to_string(), 2),
            ],
        ],
        2,
    );
    assert_eq!(fused.len(), 2);
    assert_eq!(fused[0].0, "https://b.example/");
    assert_eq!(fused[0].1, 1);
}

#[test]
fn tier_fusion_carries_provider_identity_in_rank_order() {
    use tessera::generation::search::SearchResult;
    let mk = |title: &str, url: &str| SearchResult {
        rank: 0,
        title: title.into(),
        url: url.into(),
        snippet: "s".into(),
        content: None,
        summary: None,
    };
    let fused = fuse_tier_results(
        &[
            (
                "exa",
                vec![mk("a", "https://a.example/"), mk("b", "https://b.example/")],
            ),
            (
                "firecrawl",
                vec![
                    mk("b2", "https://b.example/"),
                    mk("c", "https://c.example/"),
                ],
            ),
        ],
        5,
    );
    assert_eq!(fused[0].url, "https://b.example/");
    assert_eq!(fused[0].rank, 1);
    assert!(!fused[0].provider.is_empty());
}

#[test]
fn content_ask_composes_with_the_ceiling_by_minimum() {
    assert_eq!(
        ContentAsk {
            summaries: false,
            budget_tokens: Some(4_000)
        }
        .effective_budget(Some(1_000)),
        Some(1_000)
    );
    assert_eq!(
        ContentAsk {
            summaries: false,
            budget_tokens: Some(400)
        }
        .effective_budget(Some(1_000)),
        Some(400)
    );
    assert_eq!(
        ContentAsk {
            summaries: false,
            budget_tokens: None
        }
        .effective_budget(Some(1_000)),
        Some(1_000)
    );
    assert_eq!(
        ContentAsk {
            summaries: false,
            budget_tokens: Some(400)
        }
        .effective_budget(None),
        Some(400)
    );
    assert_eq!(
        ContentAsk {
            summaries: false,
            budget_tokens: None
        }
        .effective_budget(None),
        None
    );
}

/// U1: the production path binds the push's search ask. Keyless so execution
/// degrades to an error observation without touching the network.
mod production {
    use super::{SearchConfig, base, envelope};
    use serde_json::{Value, json};
    use tessera::drain::{GenerationResponder, Responder};
    use tessera::generation::{GenerationConfig, Generator, OpenRouterConfig};

    fn keyless_config() -> SearchConfig {
        SearchConfig {
            tool_timeout_ms: 1_000,
            top_result_count: 5,
            provider_allowlist: vec!["brave".into()],
            content_gate: false,
            content_token_ceiling: None,
            brave_api_key: None,
            brave_base_url: "https://api.search.brave.com".into(),
            exa_api_key: None,
            exa_base_url: "https://api.exa.ai".into(),
            firecrawl_api_key: None,
            firecrawl_base_url: "https://api.firecrawl.dev".into(),
            octen_api_key: None,
            octen_base_url: "https://api.octen.ai".into(),
        }
    }

    fn generation_config() -> GenerationConfig {
        crate::support::generation_config()
    }

    fn search_push(generation_id: &str) -> tessera::envelope::Envelope {
        let mut wire = base(generation_id);
        wire["search"] = json!({"provider": ["brave"]});
        wire["inference"] = json!([{"service": "openrouter", "model": "mock/search-then-answer"}]);
        envelope(wire)
    }

    fn tool_names(body: &Value) -> Vec<String> {
        body.get("tools")
            .and_then(Value::as_array)
            .map(|tools| {
                tools
                    .iter()
                    .filter_map(|tool| {
                        tool.get("function")?
                            .get("name")?
                            .as_str()
                            .map(str::to_owned)
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn a_search_ask_gets_web_search_on_the_production_path() {
        let server = super::support::mock_openai::start().await;
        let responder = GenerationResponder::new(
            Generator::openrouter(
                OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url.clone()),
            ),
            generation_config(),
        )
        .with_search(keyless_config());
        let stream = crate::support::test_stream(false).await;
        let reply = responder
            .respond(
                &search_push("m-prod-search"),
                tessera::context::LoadedContext::default(),
                stream.emitter(),
                None,
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .expect("a search push delivers");
        assert_eq!(reply.reply_text, "Searched and done.");
        let bodies = server.recorded.bodies().await;
        assert_eq!(
            bodies.len(),
            2,
            "one tool round, then the answer: {bodies:?}"
        );
        assert!(
            tool_names(&bodies[0]).contains(&"web_search".to_owned()),
            "the push's search ask binds web_search: {}",
            bodies[0]
        );
        assert!(
            tool_names(&bodies[1]).contains(&"web_search".to_owned()),
            "the tool stays bound on the next turn: {}",
            bodies[1]
        );
    }

    #[tokio::test]
    async fn a_silent_push_binds_web_search_when_configured_and_skips_when_keyless() {
        let server = super::support::mock_openai::start().await;
        let mut configured = keyless_config();
        configured.brave_api_key = Some("test-key".into());
        configured.brave_base_url = "http://127.0.0.1:1".into();
        let responder = GenerationResponder::new(
            Generator::openrouter(
                OpenRouterConfig::new("sk-or-test").with_base_url(server.base_url.clone()),
            ),
            generation_config(),
        )
        .with_search(configured);
        let mut wire = base("m-prod-silent-configured");
        wire["inference"] = json!([{"service": "openrouter", "model": "mock/search-then-answer"}]);
        let stream = crate::support::test_stream(false).await;
        let reply = responder
            .respond(
                &envelope(wire),
                tessera::context::LoadedContext::default(),
                stream.emitter(),
                None,
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .expect("a configured silent push delivers");
        assert_eq!(reply.reply_text, "Searched and done.");
        let bodies = server.recorded.bodies().await;
        assert_eq!(
            bodies.len(),
            2,
            "one tool round, then the answer: {bodies:?}"
        );
        assert!(
            tool_names(&bodies[0]).contains(&"web_search".to_owned()),
            "configured silent push binds web_search: {}",
            bodies[0]
        );

        let keyless_server = super::support::mock_openai::start().await;
        let keyless_responder = GenerationResponder::new(
            Generator::openrouter(
                OpenRouterConfig::new("sk-or-test").with_base_url(keyless_server.base_url.clone()),
            ),
            generation_config(),
        )
        .with_search(keyless_config());
        let mut keyless_wire = base("m-prod-silent-keyless");
        keyless_wire["inference"] = json!([{"service": "openrouter", "model": "mock/plain"}]);
        let stream = crate::support::test_stream(false).await;
        let reply = keyless_responder
            .respond(
                &envelope(keyless_wire),
                tessera::context::LoadedContext::default(),
                stream.emitter(),
                None,
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .expect("a keyless silent push delivers");
        assert_eq!(reply.reply_text, "Hello world");
        let keyless_bodies = keyless_server.recorded.bodies().await;
        assert!(
            !tool_names(&keyless_bodies[0]).contains(&"web_search".to_owned()),
            "keyless silent push skips web_search: {}",
            keyless_bodies[0]
        );
    }
}

/// L7: a failed merge tier names every member once. The tier summary joins
/// all member failures; no member double-lists through the ladder backlog.
#[tokio::test]
async fn a_failed_merge_tier_names_every_member_once() {
    struct Fail(&'static str);
    impl SearchProvider for Fail {
        fn slug(&self) -> &'static str {
            self.0
        }
        fn serve(&self, _ask: Option<&MemberAsk>) -> AskServing {
            AskServing {
                mode: None,
                escalated: false,
                native_mode: false,
                unmet: Vec::new(),
            }
        }
        fn search(
            &self,
            _query: &str,
            _ask: Option<&MemberAsk>,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<Vec<tessera::generation::search::SearchResult>, String>>
                    + Send
                    + '_,
            >,
        > {
            let message = format!("{} boom", self.0);
            Box::pin(async move { Err(message) })
        }
    }
    let mut registry: ProviderRegistry = ProviderRegistry::new();
    registry.insert("a".into(), Arc::new(Fail("a")));
    registry.insert("b".into(), Arc::new(Fail("b")));
    let bound = BoundSearch {
        with_content: false,
        content_budget: None,
        ladder: vec![LadderEntry::Tier(vec!["a".into(), "b".into()])],
        ask: None,
    };
    let (execution, _) = execute_search(
        "what is new",
        &bound,
        &registry,
        &search_config(),
        &CancellationToken::new(),
    )
    .await;
    let CallOutcome::Answered(text) = execution.outcome else {
        panic!("a failed tier answers an error observation");
    };
    assert!(
        text.contains("merge tier [a, b] failed: a boom; b boom"),
        "the tier summary joins every member failure: {text}"
    );
    assert_eq!(
        text.matches("a boom").count(),
        1,
        "no member double-lists: {text}"
    );
    assert_eq!(
        text.matches("b boom").count(),
        1,
        "no member double-lists: {text}"
    );
    assert_eq!(execution.result_count, 0, "a failed tier counts nothing");
    assert_eq!(execution.provider, None, "a merge tier names no provider");
    assert_eq!(
        execution.tier,
        Some(vec!["a".to_owned(), "b".to_owned()]),
        "the failed merge tier rides the report"
    );
}
