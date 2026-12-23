use crate::support;

use std::time::{Duration, Instant};

use serde_json::json;
use support::mock_openai;
use tessera::generation::{
    Delta, Effort, GenError, GenSpec, Generator, OpenRouterConfig, ProviderRouting, RouteService,
    Turn,
};

fn generator(base_url: &str) -> Generator {
    Generator::openrouter(OpenRouterConfig::new("sk-or-test").with_base_url(base_url))
}

fn spec(model: &str) -> GenSpec {
    GenSpec {
        service: RouteService::OpenRouter,
        model: model.into(),
        messages: vec![
            Turn::system("You are Tessera."),
            Turn::user("hi"),
            Turn::assistant("hello"),
        ],
        prompt: "how are you?".into(),
        prompt_parts: Vec::new(),
        temperature: Some(0.9),
        max_output_tokens: Some(3500),
        effort: Some(Effort::High),
        routing: ProviderRouting::default(),
        idle: Duration::from_secs(5),
        session_id: None,
        cache_anchors: None,
    }
}

#[tokio::test]
async fn generates_a_reply_from_canned_context() {
    let server = mock_openai::start().await;
    let out = generator(&server.base_url)
        .generate(&spec("anthropic/claude-sonnet-4.5"), |_| {})
        .await
        .expect("generation succeeds");

    assert_eq!(out.text, "Hello world");
    assert_eq!(out.reasoning, "Let me think.");
    assert_eq!(out.usage.input_tokens, Some(42));
    assert_eq!(out.usage.output_tokens, Some(7));
    assert_eq!(out.usage.reasoning_tokens, Some(3));
    assert_eq!(out.usage.cost_usd, Some(0.000123));
    assert_eq!(out.upstream_provider.as_deref(), Some("MockProvider"));

    let (headers, body) = server.recorded.last().await;
    assert_eq!(headers["authorization"], "Bearer sk-or-test");
    assert_eq!(body["stream"], true);
    let messages: Vec<(String, String)> = body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| {
            (
                m["role"].as_str().unwrap().to_owned(),
                content_text(&m["content"]),
            )
        })
        .collect();
    assert_eq!(
        messages,
        [
            ("system", "You are Tessera."),
            ("user", "hi"),
            ("assistant", "hello"),
            ("user", "how are you?"),
        ]
        .map(|(r, t)| (r.to_owned(), t.to_owned()))
    );
}

/// Message content is either a string or an array of `{type: "text", text}` parts.
fn content_text(content: &serde_json::Value) -> String {
    match content {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Array(parts) => {
            parts.iter().filter_map(|p| p["text"].as_str()).collect()
        }
        other => panic!("unexpected content shape: {other}"),
    }
}

#[tokio::test]
async fn per_run_overrides_reach_the_request_body() {
    let server = mock_openai::start().await;
    let generator = generator(&server.base_url);

    let first = GenSpec {
        routing: ProviderRouting {
            order: vec!["anthropic".into()],
            allow_fallbacks: Some(false),
            extra: Default::default(),
        },
        ..spec("anthropic/claude-sonnet-4.5")
    };
    let second = GenSpec {
        temperature: Some(0.2),
        max_output_tokens: Some(1200),
        effort: Some(Effort::Low),
        ..spec("openai/gpt-5.5")
    };
    generator.generate(&first, |_| {}).await.unwrap();
    generator.generate(&second, |_| {}).await.unwrap();

    let bodies = server.recorded.bodies().await;
    assert_eq!(bodies[0]["model"], "anthropic/claude-sonnet-4.5");
    assert_eq!(bodies[0]["temperature"], 0.9);
    assert_eq!(bodies[0]["max_tokens"], 3500);
    assert_eq!(bodies[0]["reasoning"]["effort"], "high");
    assert_eq!(
        bodies[0]["provider"],
        json!({"order": ["anthropic"], "allow_fallbacks": false})
    );

    assert_eq!(bodies[1]["model"], "openai/gpt-5.5");
    assert_eq!(bodies[1]["temperature"], 0.2);
    assert_eq!(bodies[1]["max_tokens"], 1200);
    assert_eq!(bodies[1]["reasoning"]["effort"], "low");
    assert!(bodies[1].get("provider").is_none(), "{}", bodies[1]);
}

#[tokio::test]
async fn every_effort_level_rides_verbatim_on_any_model() {
    let server = mock_openai::start().await;
    let generator = generator(&server.base_url);
    for model in ["anthropic/claude-sonnet-4.5", "nobody/unknown-model"] {
        for effort in Effort::ALL {
            let s = GenSpec {
                effort: Some(effort),
                ..spec(model)
            };
            generator.generate(&s, |_| {}).await.unwrap();
            let (_, body) = server.recorded.last().await;
            assert_eq!(
                body["reasoning"],
                json!({"effort": effort.as_str()}),
                "{model} {effort}"
            );
        }
    }
}

#[tokio::test]
async fn no_effort_sends_no_reasoning_field() {
    let server = mock_openai::start().await;
    let s = GenSpec {
        effort: None,
        ..spec("mock/text")
    };
    generator(&server.base_url)
        .generate(&s, |_| {})
        .await
        .unwrap();
    let (_, body) = server.recorded.last().await;
    assert!(body.get("reasoning").is_none(), "{body}");
}

#[tokio::test]
async fn an_explicit_zero_temperature_is_preserved() {
    let server = mock_openai::start().await;
    let s = GenSpec {
        temperature: Some(0.0),
        ..spec("mock/text")
    };
    generator(&server.base_url)
        .generate(&s, |_| {})
        .await
        .unwrap();
    let (_, body) = server.recorded.last().await;
    assert_eq!(body["temperature"], 0.0);
}

#[tokio::test]
async fn null_route_overrides_omit_temperature_and_max_tokens_on_the_wire() {
    let server = mock_openai::start().await;
    let s = GenSpec {
        temperature: None,
        max_output_tokens: None,
        effort: None,
        ..spec("mock/text")
    };
    generator(&server.base_url)
        .generate(&s, |_| {})
        .await
        .unwrap();
    let (_, body) = server.recorded.last().await;
    assert!(body.get("temperature").is_none(), "{body}");
    assert!(body.get("max_tokens").is_none(), "{body}");
    assert!(body.get("reasoning").is_none(), "{body}");
}

#[tokio::test]
async fn deltas_reach_the_callback_in_arrival_order() {
    let server = mock_openai::start().await;
    let mut seen = Vec::new();
    generator(&server.base_url)
        .generate(&spec("mock/text"), |d| {
            seen.push(match d {
                Delta::Reasoning(t) => format!("r:{t}"),
                Delta::Text(t) => format!("t:{t}"),
            })
        })
        .await
        .unwrap();
    assert_eq!(seen, ["r:Let me ", "r:think.", "t:Hello", "t: world"]);
}

async fn assert_idle_abort(model: &str) {
    let server = mock_openai::start().await;
    let idle = Duration::from_millis(300);
    let s = GenSpec {
        idle,
        ..spec(model)
    };
    let generator = generator(&server.base_url);
    let mut first_delta = None;
    let Ok(inner) = tokio::time::timeout(
        Duration::from_secs(10),
        generator.generate(&s, |_| {
            first_delta.get_or_insert_with(Instant::now);
        }),
    )
    .await
    else {
        panic!("{model}: the watchdog never fired")
    };
    let err = inner.expect_err("a silent stream must abort");
    let elapsed = first_delta
        .expect("mock emits one opening delta before going idle")
        .elapsed();
    assert!(
        matches!(err.as_ref(), GenError::Idle(d) if *d == idle),
        "{model}: {err:?}"
    );
    assert!(err.is_retryable());
    assert!(elapsed >= idle, "{model}: aborted early after {elapsed:?}");
    assert!(
        elapsed < Duration::from_millis(1500),
        "{model}: aborted late after {elapsed:?}"
    );
}

#[tokio::test]
async fn watchdog_aborts_a_silent_stream_within_the_idle_window() {
    assert_idle_abort("mock/silent").await;
}

#[tokio::test]
async fn keepalive_comments_do_not_reset_the_watchdog() {
    assert_idle_abort("mock/keepalive").await;
}

#[tokio::test]
async fn non_content_frames_do_not_reset_the_watchdog() {
    assert_idle_abort("mock/empty-frames").await;
}

#[tokio::test]
async fn streamed_tool_arguments_reset_the_watchdog() {
    let server = mock_openai::start().await;
    let s = GenSpec {
        idle: Duration::from_millis(400),
        ..spec("mock/tool-call-frames")
    };
    let out = generator(&server.base_url)
        .generate(&s, |_| panic!("unexpected text or reasoning delta"))
        .await
        .expect("streaming tool arguments must keep generation alive");
    assert!(out.text.is_empty() && out.reasoning.is_empty());
}

#[tokio::test]
async fn content_chunks_reset_the_watchdog() {
    let server = mock_openai::start().await;
    let idle = Duration::from_millis(400);
    let s = GenSpec {
        idle,
        ..spec("mock/trickle")
    };
    let started = Instant::now();
    let out = generator(&server.base_url)
        .generate(&s, |_| {})
        .await
        .expect("a stream that keeps producing content must not abort");
    assert_eq!(out.text, "abcdefgh");
    assert!(
        started.elapsed() > idle * 2,
        "the stream must outlive several idle windows to prove resets"
    );
}

#[tokio::test]
async fn http_errors_are_classified_by_retryability() {
    let server = mock_openai::start().await;
    let generator = generator(&server.base_url);

    let err = generator
        .generate(&spec("mock/http-500"), |_| {})
        .await
        .unwrap_err();
    assert!(matches!(err.as_ref(), GenError::Provider { .. }), "{err:?}");
    assert!(err.is_retryable(), "{err:?}");

    let err = generator
        .generate(&spec("mock/http-400"), |_| {})
        .await
        .unwrap_err();
    assert!(matches!(err.as_ref(), GenError::Provider { .. }), "{err:?}");
    assert!(!err.is_retryable(), "{err:?}");
}
