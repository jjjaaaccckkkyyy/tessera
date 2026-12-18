//! The legacy SSE fallback: a server answering the Streamable POST with
//! 404/405 runs the same session over GET + endpoint + stream. Hermetic
//! axum mock, no Redis.

use std::convert::Infallible;
use std::time::Duration;

use axum::extract::State;
use axum::response::IntoResponse;
use axum::response::sse::{Event, Sse};
use axum::routing::post;
use tessera::generation::mcp::client::McpClient;
use tessera::generation::mcp::egress::EgressPolicy;

fn policy() -> EgressPolicy {
    EgressPolicy {
        allowlist: vec!["127.0.0.1".into()],
        allowlist_only: false,
        skip_ssrf_for_actor: false,
    }
}

fn client(url: String, pin: Option<String>) -> McpClient {
    McpClient::new(
        url,
        Vec::new(),
        None,
        policy(),
        false,
        pin,
        Duration::from_secs(5),
    )
    .expect("the client builds")
}

/// A legacy-only server: Streamable POSTs 404, the GET stream opens with
/// the endpoint event, and message POSTs 202 while the answer rides the
/// stream.
async fn legacy_server() -> String {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let rx = std::sync::Arc::new(tokio::sync::Mutex::new(Some(rx)));
    let app = axum::Router::new()
        .route(
            "/mcp",
            post(|| async { (axum::http::StatusCode::NOT_FOUND, "no streamable here") }).get({
                let rx = rx.clone();
                move || {
                    let rx = rx.clone();
                    async move {
                        let stream = async_stream::stream! {
                            yield Ok::<_, Infallible>(
                                Event::default()
                                    .event("endpoint")
                                    .data("/messages?session=legacy-1"),
                            );
                            let mut rx = rx.lock().await.take().expect("one GET per test");
                            while let Some(data) = rx.recv().await {
                                yield Ok(Event::default().data(data));
                            }
                        };
                        Sse::new(stream).into_response()
                    }
                }
            }),
        )
        .route(
            "/messages",
            post(
                move |State(tx): State<tokio::sync::mpsc::UnboundedSender<String>>,
                      body: axum::Json<serde_json::Value>| async move {
                    let method = body.get("method").and_then(|m| m.as_str()).unwrap_or("");
                    let id = body.get("id").cloned().unwrap_or(serde_json::Value::Null);
                    let answer = match method {
                        "initialize" => serde_json::json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": {"protocolVersion": "2025-03-26", "capabilities": {}},
                        }),
                        "tools/list" => serde_json::json!({
                            "jsonrpc": "2.0", "id": id,
                            "result": {"tools": [
                                {"name": "legacy-tool", "description": "d",
                                 "inputSchema": {"type": "object"}},
                            ]},
                        }),
                        _ => serde_json::json!({"jsonrpc": "2.0", "id": id, "result": {}}),
                    };
                    let _ = tx.send(answer.to_string());
                    axum::http::StatusCode::ACCEPTED
                },
            )
            .with_state(tx),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://127.0.0.1:{}/mcp",
        listener.local_addr().unwrap().port()
    );
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    url
}

#[tokio::test]
async fn a_legacy_only_server_runs_the_session_over_sse() {
    let client = client(legacy_server().await, None);
    let session = client
        .open_session("tessera")
        .await
        .expect("fallback opens");
    assert_eq!(session.revision, "2025-03-26");
    assert!(session.id.is_none(), "legacy servers issue no session id");
    let (tools, _) = client.list_tools(&session).await.expect("tools list");
    assert_eq!(
        tools.iter().map(|t| t.name.clone()).collect::<Vec<_>>(),
        ["legacy-tool"]
    );
    client.close_session(&session).await;
}

#[tokio::test]
async fn a_pin_mismatch_fails_even_over_the_fallback() {
    let client = client(legacy_server().await, Some("2026-07-28".into()));
    let error = client
        .open_session("tessera")
        .await
        .expect_err("pin must hold");
    assert!(error.wording().contains("but the registry pins"), "{error}");
}

/// A Streamable-only server answering JSON, at an older supported
/// revision.
async fn streamable_server() -> String {
    let app = axum::Router::new().route(
        "/mcp",
        post(|body: axum::Json<serde_json::Value>| async move {
            let method = body.get("method").and_then(|m| m.as_str()).unwrap_or("");
            let id = body.get("id").cloned().unwrap_or(serde_json::Value::Null);
            let result = match method {
                "initialize" => serde_json::json!({
                    "protocolVersion": "2025-03-26", "capabilities": {},
                }),
                "tools/list" => serde_json::json!({"tools": [
                    {"name": "stream-tool", "description": "d",
                     "inputSchema": {"type": "object"}},
                ]}),
                _ => serde_json::json!({}),
            };
            axum::Json(serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result}))
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://127.0.0.1:{}/mcp",
        listener.local_addr().unwrap().port()
    );
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    url
}

#[tokio::test]
async fn an_unpinned_handshake_lands_on_the_server_revision() {
    let client = client(streamable_server().await, None);
    let session = client.open_session("tessera").await.expect("negotiates");
    assert_eq!(session.revision, "2025-03-26");
    let (tools, _) = client.list_tools(&session).await.expect("tools list");
    assert_eq!(
        tools.iter().map(|t| t.name.clone()).collect::<Vec<_>>(),
        ["stream-tool"]
    );
    client.close_session(&session).await;
}

#[tokio::test]
async fn a_pin_mismatch_fails_the_streamable_handshake() {
    let client = client(streamable_server().await, Some("2026-07-28".into()));
    let error = client
        .open_session("tessera")
        .await
        .expect_err("pin must hold");
    assert!(error.wording().contains("but the registry pins"), "{error}");
}
