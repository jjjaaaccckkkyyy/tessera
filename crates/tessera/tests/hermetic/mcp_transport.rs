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

#[tokio::test]
async fn modern_2026_07_28_client_sends_headers_filters_invalid_tools_and_refuses_mrtr() {
    use axum::http::HeaderMap;
    use std::sync::{Arc, Mutex};
    let seen = Arc::new(Mutex::new(Vec::<(
        String,
        Option<String>,
        Option<String>,
        Option<String>,
    )>::new()));
    let seen_srv = seen.clone();
    let app = axum::Router::new().route(
        "/mcp",
        post(
            move |headers: HeaderMap, body: axum::Json<serde_json::Value>| {
                let seen_srv = seen_srv.clone();
                async move {
                    let method = body
                        .get("method")
                        .and_then(|m| m.as_str())
                        .unwrap_or("")
                        .to_owned();
                    let id = body.get("id").cloned().unwrap_or(serde_json::Value::Null);
                    let h = |k: &str| {
                        headers
                            .get(k)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned)
                    };
                    seen_srv.lock().unwrap().push((
                        method.clone(),
                        h("mcp-method"),
                        h("mcp-name"),
                        h("mcp-param-region"),
                    ));
                    let result = match method.as_str() {
                        "server/discover" => serde_json::json!({
                            "resultType": "complete",
                            "supportedVersions": ["2026-07-28"],
                            "capabilities": { "tools": {} },
                            "ttlMs": 0,
                            "cacheScope": "private"
                        }),
                        "tools/list" => serde_json::json!({
                            "resultType": "complete",
                            "ttlMs": 0,
                            "cacheScope": "private",
                            "tools": [
                                {
                                    "name": "query",
                                    "description": "ok",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {
                                            "region": { "type": "string", "x-mcp-header": "Region" }
                                        }
                                    }
                                },
                                {
                                    "name": "bad_tool",
                                    "description": "invalid float x-mcp-header",
                                    "inputSchema": {
                                        "type": "object",
                                        "properties": {
                                            "ratio": { "type": "number", "x-mcp-header": "Ratio" }
                                        }
                                    }
                                }
                            ]
                        }),
                        "tools/call" => {
                            let name = body["params"]["name"].as_str().unwrap_or("");
                            if name == "needs_input" {
                                serde_json::json!({
                                    "resultType": "input_required",
                                    "inputRequests": []
                                })
                            } else {
                                serde_json::json!({
                                    "resultType": "complete",
                                    "content": [{ "type": "text", "text": "ok" }],
                                    "isError": false
                                })
                            }
                        }
                        _ => serde_json::json!({ "resultType": "complete" }),
                    };
                    axum::Json(serde_json::json!({ "jsonrpc": "2.0", "id": id, "result": result }))
                }
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://127.0.0.1:{}/mcp",
        listener.local_addr().unwrap().port()
    );
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });

    let c = client(url, None);
    let session = c.open_session("tessera").await.expect("modern open");
    assert_eq!(session.revision, "2026-07-28");
    assert!(session.era.is_modern());

    let (tools, hint) = c.list_tools(&session).await.expect("list_tools");
    assert_eq!(tools.len(), 1);
    assert_eq!(tools[0].name, "query");
    assert!(!hint.is_cacheable());
    assert_eq!(hint.ttl_ms, Some(0));
    assert_eq!(
        hint.cache_scope,
        Some(tessera_core::mcp_protocol::CacheScope::Private)
    );

    let res = c
        .call_tool_with_schema(
            &session,
            "query",
            &serde_json::json!({ "region": "us-west1" }),
            Some(&tools[0].input_schema),
        )
        .await
        .expect("call_tool_with_schema");
    assert_eq!(res.content[0]["text"], "ok");

    let mrtr_err = c
        .call_tool(&session, "needs_input", &serde_json::json!({}))
        .await
        .expect_err("input_required must fail");
    assert!(mrtr_err.wording().contains("input_required"), "{mrtr_err}");

    let log = seen.lock().unwrap().clone();
    assert_eq!(log[0].0, "server/discover");
    assert_eq!(log[0].1.as_deref(), Some("server/discover"));
    assert_eq!(log[1].0, "tools/list");
    assert_eq!(log[1].1.as_deref(), Some("tools/list"));
    assert_eq!(log[2].0, "tools/call");
    assert_eq!(log[2].1.as_deref(), Some("tools/call"));
    assert_eq!(log[2].2.as_deref(), Some("query"));
    assert_eq!(log[2].3.as_deref(), Some("us-west1"));
}

#[tokio::test]
async fn unsupported_protocol_version_32022_negotiates_down_to_legacy() {
    let app = axum::Router::new().route(
        "/mcp",
        post(|body: axum::Json<serde_json::Value>| async move {
            let method = body.get("method").and_then(|m| m.as_str()).unwrap_or("");
            let id = body.get("id").cloned().unwrap_or(serde_json::Value::Null);
            if method == "server/discover" {
                return (
                    axum::http::StatusCode::BAD_REQUEST,
                    axum::Json(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {
                            "code": -32022,
                            "message": "Unsupported protocol version",
                            "data": {
                                "supported": ["2025-11-25"],
                                "requested": "2026-07-28"
                            }
                        }
                    })),
                );
            }
            if method == "initialize" {
                return (
                    axum::http::StatusCode::OK,
                    axum::Json(serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "protocolVersion": "2025-11-25", "capabilities": {} }
                    })),
                );
            }
            (
                axum::http::StatusCode::OK,
                axum::Json(serde_json::json!({ "jsonrpc": "2.0", "id": id, "result": {} })),
            )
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

    let c = client(url, None);
    let session = c.open_session("tessera").await.expect("negotiates down");
    assert_eq!(session.revision, "2025-11-25");
    assert!(!session.era.is_modern());
}
