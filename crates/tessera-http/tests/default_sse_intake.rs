//! Standalone `tessera-http` contract: serves strictly `Auth::router()`,
//! `/healthz`, and `/readyz` with draining `503` and `404` on all retired REST
//! intake routes.

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode, header};
use axum::response::Response;
use clap::Parser;
use serde_json::{Value, json};
use tessera_auth::{test_auth, test_id_token, test_token};
use tessera_http::config::{HttpArgs, HttpConfig};
use tessera_http::server::{build_router, build_router_with_origin};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

async fn send(app: &Router, method: &str, uri: &str, body: Option<Value>) -> Response {
    let mut builder = Request::builder().method(method).uri(uri);
    let req_body = match body {
        Some(v) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    app.clone()
        .oneshot(builder.body(req_body).unwrap())
        .await
        .unwrap()
}

async fn body_json(resp: Response) -> Value {
    let bytes = to_bytes(resp.into_body(), 16_384).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[tokio::test]
async fn serves_oauth_oidc_discovery_jwks_and_health_probes_only() {
    let auth = test_auth();
    let app = build_router(auth, CancellationToken::new());

    // Health and readiness probes respond 200 without auth.
    let health = send(&app, "GET", "/healthz", None).await;
    assert_eq!(health.status(), StatusCode::OK);
    assert_eq!(body_json(health).await, json!({"status": "ok"}));

    let ready = send(&app, "GET", "/readyz", None).await;
    assert_eq!(ready.status(), StatusCode::OK);
    assert_eq!(body_json(ready).await, json!({"status": "ready"}));

    // OAuth 2.1 / OIDC discovery and JWKS endpoints stay served.
    for path in [
        "/.well-known/oauth-authorization-server",
        "/.well-known/openid-configuration",
        "/.well-known/oauth-protected-resource",
        "/.well-known/jwks.json",
    ] {
        let resp = send(&app, "GET", path, None).await;
        assert_eq!(resp.status(), StatusCode::OK, "path {path}");
    }

    let jwks = body_json(send(&app, "GET", "/.well-known/jwks.json", None).await).await;
    assert!(
        jwks["keys"].as_array().is_some_and(|keys| !keys.is_empty()),
        "expected non-empty JWKS: {jwks}"
    );
}

#[tokio::test]
async fn every_retired_rest_intake_route_returns_404_with_connection_close() {
    let auth = test_auth();
    let app = build_router(auth, CancellationToken::new());
    let access = test_token(
        "user-a",
        "tessera-web",
        "openid prompts:write outlets:write outlets:read tasks:read steering:write",
    );
    let id_token = test_id_token("user-a", "tessera-web", Some("Alice"), None);

    for (method, path, body) in [
        ("POST", "/v1/envelopes", Some(json!({"v": 1}))),
        ("POST", "/v1/prompts", Some(json!({"prompt": "hi"}))),
        ("POST", "/v1/agents", Some(json!({}))),
        ("POST", "/v1/outlets", Some(json!({}))),
        ("GET", "/v1/outlets/abc/events", None),
        ("GET", "/v1/events", None),
        ("GET", "/v1/tasks/agent-1", None),
        (
            "POST",
            "/v1/envelopes/gen-1/steering",
            Some(json!({"steeringId": "s1", "text": "steer"})),
        ),
        ("POST", "/mcp", Some(json!({}))),
    ] {
        let mut req = Request::builder().method(method).uri(path);
        req = req
            .header(header::AUTHORIZATION, format!("Bearer {access}"))
            .header("x-id-token", &id_token);
        let req_body = match body {
            Some(v) => {
                req = req.header(header::CONTENT_TYPE, "application/json");
                Body::from(v.to_string())
            }
            None => Body::empty(),
        };
        let resp = app
            .clone()
            .oneshot(req.body(req_body).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{method} {path}");
        assert_eq!(
            resp.headers()
                .get(header::CONNECTION)
                .and_then(|v| v.to_str().ok()),
            Some("close"),
            "{method} {path}"
        );
        assert_eq!(body_json(resp).await, json!({"error": "not found"}));
    }
}

#[tokio::test]
async fn draining_rejects_requests_with_503_and_connection_close() {
    let draining = CancellationToken::new();
    let app = build_router(test_auth(), draining.clone());
    draining.cancel();

    let resp = send(&app, "GET", "/healthz", None).await;
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        resp.headers()
            .get(header::CONNECTION)
            .and_then(|v| v.to_str().ok()),
        Some("close")
    );
    assert_eq!(body_json(resp).await, json!({"error": "draining"}));
}

#[test]
fn http_config_requires_auth_config_file_and_keeps_endpoint_override() {
    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        args: HttpArgs,
    }

    let ok_cli = TestCli::parse_from([
        "tessera-http",
        "--auth-config-file",
        "auth.json",
        "--port",
        "9091",
        "--run-sqs-s3-endpoint-url",
        "http://localhost:4566",
    ]);
    let cfg = HttpConfig::from_args(&ok_cli.args).unwrap();
    assert_eq!(cfg.auth_config_file, "auth.json");
    assert_eq!(cfg.port, 9091);
    assert_eq!(cfg.endpoint_url.as_deref(), Some("http://localhost:4566"));

    let empty_auth = TestCli::parse_from(["tessera-http", "--auth-config-file", "   "]);
    assert!(HttpConfig::from_args(&empty_auth.args).is_err());

    let blank_endpoint = TestCli::parse_from([
        "tessera-http",
        "--auth-config-file",
        "auth.json",
        "--run-sqs-s3-endpoint-url",
        "   ",
    ]);
    let cfg = HttpConfig::from_args(&blank_endpoint.args).unwrap();
    assert_eq!(cfg.endpoint_url, None);
}

#[tokio::test]
async fn cors_allows_loopback_and_configured_origin_and_never_emits_wildcard() {
    let app = build_router_with_origin(
        test_auth(),
        CancellationToken::new(),
        Some("https://app.tessera.example/".to_owned()),
    );

    // Loopback preflight allowed with credentials and exact echoed origin.
    for origin in [
        "http://localhost:5173",
        "https://127.0.0.1:8443",
        "https://app.tessera.example",
    ] {
        let req = Request::builder()
            .method("OPTIONS")
            .uri("/oauth/token")
            .header(header::ORIGIN, origin)
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::NO_CONTENT, "origin {origin}");
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .and_then(|v| v.to_str().ok()),
            Some(origin)
        );
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
                .and_then(|v| v.to_str().ok()),
            Some("true")
        );
        assert_eq!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_METHODS)
                .and_then(|v| v.to_str().ok()),
            Some("GET, POST, PATCH, DELETE, OPTIONS")
        );
        let allow_headers = resp
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
            .and_then(|v| v.to_str().ok())
            .unwrap();
        for needed in [
            "content-type",
            "authorization",
            "x-csrf-token",
            "x-id-token",
            "x-request-id",
        ] {
            assert!(
                allow_headers.contains(needed),
                "missing {needed} in {allow_headers}"
            );
        }
        assert_eq!(
            resp.headers()
                .get(header::VARY)
                .and_then(|v| v.to_str().ok()),
            Some("Origin")
        );
    }

    // Normal GET response echoes ACAO + ACAC + Vary for allowed origins.
    let ok_get = Request::builder()
        .method("GET")
        .uri("/healthz")
        .header(header::ORIGIN, "http://localhost:5173")
        .body(Body::empty())
        .unwrap();
    let resp = app.clone().oneshot(ok_get).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .and_then(|v| v.to_str().ok()),
        Some("http://localhost:5173")
    );
    assert_eq!(
        resp.headers()
            .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    assert_eq!(
        resp.headers()
            .get(header::VARY)
            .and_then(|v| v.to_str().ok()),
        Some("Origin")
    );

    // Unknown, spoofed, and wildcard origins are rejected without ACAO or ACAC.
    for bad_origin in [
        "https://evil.example",
        "http://localhost.evil.example",
        "http://evil@localhost",
        "*",
    ] {
        let preflight = Request::builder()
            .method("OPTIONS")
            .uri("/oauth/token")
            .header(header::ORIGIN, bad_origin)
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(preflight).await.unwrap();
        assert_eq!(
            resp.status(),
            StatusCode::FORBIDDEN,
            "bad origin {bad_origin}"
        );
        assert!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
        assert!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
                .is_none()
        );
        assert_eq!(
            resp.headers()
                .get(header::VARY)
                .and_then(|v| v.to_str().ok()),
            Some("Origin")
        );

        let normal = Request::builder()
            .method("GET")
            .uri("/healthz")
            .header(header::ORIGIN, bad_origin)
            .body(Body::empty())
            .unwrap();
        let resp = app.clone().oneshot(normal).await.unwrap();
        assert!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
        assert!(
            resp.headers()
                .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
                .is_none()
        );
    }
}
