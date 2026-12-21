//! `tessera run`: boot validations, shared clients, the merged OAuth/OIDC +
//! MCP/SSE gateway, and the drain that answers queued envelopes through the outlet.

use std::sync::Arc;

use anyhow::Context;
use axum::Router;
use axum::extract::Request;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use redis::aio::ConnectionManager;
use serde_json::{Value, json};
use tessera_auth::{Auth, JwtVerifier};
use tessera_http::server::{SHUTDOWN_TIMEOUT, http_request_span, request_timeout};
use tessera_mcp_server::config::InferenceAdmission;
use tessera_mcp_server::intake::{Inlet, InletKnobs, Owners, SqsInlet};
use tessera_mcp_server::server::{McpServerDeps, build_embedded_router};
use tessera_store::steering::SteeringDeps;
use tessera_store::task::TaskLister;
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;

use crate::claim_check::ClaimCheckStore;
use crate::config::{RunArgs, RunConfig, SqsConfig};
use crate::context::ContextLoader;
use crate::drain::{DrainKnobs, DrainParts, GenerationResponder};
use crate::keys::Keys;
use crate::outlet::OutletRegistry;
use crate::sqs::SqsFabric;
use crate::usage::UsageLedger;

/// Logs go to stderr; `RUST_LOG` overrides the `info` default.
pub fn init_tracing() {
    let _ = crate::observability::init_logging(crate::observability::DEFAULT_LOG_FILTER);
}

/// The AWS config shared by SQS and S3; `RUN_SQS_S3_ENDPOINT_URL` points both at
/// one endpoint (LocalStack in development).
pub async fn aws_config(sqs: &SqsConfig) -> aws_config::SdkConfig {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(endpoint) = &sqs.endpoint_url {
        loader = loader.endpoint_url(endpoint);
    }
    loader.load().await
}

struct GatewayParts<I> {
    auth: Auth,
    owners: Owners,
    streams: Streams,
    inlet: I,
    inference: InferenceAdmission,
    tasks: Option<(Arc<dyn TaskLister>, usize)>,
    steering: Option<SteeringDeps>,
    readiness: Option<ConnectionManager>,
    shutdown: CancellationToken,
}

/// Merges `Auth::router()`, `tessera_mcp_server::server::build_embedded_router(...)`,
/// `/healthz`, and `/readyz` onto one Axum router without duplicate-route panics,
/// verifying Bearer + `X-Id-Token` JWTs in-process from `Auth::jwks_json()`.
fn build_all_in_one_router<I: Inlet>(parts: GatewayParts<I>) -> anyhow::Result<Router> {
    let issuer = parts.auth.issuer().to_owned();
    let origin = parts.auth.origin().trim_end_matches('/').to_owned();
    let mut audiences = vec![parts.auth.audience().to_owned()];
    if !audiences.contains(&origin) {
        audiences.push(origin.clone());
    }
    let verifier =
        JwtVerifier::from_jwks_value(issuer.clone(), audiences, &parts.auth.jwks_json())?;
    let mcp_router = build_embedded_router(McpServerDeps {
        public_url: origin.clone(),
        oauth_issuer_url: issuer,
        allowed_origins: vec![origin],
        verifier,
        owners: parts.owners,
        streams: parts.streams,
        inlet: parts.inlet,
        inference: parts.inference,
        tasks: parts.tasks,
        steering: parts.steering,
        readiness: parts.readiness.clone(),
        shutdown: parts.shutdown.clone(),
    });
    let readiness = parts.readiness;
    let draining = parts.shutdown;
    Ok(parts
        .auth
        .router()
        .merge(mcp_router)
        .route(
            "/healthz",
            get(|| async { respond(StatusCode::OK, json!({"status": "ok"})) }),
        )
        .route(
            "/readyz",
            get(move || {
                let readiness = readiness.clone();
                async move { readyz_with(readiness).await }
            }),
        )
        .fallback(|| async {
            log::debug!("all-in-one route not found");
            closing(StatusCode::NOT_FOUND, json!({"error": "not found"}))
        })
        .layer(axum::middleware::from_fn(request_timeout))
        .layer(axum::middleware::from_fn(
            move |request: Request, next: axum::middleware::Next| {
                let draining = draining.clone();
                async move {
                    if draining.is_cancelled() {
                        log::debug!("all-in-one server rejected request while draining");
                        return closing(
                            StatusCode::SERVICE_UNAVAILABLE,
                            json!({"error": "draining"}),
                        );
                    }
                    next.run(request).await
                }
            },
        ))
        .layer(axum::middleware::from_fn(http_request_span)))
}

async fn readyz_with(readiness: Option<ConnectionManager>) -> Response {
    let Some(mut con) = readiness else {
        return respond(StatusCode::OK, json!({"status": "ready"}));
    };
    match redis::cmd("PING").query_async::<String>(&mut con).await {
        Ok(_) => respond(StatusCode::OK, json!({"status": "ready"})),
        Err(error) => {
            log::warn!(error:%; "readiness redis ping failed");
            respond(
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"status": "unavailable"}),
            )
        }
    }
}

fn respond(status: StatusCode, body: Value) -> Response {
    (status, axum::Json(body)).into_response()
}

fn closing(status: StatusCode, body: Value) -> Response {
    let mut response = respond(status, body);
    response
        .headers_mut()
        .insert(header::CONNECTION, HeaderValue::from_static("close"));
    response
}

pub async fn run(args: RunArgs) -> anyhow::Result<()> {
    let config = RunConfig::from_args(&args)?;
    let auth_config: tessera_auth::AuthConfig = serde_json::from_slice(
        &tokio::fs::read(&config.auth_config_file)
            .await
            .context("reading AUTH_CONFIG_FILE")?,
    )
    .map_err(|_| anyhow::anyhow!("invalid AUTH_CONFIG_FILE"))?;
    anyhow::ensure!(
        auth_config.table != config.context_table,
        "auth and context require separate DynamoDB tables"
    );
    crate::observability::init_logging(crate::observability::DEFAULT_LOG_FILTER)?;
    let tracer = crate::observability::Tracer::new(&config.langfuse);
    let mut redis = crate::redis_client::connect(&config.redis.uri)
        .await
        .context("connecting to Redis")?;
    crate::redis_client::check_floor(&mut redis).await?;

    let sdk = aws_config(&config.sqs).await;
    let db = aws_sdk_dynamodb::Client::new(&sdk);
    let auth_table = auth_config.table.clone();
    let auth = Auth::new(auth_config, db.clone())?;
    let redis_pubsub_client = redis::Client::open(config.redis.uri.as_str())
        .expect("redis client builds from a connected URI");
    let streams = Streams::redis_with_pubsub(
        redis.clone(),
        redis_pubsub_client.clone(),
        &config.redis.key_prefix,
    );
    let owners = Owners::dynamodb(db.clone(), auth_table);
    let outlet_registry = Arc::new(OutletRegistry::with_sse(
        config.outlet.clone(),
        streams.clone(),
    ));
    let fabric = SqsFabric::new(&sdk, &config.sqs.queue_url);
    // Derive the bucket's home region once at boot: the queue's region is
    // not necessarily the bucket's, and a wrong-region client only learns
    // it from S3 redirect errors.
    let store = match config.sqs.claim_bucket.as_deref() {
        Some(bucket) => {
            Some(ClaimCheckStore::resolve(&sdk, bucket, config.sqs.endpoint_url.is_some()).await)
        }
        None => None,
    };
    let keys = Keys::with_prefix(&config.redis.key_prefix);
    let steering = SteeringDeps {
        redis: redis.clone(),
        keys: keys.clone(),
        knobs: config.steering,
    };
    let mut openrouter = crate::generation::OpenRouterConfig::new(
        config
            .inference
            .openrouter_api_key
            .clone()
            .unwrap_or_default(),
    );
    if let Some(base_url) = &config.inference.openrouter_base_url {
        openrouter = openrouter.with_base_url(base_url.clone());
    }
    let mut generator = crate::generation::Generator::openrouter(openrouter);
    // Isoquant legs ride the same driver at the Isoquant base URL; without
    // a key every Isoquant leg fails closed, like an OpenRouter leg without
    // its key. Boot already refused a default policy naming a keyless
    // service, so this only arms per-push Isoquant routes.
    if let Some(api_key) = config.inference.isoquant_api_key.clone() {
        generator = generator.with_isoquant(
            crate::generation::IsoquantConfig::new(
                api_key,
                config.inference.isoquant_base_url.clone(),
            )
            .with_pricing(config.inference.isoquant_pricing.clone()),
        );
    }
    let prompts = crate::generation::PromptSource::from_langfuse(&config.langfuse);
    // Boot-warm the served prompts behind their own budgets; a degraded
    // fetch only logs, and warming never refuses boot.
    tokio::spawn({
        let prompts = prompts.clone();
        async move { prompts.warm().await }
    });
    let mcp = crate::generation::mcp::McpHandle::new(
        config.mcp.clone(),
        redis.clone(),
        config.redis.key_prefix.clone(),
    );
    let context_store = crate::context::ContextStore::dynamodb(
        db,
        &config.context_table,
        keys.clone(),
        config.worker.context_idle_ttl_seconds,
    );
    let generation_config = config
        .inference
        .generation_config(config.worker.generation_total_ceiling_ms);
    let tasks = crate::task::TaskRegistry::new(
        redis.clone(),
        keys.clone(),
        crate::task::TaskKnobs {
            register_min_turns: config.worker.task_register_min_turns,
            description_max_bytes: config.worker.task_description_max_bytes,
            entry_ttl_seconds: config.worker.task_entry_ttl_seconds,
            list_max: config.worker.task_list_max,
        },
    );
    // The billed-step ledger: the responder records every executed leg, and
    // the drain merges the settled total into delivered outcomes.
    let usage = UsageLedger::redis(
        redis.clone(),
        &config.redis.key_prefix,
        config.intake.seen_ttl_seconds,
    );
    let context_loader: Arc<dyn ContextLoader> = Arc::new(context_store.clone());
    let responder = GenerationResponder::new(generator.clone(), generation_config.clone())
        .with_steering(steering.clone())
        .with_mcp(mcp)
        .with_prompts(prompts)
        .with_tracer(tracer.clone())
        .with_tasks(tasks.clone())
        .with_search(config.search.clone())
        .with_fetch(config.fetch.clone())
        .with_usage(usage.clone())
        .with_plans(config.outlet.report_plan_enabled);
    let compactor =
        crate::compaction::Compactor::new(generator, generation_config, context_store.clone())
            .with_tracer(tracer.clone());
    let drain = crate::drain::start(
        DrainParts {
            context_loader,
            context: context_store,
            redis: redis.clone(),
            keys: keys.clone(),
            fabric: fabric.clone(),
            outlet_registry,
            responder,
            default_route: config.inference.default_route.clone(),
            store: store.clone(),
            usage: Some(usage),
            compactor: Some(compactor),
        },
        DrainKnobs::from_worker_knobs(
            config.worker.concurrency,
            config.worker.hold_deadline_ms,
            config.worker.stale_envelope_ms,
            config.worker.record_ttl_seconds,
            config.worker.context_idle_ttl_seconds,
            config.worker.shutdown_grace_ms,
        ),
    );
    // Cancelling the gateway's uploads and SSE streams on shutdown: an in-flight
    // claim-check PUT stops with the daemon instead of riding its cap.
    let intake_cancel = CancellationToken::new();
    let inlet = SqsInlet::new(
        redis.clone(),
        redis_pubsub_client,
        keys.clone(),
        fabric,
        store,
        InletKnobs::from(&config.intake),
    )
    .with_cancel(intake_cancel.clone());
    let router = match build_all_in_one_router(GatewayParts {
        auth,
        owners,
        streams,
        inlet,
        inference: config.inference.clone().into(),
        tasks: Some((Arc::new(tasks), config.worker.task_list_max)),
        steering: Some(steering),
        readiness: Some(redis),
        shutdown: intake_cancel.clone(),
    }) {
        Ok(router) => router,
        Err(error) => {
            drain.shutdown().await;
            return Err(error);
        }
    };

    // Keepalive on the bound socket: dead peers stop holding intake
    // slots forever. Timeouts cap the request (408) and the shutdown
    // drain; this covers the socket itself.
    let socket = tokio::net::TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.set_keepalive(true)?;
    socket.bind(format!("0.0.0.0:{}", config.intake.port).parse()?)?;
    let listener = match socket.listen(1024) {
        Ok(listener) => listener,
        Err(error) => {
            drain.shutdown().await;
            return Err(error)
                .with_context(|| format!("binding the intake port {}", config.intake.port));
        }
    };
    let port = listener.local_addr()?.port();
    log::info!(
        port,
        max_backlog = config.intake.max_backlog,
        claim_check = config.sqs.claim_bucket.is_some();
        "tessera all-in-one server listening"
    );
    let trigger = intake_cancel.clone();
    let serving = axum::serve(listener, router).with_graceful_shutdown(async move {
        shutdown_signal().await;
        trigger.cancel();
    });
    let mut server = std::pin::pin!(std::future::IntoFuture::into_future(serving));
    let served = tokio::select! {
        result = &mut server => result,
        _ = intake_cancel.cancelled() => {
            match tokio::time::timeout(SHUTDOWN_TIMEOUT, server).await {
                Ok(result) => result,
                Err(_) => {
                    log::warn!("gateway shutdown exceeded its cap; open connections are abandoned");
                    Ok(())
                }
            }
        }
    };
    log::info!("gateway stopped");
    drain.shutdown().await;
    // Flush attempt traces after the daemon stops: outcomes already
    // settled, and an exporter outage never fails shutdown.
    tracer.flush();
    served.context("serving the all-in-one gateway")
}

async fn shutdown_signal() {
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
    log::info!("shutdown requested; draining gateway, then the drain");
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use tessera_mcp_server::intake::{InletOutcome, Push};
    use tower::ServiceExt;

    #[derive(Clone)]
    struct AcceptingInlet;

    impl Inlet for AcceptingInlet {
        fn claim_check_enabled(&self) -> bool {
            false
        }

        async fn push(&self, _push: Push) -> InletOutcome {
            InletOutcome::Accepted {
                promote_failed: false,
            }
        }
    }

    #[tokio::test]
    async fn all_in_one_router_merges_auth_and_embedded_mcp_without_duplicate_routes() {
        let shutdown = CancellationToken::new();
        let app = build_all_in_one_router(GatewayParts {
            auth: tessera_auth::test_auth(),
            owners: Owners::memory(),
            streams: Streams::memory(),
            inlet: AcceptingInlet,
            inference: InferenceAdmission::default(),
            tasks: None,
            steering: None,
            readiness: None,
            shutdown: shutdown.clone(),
        })
        .expect("merged router builds without duplicate-route panic");

        // Discovery, JWKS, PRM, health, and readiness all return 200.
        for path in [
            "/.well-known/oauth-authorization-server",
            "/.well-known/openid-configuration",
            "/.well-known/oauth-protected-resource",
            "/.well-known/jwks.json",
            "/healthz",
            "/readyz",
        ] {
            let resp = app
                .clone()
                .oneshot(Request::get(path).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "path {path}");
        }

        // Retired REST intake routes return 404.
        for (method, path) in [
            ("POST", "/v1/envelopes"),
            ("POST", "/v1/prompts"),
            ("POST", "/v1/agents"),
            ("POST", "/v1/outlets"),
            ("GET", "/v1/tasks/agent-1"),
            ("POST", "/v1/envelopes/g1/steering"),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_FOUND, "{method} {path}");
        }

        // Embedded MCP route authenticates using in-process JwtVerifier from Auth::jwks_json().
        let access = tessera_auth::test_token(
            "user-a",
            "tessera-web",
            "openid prompts:write outlets:write outlets:read tasks:read steering:write",
        );
        let id_token = tessera_auth::test_id_token("user-a", "tessera-web", Some("Alice"), None);
        let mcp_resp = app
            .clone()
            .oneshot(
                Request::post("/mcp")
                    .header(header::AUTHORIZATION, format!("Bearer {access}"))
                    .header("x-id-token", &id_token)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
                            .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(mcp_resp.status(), StatusCode::OK);
        let body: Value =
            serde_json::from_slice(&to_bytes(mcp_resp.into_body(), 65_536).await.unwrap()).unwrap();
        assert!(body["result"]["tools"].is_array(), "got: {body}");

        // Draining returns 503 with Connection: close.
        shutdown.cancel();
        let drained = app
            .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(drained.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            drained
                .headers()
                .get(header::CONNECTION)
                .and_then(|v| v.to_str().ok()),
            Some("close")
        );
    }
}
