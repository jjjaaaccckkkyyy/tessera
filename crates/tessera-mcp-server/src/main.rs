//! `tessera-mcp-server`: standalone OAuth-protected inbound MCP Streamable HTTP
//! server and agent SSE gateway.

use std::io::IsTerminal;
use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use tessera_auth::JwtVerifier;
use tessera_core::keys::Keys;
use tessera_http::intake::{InletKnobs, Owners, SqsInlet};
use tessera_mcp_server::config::{McpServerArgs, McpServerConfig};
use tessera_mcp_server::server::{McpServerDeps, build_router};
use tessera_queue::claim_check::ClaimCheckStore;
use tessera_queue::sqs::SqsFabric;
use tessera_store::redis_client;
use tessera_store::steering::SteeringDeps;
use tessera_store::task::{TaskKnobs, TaskRegistry};
use tessera_transport::Streams;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

#[derive(Debug, Parser)]
#[command(
    name = "tessera-mcp-server",
    version,
    about = "Tessera OAuth-protected MCP Streamable HTTP server and agent SSE gateway"
)]
struct Cli {
    #[command(flatten)]
    args: McpServerArgs,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let config = McpServerConfig::from_args(&cli.args)?;

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal());
    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .try_init();

    let mut redis = redis_client::connect(&config.redis_uri)
        .await
        .context("connecting to Redis")?;
    redis_client::check_floor(&mut redis).await?;
    let redis_client =
        redis::Client::open(config.redis_uri.as_str()).context("building Redis pubsub client")?;

    let mut aws_loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(endpoint) = &config.endpoint_url {
        aws_loader = aws_loader.endpoint_url(endpoint);
    }
    let sdk = aws_loader.load().await;
    let db = aws_sdk_dynamodb::Client::new(&sdk);

    let mut audiences = vec![config.oauth_audience.clone()];
    if !audiences.contains(&config.public_url) {
        audiences.push(config.public_url.clone());
    }
    let verifier = JwtVerifier::from_jwks_url(
        config.oauth_issuer_url.clone(),
        audiences,
        config.oauth_jwks_url.clone(),
    )?;
    // Warm JWKS at startup (best-effort; also refreshes on first request if auth boots later).
    if let Err(error) = verifier.refresh_remote().await {
        tracing::warn!(%error, jwks_url = %config.oauth_jwks_url, "initial JWKS fetch deferred");
    }

    let streams = Streams::redis_with_pubsub(
        redis.clone(),
        redis_client.clone(),
        &config.redis_key_prefix,
    );
    let owners = Owners::dynamodb(db, config.auth_table_name.clone());
    let fabric = SqsFabric::new(&sdk, &config.queue_url);
    let store = match config.claim_bucket.as_deref() {
        Some(bucket) => {
            Some(ClaimCheckStore::resolve(&sdk, bucket, config.endpoint_url.is_some()).await)
        }
        None => None,
    };
    let keys = Keys::with_prefix(&config.redis_key_prefix);
    let steering = SteeringDeps {
        redis: redis.clone(),
        keys: keys.clone(),
        knobs: config.steering,
    };
    let tasks = TaskRegistry::new(
        redis.clone(),
        keys.clone(),
        TaskKnobs {
            register_min_turns: 1,
            entry_ttl_seconds: config.intake.seen_ttl_seconds,
            list_max: config.task_list_max,
            description_max_bytes: 512,
        },
    );

    let shutdown = CancellationToken::new();
    let inlet = SqsInlet::new(
        redis.clone(),
        redis_client,
        keys,
        fabric,
        store,
        InletKnobs::from(&config.intake),
    )
    .with_cancel(shutdown.clone());

    let router = build_router(McpServerDeps {
        public_url: config.public_url.clone(),
        oauth_issuer_url: config.oauth_issuer_url.clone(),
        allowed_origins: config.allowed_origins.clone(),
        verifier,
        owners,
        streams,
        inlet,
        inference: config.inference,
        tasks: Some((Arc::new(tasks), config.task_list_max)),
        steering: Some(steering),
        readiness: Some(redis),
        shutdown: shutdown.clone(),
    });

    let listener = tokio::net::TcpListener::bind(("0.0.0.0", config.port))
        .await
        .with_context(|| format!("binding MCP server port {}", config.port))?;
    let port = listener.local_addr()?.port();
    tracing::info!(
        port,
        public_url = %config.public_url,
        oauth_issuer = %config.oauth_issuer_url,
        "tessera-mcp-server listening"
    );

    axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            shutdown.cancel();
        })
        .await
        .context("serving tessera-mcp-server")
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
    tracing::info!("shutdown requested; stopping tessera-mcp-server");
}
