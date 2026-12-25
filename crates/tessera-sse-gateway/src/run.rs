//! Boot path for `tessera-sse-gateway` and `tessera sse`.

use std::time::Duration;

use anyhow::Context;
use tessera_auth::JwtVerifier;
use tessera_transport::{Http2BusConfig, PushUrl, Streams};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::config::{SseGatewayArgs, SseGatewayConfig};
use crate::server::{SseGatewayDeps, build_router};

pub async fn run(args: SseGatewayArgs) -> anyhow::Result<()> {
    let config = SseGatewayConfig::from_args(&args)?;
    tessera_observability::init_logging(tessera_observability::DEFAULT_LOG_FILTER)?;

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
    if let Err(error) = verifier.refresh_remote().await {
        log::warn!(error:%, jwks_url:% = config.oauth_jwks_url; "initial JWKS fetch deferred");
    }

    let push_listener =
        TcpListener::bind((config.live_push_bind_addr.as_str(), config.live_push_port))
            .await
            .with_context(|| {
                format!(
                    "binding internal HTTP/2 push listener {}:{}",
                    config.live_push_bind_addr, config.live_push_port
                )
            })?;
    let push_addr = push_listener.local_addr()?;
    let self_push_url = match config.live_push_advertise_url.clone() {
        Some(url) => url,
        None => PushUrl::parse(
            &format!("http://{push_addr}"),
            &config.live_push_allowed_hosts,
        )
        .context("building default LIVE_PUSH_ADVERTISE_URL from bound push listener")?,
    };

    let bus_config = Http2BusConfig::new(
        config.live_push_secret.clone(),
        config.live_push_allowed_hosts.clone(),
    )?
    .with_self_push_url(self_push_url.clone());
    let (streams, bus) =
        Streams::dynamodb_with_http2(db, &config.context_table, &config.key_prefix, bus_config)?;

    let shutdown = CancellationToken::new();
    let push_shutdown = CancellationToken::new();
    let push_cancel = push_shutdown.clone();
    let push_router = bus.push_router();
    let push_task = tokio::spawn(async move {
        let _ = axum::serve(push_listener, push_router)
            .with_graceful_shutdown(async move {
                push_cancel.cancelled().await;
            })
            .await;
    });

    let router = build_router(SseGatewayDeps {
        public_url: config.public_url.clone(),
        oauth_issuer_url: config.oauth_issuer_url.clone(),
        allowed_origins: config.allowed_origins.clone(),
        verifier,
        streams,
        max_connections: config.max_connections,
        drain_window: config.drain_window,
        shutdown: shutdown.clone(),
    });

    let listener = TcpListener::bind((config.bind_addr.as_str(), config.port))
        .await
        .with_context(|| format!("binding SSE gateway {}:{}", config.bind_addr, config.port))?;
    let port = listener.local_addr()?.port();
    log::info!(
        port,
        push_url:% = self_push_url,
        replica_id:% = bus.replica_id(),
        max_connections = config.max_connections,
        drain_window_ms = config.drain_window.as_millis() as u64;
        "tessera-sse-gateway listening"
    );

    let signal_shutdown = shutdown.clone();
    let serve_result = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            signal_shutdown.cancel();
        })
        .await
        .context("serving tessera-sse-gateway");

    push_shutdown.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(2), push_task).await;
    bus.shutdown();
    serve_result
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
    log::info!("shutdown requested; draining tessera-sse-gateway");
}
