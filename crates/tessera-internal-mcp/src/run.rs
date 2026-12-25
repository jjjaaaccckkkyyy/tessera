//! Server bootstrap and graceful shutdown for `tessera-internal-mcp`.

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::{Context, Result};
use tessera_auth::JwtVerifier;
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::config::{InternalMcpArgs, InternalMcpConfig};
use crate::memory::{MemoryBackend, SurrealMemoryBackend};
use crate::{InternalMcpDeps, build_router};

pub async fn run(args: InternalMcpArgs) -> Result<()> {
    let config = InternalMcpConfig::from_args(args)?;
    let bind: SocketAddr = format!("{}:{}", config.bind_addr, config.port)
        .parse()
        .context("parse INTERNAL_MCP_BIND_ADDR:INTERNAL_MCP_PORT")?;
    let verifier = JwtVerifier::from_jwks_url(
        config.oauth_issuer_url.clone(),
        config.audiences(),
        config.oauth_jwks_url.clone(),
    )?;
    let memory: Option<Arc<dyn MemoryBackend>> = if let Some(scfg) = &config.surrealdb {
        let backend = SurrealMemoryBackend::connect(scfg)
            .await
            .context("connect SurrealDB memory backend")?;
        backend
            .init_schema()
            .await
            .context("initialize SurrealDB memory schema")?;
        log::info!(
            url:% = scfg.url,
            ns:% = scfg.namespace,
            db:% = scfg.database;
            "SurrealDB graph memory backend connected"
        );
        Some(Arc::new(backend))
    } else {
        log::info!("graph memory tools disabled (SURREALDB_URL unset)");
        None
    };
    let shutdown = CancellationToken::new();
    let shutdown_signal = shutdown.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        shutdown_signal.cancel();
    });

    let app = build_router(InternalMcpDeps {
        public_url: config.public_url.clone(),
        oauth_issuer_url: config.oauth_issuer_url.clone(),
        required_scope: config.required_scope.clone(),
        allowed_origins: config.allowed_origins.clone(),
        verifier,
        memory,
        shutdown: shutdown.clone(),
    });
    let listener = TcpListener::bind(bind)
        .await
        .with_context(|| format!("bind internal MCP server on {bind}"))?;
    log::info!(
        bind:% = listener.local_addr()?,
        public_url:% = config.public_url,
        required_scope:% = config.required_scope;
        "tessera-internal-mcp listening"
    );
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            shutdown.cancelled().await;
        })
        .await
        .context("serve internal MCP server")
}
