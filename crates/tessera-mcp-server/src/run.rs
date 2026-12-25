//! Shared boot path for `tessera-mcp-server` and `tessera mcp`.

use std::sync::Arc;

use anyhow::Context;
use tessera_auth::JwtVerifier;
use tessera_core::keys::Keys;
use tessera_queue::claim_check::ClaimCheckStore;
use tessera_queue::sqs::SqsFabric;
use tessera_store::agent_prompt::AgentPromptStore;
use tessera_store::context::ContextStore;
use tessera_store::redis_client;
use tessera_store::steering::SteeringDeps;
use tessera_store::task::{TaskKnobs, TaskRegistry};
use tessera_store::workspace::WorkspaceStore;
use tessera_transport::{Http2BusConfig, PushUrl, Streams};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use crate::config::{McpServerArgs, McpServerConfig};
use crate::intake::{InletKnobs, Owners, SqsInlet};
use crate::server::{McpServerDeps, build_router_with_workspace_and_scheduler};
use crate::workspace::WorkspaceDeps;

const WORKSPACE_CONTEXT_IDLE_TTL_SECS: u64 = 30 * 24 * 3600;

pub async fn run(args: McpServerArgs) -> anyhow::Result<()> {
    let config = McpServerConfig::from_args(&args)?;

    tessera_observability::init_logging(tessera_observability::DEFAULT_LOG_FILTER)?;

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
        log::warn!(error:%, jwks_url:% = config.oauth_jwks_url; "initial JWKS fetch deferred");
    }

    let push_listener =
        TcpListener::bind((config.live_push_bind_addr.as_str(), config.live_push_port))
            .await
            .with_context(|| {
                format!(
                    "binding MCP internal HTTP/2 push listener {}:{}",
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
    let (streams, bus) = Streams::dynamodb_with_http2(
        db.clone(),
        &config.context_table,
        &config.redis_key_prefix,
        bus_config,
    )?;
    let owners = Owners::dynamodb(db.clone(), config.auth_table_name.clone());
    let fabric = SqsFabric::new(&sdk, &config.queue_url);
    let store = match config.claim_bucket.as_deref() {
        Some(bucket) => {
            Some(ClaimCheckStore::resolve(&sdk, bucket, config.endpoint_url.is_some()).await)
        }
        None => None,
    };
    let keys = Keys::with_prefix(&config.redis_key_prefix);
    let context_store = ContextStore::dynamodb(
        db.clone(),
        &config.context_table,
        keys.clone(),
        WORKSPACE_CONTEXT_IDLE_TTL_SECS,
    );
    let workspace_store = WorkspaceStore::dynamodb(db.clone(), &config.context_table, keys.clone());
    let agent_prompt_store = AgentPromptStore::dynamodb(db, &config.context_table, keys.clone());
    let workspace_deps = WorkspaceDeps::new(
        workspace_store,
        context_store,
        agent_prompt_store,
        config.routine_min_interval_secs,
        config.routine_poll_interval_ms,
    );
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
    let inlet = SqsInlet::new(
        redis.clone(),
        redis_client,
        keys,
        fabric,
        store,
        InletKnobs::from(&config.intake),
    )
    .with_cancel(shutdown.clone());

    let router = build_router_with_workspace_and_scheduler(
        McpServerDeps {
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
        },
        workspace_deps,
    );

    let listener = tokio::net::TcpListener::bind(("0.0.0.0", config.port))
        .await
        .with_context(|| format!("binding MCP server port {}", config.port))?;
    let port = listener.local_addr()?.port();
    log::info!(
        port,
        push_url:% = self_push_url,
        replica_id:% = bus.replica_id(),
        public_url:% = config.public_url,
        oauth_issuer:% = config.oauth_issuer_url;
        "tessera-mcp-server listening"
    );

    let serve_result = axum::serve(listener, router)
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            shutdown.cancel();
        })
        .await
        .context("serving tessera-mcp-server");
    push_shutdown.cancel();
    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), push_task).await;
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
    log::info!("shutdown requested; stopping tessera-mcp-server");
}
