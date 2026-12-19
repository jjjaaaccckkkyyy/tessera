//! `tessera-http`: standalone HTTP intake, OAuth 2.1, and SSE streaming server.

use std::io::IsTerminal;
use std::sync::Arc;

use anyhow::Context;
use clap::Parser;
use tessera_core::keys::Keys;
use tessera_http::config::{HttpArgs, HttpConfig};
use tessera_http::intake::{Access, Door, InletKnobs, SqsInlet, serve};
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
    name = "tessera-http",
    version,
    about = "Tessera HTTP intake, OAuth 2.1, and SSE streaming server"
)]
struct Cli {
    #[command(flatten)]
    args: HttpArgs,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let config = HttpConfig::from_args(&cli.args)?;

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal());
    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .try_init();

    let auth_config: tessera_auth::AuthConfig = serde_json::from_slice(
        &tokio::fs::read(&config.auth_config_file)
            .await
            .context("reading AUTH_CONFIG_FILE")?,
    )
    .map_err(|_| anyhow::anyhow!("invalid AUTH_CONFIG_FILE"))?;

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

    let auth_table = auth_config.table.clone();
    let auth = tessera_auth::Auth::new(auth_config, db.clone())?;
    let streams = Streams::redis_with_pubsub(
        redis.clone(),
        redis_client.clone(),
        &config.redis_key_prefix,
    );
    let access = Access::dynamodb(auth, db, auth_table, streams);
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

    let intake_cancel = CancellationToken::new();
    let inlet = SqsInlet::new(
        redis.clone(),
        redis_client,
        keys,
        fabric,
        store,
        InletKnobs::from(&config.intake),
    )
    .with_cancel(intake_cancel.clone());

    let door = Door::new(config.intake.clone(), config.inference, inlet, access)
        .with_tasks(Arc::new(tasks), config.task_list_max)
        .with_steering(steering)
        .with_readiness(redis);

    let socket = tokio::net::TcpSocket::new_v4()?;
    socket.set_reuseaddr(true)?;
    socket.set_keepalive(true)?;
    socket.bind(format!("0.0.0.0:{}", config.intake.port).parse()?)?;
    let listener = socket
        .listen(1024)
        .with_context(|| format!("binding HTTP intake port {}", config.intake.port))?;
    let port = listener.local_addr()?.port();
    tracing::info!(
        port,
        max_backlog = config.intake.max_backlog,
        claim_check = config.claim_bucket.is_some(),
        "tessera-http listening"
    );

    serve(listener, door, async move {
        shutdown_signal().await;
        intake_cancel.cancel();
    })
    .await
    .context("serving tessera-http")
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
    tracing::info!("shutdown requested; draining tessera-http");
}
