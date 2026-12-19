//! `tessera-worker`: standalone SQS drain worker, LLM generation runtime, and
//! SSE streaming outlet publisher (zero Axum, zero OAuth signing keys).

use std::io::IsTerminal;

use anyhow::Context;
use clap::Parser;
use tessera_core::keys::Keys;
use tessera_core::outlet::Outlet;
use tessera_generation::{Generator, OpenRouterConfig, PromptSource};
use tessera_mcp::McpHandle;
use tessera_observability::Tracer;
use tessera_queue::claim_check::ClaimCheckStore;
use tessera_queue::sqs::SqsFabric;
use tessera_store::context::ContextStore;
use tessera_store::redis_client;
use tessera_store::steering::SteeringDeps;
use tessera_store::task::{TaskKnobs, TaskRegistry};
use tessera_store::usage::UsageLedger;
use tessera_transport::Streams;
use tessera_worker::compaction::Compactor;
use tessera_worker::config::{WorkerArgs, WorkerConfig};
use tessera_worker::drain::{DrainParts, GenerationResponder};
use tessera_worker::health::serve_health_probe;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

#[derive(Debug, Parser)]
#[command(
    name = "tessera-worker",
    version,
    about = "Tessera SQS drain worker and LLM generation runtime"
)]
struct Cli {
    #[command(flatten)]
    args: WorkerArgs,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let config = WorkerConfig::from_args(&cli.args)?;

    let tracer = Tracer::new(&config.langfuse);
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal());
    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .with(tracer.tracing_layer())
        .try_init();

    let mut redis = redis_client::connect(&config.redis_uri)
        .await
        .context("connecting to Redis")?;
    redis_client::check_floor(&mut redis).await?;
    let redis_client =
        redis::Client::open(config.redis_uri.as_str()).context("building Redis client")?;

    let mut aws_loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(endpoint) = &config.endpoint_url {
        aws_loader = aws_loader.endpoint_url(endpoint);
    }
    let sdk = aws_loader.load().await;
    let db = aws_sdk_dynamodb::Client::new(&sdk);

    let streams = Streams::redis_with_pubsub(redis.clone(), redis_client, &config.redis_key_prefix);
    let outlet = Outlet::streaming(config.outlet.clone(), streams);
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

    let mut openrouter =
        OpenRouterConfig::new(config.openrouter_api_key.clone().unwrap_or_default());
    if let Some(base_url) = &config.openrouter_base_url {
        openrouter = openrouter.with_base_url(base_url.clone());
    }
    let mut generator = Generator::openrouter(openrouter);
    if let Some(isoquant) = config.isoquant_config() {
        generator = generator.with_isoquant(isoquant);
    }

    let prompts = PromptSource::from_langfuse(&config.langfuse);
    tokio::spawn({
        let prompts = prompts.clone();
        async move { prompts.warm().await }
    });
    let mcp = McpHandle::new(
        config.mcp.clone(),
        redis.clone(),
        config.redis_key_prefix.clone(),
    );
    let context_store = ContextStore::dynamodb(
        db,
        &config.context_table,
        keys.clone(),
        config.context_idle_ttl_seconds,
    );
    let tasks = TaskRegistry::new(
        redis.clone(),
        keys.clone(),
        TaskKnobs {
            register_min_turns: config.task_register_min_turns,
            entry_ttl_seconds: config.drain_knobs.record_ttl_seconds,
            list_max: config.task_list_max,
            description_max_bytes: 512,
        },
    );
    let usage = UsageLedger::redis(
        redis.clone(),
        &config.redis_key_prefix,
        config.drain_knobs.record_ttl_seconds,
    );
    let compactor = Compactor::new(
        generator.clone(),
        config.generation_config.clone(),
        context_store.clone(),
    )
    .with_tracer(tracer.clone());

    let responder = GenerationResponder::new(generator, config.generation_config.clone())
        .with_context(context_store.clone())
        .with_mcp(mcp)
        .with_prompts(prompts)
        .with_tracer(tracer.clone())
        .with_steering(steering)
        .with_tasks(tasks)
        .with_search(config.search.clone())
        .with_fetch(config.fetch.clone())
        .with_usage(usage.clone())
        .with_plans(outlet.clone(), config.outlet.report_plan_enabled);

    let drain = tessera_worker::drain::start(
        DrainParts {
            context: context_store,
            redis: redis.clone(),
            keys,
            fabric,
            outlet,
            responder,
            default_route: config.default_route.clone(),
            store,
            usage: Some(usage),
            compactor: Some(compactor),
        },
        config.drain_knobs,
    );

    let health_cancel = CancellationToken::new();
    let health_task = if config.health_port > 0 {
        let listener = tokio::net::TcpListener::bind(("0.0.0.0", config.health_port))
            .await
            .with_context(|| format!("binding worker health port {}", config.health_port))?;
        tracing::info!(
            port = config.health_port,
            "tessera-worker health probe listening"
        );
        Some(tokio::spawn(serve_health_probe(
            listener,
            redis,
            health_cancel.clone(),
        )))
    } else {
        None
    };

    tracing::info!(queue = %config.queue_url, "tessera-worker draining");
    shutdown_signal().await;
    health_cancel.cancel();
    if let Some(handle) = health_task {
        let _ = handle.await;
    }
    drain.shutdown().await;
    tracer.flush();
    tracing::info!("tessera-worker stopped");
    Ok(())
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
    tracing::info!("shutdown requested; draining tessera-worker");
}
