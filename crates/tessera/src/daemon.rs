//! `tessera run`: boot validations, shared clients, the intake door, and
//! the drain that answers queued envelopes through the outlet.

use std::io::IsTerminal;

use anyhow::Context;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use crate::claim_check::ClaimCheckStore;
use crate::config::{RunArgs, RunConfig, SqsConfig};
use crate::drain::{DrainKnobs, DrainParts, GenerationResponder};
use crate::intake::{Door, InletKnobs, SqsInlet, serve};
use crate::keys::Keys;
use crate::outlet::Outlet;
use crate::sqs::SqsFabric;
use crate::usage::UsageLedger;

/// Logs go to stderr; `RUST_LOG` overrides the `info` default.
pub fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal())
        .try_init();
}

/// The AWS config shared by SQS and S3; `SQS_ENDPOINT_URL` points both at
/// one endpoint (LocalStack in development).
pub async fn aws_config(sqs: &SqsConfig) -> aws_config::SdkConfig {
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(endpoint) = &sqs.endpoint_url {
        loader = loader.endpoint_url(endpoint);
    }
    loader.load().await
}

pub async fn run(args: RunArgs) -> anyhow::Result<()> {
    init_tracing();
    let config = RunConfig::from_args(&args)?;
    let mut redis = crate::redis_client::connect(&config.redis.uri)
        .await
        .context("connecting to Redis")?;
    crate::redis_client::check_floor(&mut redis).await?;

    let sdk = aws_config(&config.sqs).await;
    let fabric = SqsFabric::new(&sdk, &config.sqs.queue_url);
    let store = config
        .sqs
        .claim_bucket
        .as_deref()
        .map(|bucket| ClaimCheckStore::new(&sdk, bucket, config.sqs.endpoint_url.is_some()));
    let keys = Keys::with_prefix(&config.redis.key_prefix);
    let steering = crate::steering::SteeringDeps {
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
    let generator = crate::generation::Generator::openrouter(openrouter);
    let prompts = crate::generation::PromptSource::from_langfuse(&config.langfuse);
    let tracer = crate::observability::Tracer::new(&config.langfuse);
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
    let context_store = crate::context::ContextStore::new(
        redis.clone(),
        keys.clone(),
        config.worker.context_idle_ttl_seconds,
    );
    let generation_config = config
        .inference
        .generation_config(config.worker.generation_total_ceiling_ms);
    let tasks = crate::task::TaskRegistry::new(
        redis.clone(),
        keys.clone(),
        crate::task::TaskKnobs::from_config(&config),
    );
    // The billed-step ledger: the responder records every executed leg, and
    // the drain merges the settled total into delivered outcomes.
    let usage = UsageLedger::redis(
        redis.clone(),
        &config.redis.key_prefix,
        config.intake.seen_ttl_seconds,
    );
    let responder = GenerationResponder::new(generator.clone(), generation_config.clone())
        .with_context(context_store.clone())
        .with_steering(steering.clone())
        .with_mcp(mcp)
        .with_prompts(prompts)
        .with_tracer(tracer.clone())
        .with_tasks(tasks.clone())
        .with_search(config.search.clone())
        .with_fetch(config.fetch.clone())
        .with_usage(usage.clone())
        // Working-line plan events ride their own outlet handle; the operator
        // knob gates them, and the envelope `reportPlan: false` still opts a
        // push out.
        .with_plans(
            Outlet::new(config.outlet.clone()),
            config.outlet.report_plan_enabled,
        );
    let compactor =
        crate::compaction::Compactor::new(generator, generation_config, context_store)
            .with_tracer(tracer.clone());
    let drain = crate::drain::start(
        DrainParts {
            redis: redis.clone(),
            keys: keys.clone(),
            fabric: fabric.clone(),
            outlet: Outlet::new(config.outlet.clone()),
            responder,
            default_route: config.inference.default_route.clone(),
            store: store.clone(),
            usage: Some(usage),
            compactor: Some(compactor),
        },
        DrainKnobs::from_config(&config),
    );
    let inlet = SqsInlet::new(
        redis.clone(),
        keys.clone(),
        fabric,
        store,
        InletKnobs::from(&config.intake),
    );
    let door = Door::new(config.intake.clone(), config.inference.clone(), inlet)
        .with_tasks(std::sync::Arc::new(tasks), config.worker.task_list_max)
        .with_steering(steering);

    let listener = match TcpListener::bind(("0.0.0.0", config.intake.port)).await {
        Ok(listener) => listener,
        Err(error) => {
            drain.shutdown().await;
            return Err(error)
                .with_context(|| format!("binding the intake port {}", config.intake.port));
        }
    };
    let port = listener.local_addr()?.port();
    tracing::info!(
        port,
        max_backlog = config.intake.max_backlog,
        claim_check = config.sqs.claim_bucket.is_some(),
        "intake listening"
    );
    let served = serve(listener, door, shutdown_signal()).await;
    tracing::info!("intake stopped");
    drain.shutdown().await;
    // Flush attempt traces after the daemon stops: outcomes already
    // settled, and an exporter outage never fails shutdown.
    tracer.flush();
    served.context("serving the intake door")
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
    tracing::info!("shutdown requested; draining intake, then the drain");
}
