//! `tessera run`: boot validations, shared clients, the intake door, and
//! the drain that answers queued envelopes through the outlet.

use std::io::IsTerminal;

use anyhow::Context;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::layer::SubscriberExt as _;
use tracing_subscriber::util::SubscriberInitExt as _;

use crate::claim_check::ClaimCheckStore;
use crate::config::{RunArgs, RunConfig, SqsConfig};
use crate::drain::{DrainKnobs, DrainParts, GenerationResponder};
use crate::intake::{Access, Door, InletKnobs, SqsInlet, serve};
use crate::keys::Keys;
use crate::outlet::Outlet;
use crate::sqs::SqsFabric;
use crate::usage::UsageLedger;

/// Logs go to stderr; `RUST_LOG` overrides the `info` default.
pub fn init_tracing() {
    init_tracing_with_tracer(&crate::observability::Tracer::disabled());
}

/// Initialize stderr logging plus optional OpenTelemetry span bridging so
/// Rig's GenAI `tracing` spans (`invoke_agent`, `chat`, `execute_tool`)
/// export through the configured `Tracer`.
pub fn init_tracing_with_tracer(tracer: &crate::observability::Tracer) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(std::io::stderr().is_terminal());
    let _ = tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .with(tracer.tracing_layer())
        .try_init();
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
    let tracer = crate::observability::Tracer::new(&config.langfuse);
    init_tracing_with_tracer(&tracer);
    let mut redis = crate::redis_client::connect(&config.redis.uri)
        .await
        .context("connecting to Redis")?;
    crate::redis_client::check_floor(&mut redis).await?;

    let sdk = aws_config(&config.sqs).await;
    let db = aws_sdk_dynamodb::Client::new(&sdk);
    let auth_table = auth_config.table.clone();
    let auth = tessera_auth::Auth::new(auth_config, db.clone())?;
    let redis_pubsub_client = redis::Client::open(config.redis.uri.as_str())
        .expect("redis client builds from a connected URI");
    let streams = tessera_transport::Streams::redis_with_pubsub(
        redis.clone(),
        redis_pubsub_client,
        &config.redis.key_prefix,
    );
    let access = Access::dynamodb(auth, db.clone(), auth_table, streams.clone());
    let outlet = Outlet::streaming(config.outlet.clone(), streams);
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
        .with_plans(outlet.clone(), config.outlet.report_plan_enabled);
    let compactor =
        crate::compaction::Compactor::new(generator, generation_config, context_store.clone())
            .with_tracer(tracer.clone());
    let drain = crate::drain::start(
        DrainParts {
            context: context_store,
            redis: redis.clone(),
            keys: keys.clone(),
            fabric: fabric.clone(),
            outlet,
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
    // Cancelling the door's uploads on shutdown: an in-flight
    // claim-check PUT stops with the daemon instead of riding its cap.
    let intake_cancel = tokio_util::sync::CancellationToken::new();
    let inlet = SqsInlet::new(
        redis.clone(),
        redis::Client::open(config.redis.uri.as_str())
            .expect("redis client builds from a connected URI"),
        keys.clone(),
        fabric,
        store,
        InletKnobs::from(&config.intake),
    )
    .with_cancel(intake_cancel.clone());
    let door = Door::new(
        config.intake.clone(),
        config.inference.clone(),
        inlet,
        access,
    )
    .with_tasks(std::sync::Arc::new(tasks), config.worker.task_list_max)
    .with_steering(steering);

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
    tracing::info!(
        port,
        max_backlog = config.intake.max_backlog,
        claim_check = config.sqs.claim_bucket.is_some(),
        "intake listening"
    );
    let served = serve(listener, door, async move {
        shutdown_signal().await;
        intake_cancel.cancel();
    })
    .await;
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
