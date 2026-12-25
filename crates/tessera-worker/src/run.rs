//! Shared worker startup and graceful shutdown path used by both the
//! standalone `tessera-worker` binary and `tessera worker`.

use std::sync::Arc;

use anyhow::Context;
use tessera_core::keys::Keys;
use tessera_core::outlet::{CallbackService, OutletRegistry};
use tessera_generation::{Generator, OpenRouterConfig, PromptSource};
use tessera_mcp::McpHandle;
use tessera_observability::Tracer;
use tessera_queue::claim_check::ClaimCheckStore;
use tessera_queue::sqs::SqsFabric;
use tessera_store::agent_prompt::AgentPromptStore;
use tessera_store::context::{ContextLoader, ContextStore};
use tessera_store::redis_client;
use tessera_store::steering::SteeringDeps;
use tessera_store::task::{TaskKnobs, TaskRegistry};
use tessera_store::usage::{DurableUsageStore, UsageLedger};
use tessera_transport::{Http2BusConfig, Streams};
use tokio_util::sync::CancellationToken;

use crate::compaction::Compactor;
use crate::config::{WorkerArgs, WorkerConfig};
use crate::drain::{DrainKnobs, DrainParts, GenerationResponder};
use crate::health::serve_health_probe;

pub async fn run(args: WorkerArgs) -> anyhow::Result<()> {
    let config = WorkerConfig::from_args(&args)?;

    tessera_observability::init_logging(tessera_observability::DEFAULT_LOG_FILTER)?;
    let tracer = Tracer::new(&config.langfuse);

    let mut redis = redis_client::connect(&config.redis.uri)
        .await
        .context("connecting to Redis")?;
    redis_client::check_floor(&mut redis).await?;

    let mut aws_loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(endpoint) = &config.sqs.endpoint_url {
        aws_loader = aws_loader.endpoint_url(endpoint);
    }
    let sdk = aws_loader.load().await;
    let db = aws_sdk_dynamodb::Client::new(&sdk);

    let bus_config = Http2BusConfig::new(
        config.live_push.secret.clone(),
        config.live_push.allowed_hosts.clone(),
    )?;
    let (streams, bus) = Streams::dynamodb_with_http2(
        db.clone(),
        &config.context_table,
        &config.redis.key_prefix,
        bus_config,
    )?;
    let mut outlet_registry = OutletRegistry::with_sse(config.outlet.clone(), streams);
    if let Some(cb) = &config.callback {
        outlet_registry.register(Arc::new(CallbackService::new(
            cb.url.clone(),
            cb.secret.clone(),
            false,
        )));
    }
    let outlet_registry = Arc::new(outlet_registry);
    let fabric = SqsFabric::new(&sdk, &config.sqs.queue_url);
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

    let mut openrouter = OpenRouterConfig::new(
        config
            .inference
            .openrouter_api_key
            .clone()
            .unwrap_or_default(),
    );
    if let Some(base_url) = &config.inference.openrouter_base_url {
        openrouter = openrouter.with_base_url(base_url.clone());
    }
    let mut generator = Generator::openrouter(openrouter);
    if let Some(mut isoquant) = config.inference.isoquant_config() {
        match isoquant.fetch_pricing().await {
            Ok(live) if !live.is_empty() => {
                let defaults = tessera_generation::default_isoquant_pricing();
                let mut merged = defaults.clone();
                for (model, rate) in live {
                    merged.insert(model, rate);
                }
                for (model, rate) in &config.inference.isoquant_pricing {
                    if defaults.get(model) != Some(rate) {
                        merged.insert(model.clone(), rate.clone());
                    }
                }
                log::info!(models = merged.len(); "loaded live isoquant pricing");
                isoquant = isoquant.with_pricing(merged);
            }
            Ok(_) => {
                log::warn!("isoquant /v1/models returned no pricing; using configured defaults");
            }
            Err(error) => {
                log::warn!(error:%; "isoquant live pricing fetch failed; using configured defaults");
            }
        }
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
        config.redis.key_prefix.clone(),
    );
    let durable_usage =
        DurableUsageStore::dynamodb(db.clone(), &config.context_table, keys.clone());
    let agent_prompts = AgentPromptStore::dynamodb(db.clone(), &config.context_table, keys.clone());
    let context_store = ContextStore::dynamodb(
        db,
        &config.context_table,
        keys.clone(),
        config.worker.context_idle_ttl_seconds,
    );
    let generation_config = config
        .inference
        .generation_config(config.worker.generation_total_ceiling_ms);
    let tasks = TaskRegistry::new(
        redis.clone(),
        keys.clone(),
        TaskKnobs {
            register_min_turns: config.worker.task_register_min_turns,
            description_max_bytes: config.worker.task_description_max_bytes,
            entry_ttl_seconds: config.worker.task_entry_ttl_seconds,
            list_max: config.worker.task_list_max,
        },
    );
    let usage = UsageLedger::redis(
        redis.clone(),
        &config.redis.key_prefix,
        config.worker.record_ttl_seconds,
    );
    let compactor = Compactor::new(
        generator.clone(),
        generation_config.clone(),
        context_store.clone(),
    )
    .with_tracer(tracer.clone())
    .with_durable_usage(durable_usage.clone());

    let context_loader: Arc<dyn ContextLoader> = Arc::new(context_store.clone());
    let responder = GenerationResponder::new(generator, generation_config)
        .with_mcp(mcp)
        .with_prompts(prompts)
        .with_agent_prompts(agent_prompts)
        .with_tracer(tracer.clone())
        .with_steering(steering)
        .with_tasks(tasks)
        .with_search(config.search.clone())
        .with_fetch(config.fetch.clone())
        .with_usage(usage.clone())
        .with_durable_usage(durable_usage.clone())
        .with_plans(config.outlet.report_plan_enabled);

    let health_listener = if config.health_port > 0 {
        Some(
            tokio::net::TcpListener::bind(("0.0.0.0", config.health_port))
                .await
                .with_context(|| format!("binding worker health port {}", config.health_port))?,
        )
    } else {
        None
    };

    let drain = crate::drain::start(
        DrainParts {
            context_loader,
            context: context_store,
            redis: redis.clone(),
            keys,
            fabric,
            outlet_registry,
            responder,
            default_route: config.inference.default_route.clone(),
            store,
            usage: Some(usage),
            durable_usage: Some(durable_usage),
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

    let health_cancel = CancellationToken::new();
    let health_task = health_listener.map(|listener| {
        log::info!(
            port = config.health_port;
            "tessera-worker health probe listening"
        );
        tokio::spawn(serve_health_probe(listener, redis, health_cancel.clone()))
    });

    log::info!(queue:% = config.sqs.queue_url; "tessera-worker draining");
    shutdown_signal().await;
    health_cancel.cancel();
    if let Some(handle) = health_task {
        let _ = handle.await;
    }
    drain.shutdown().await;
    bus.shutdown();
    tracer.flush();
    log::info!("tessera-worker stopped");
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
    log::info!("shutdown requested; draining tessera-worker");
}
