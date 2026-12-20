//! Spike: generate one reply from canned Agent context through
//! `tessera::generation`, with per-run model, effort, and temperature
//! overrides. Proves the rig leg before the core slice depends on it.

use std::time::Duration;

use clap::Parser;
use tessera::generation::{
    Effort, GenSpec, Generator, OpenRouterConfig, ProviderRouting, RouteService, Turn,
};

#[derive(Debug, Parser)]
#[command(
    name = "tessera-spike",
    about = "Generate one reply from canned context"
)]
struct Args {
    #[arg(long, env = "OPENROUTER_API_KEY", hide_env_values = true)]
    api_key: String,
    /// Defaults to OpenRouter's public endpoint.
    #[arg(long, env = "OPENROUTER_BASE_URL")]
    base_url: Option<String>,
    #[arg(long, default_value = "anthropic/claude-sonnet-4.5")]
    model: String,
    #[arg(long, default_value = "low")]
    effort: Effort,
    #[arg(long, default_value_t = 0.9)]
    temperature: f64,
    #[arg(long, default_value_t = 4096)]
    max_output_tokens: u64,
    /// Idle watchdog window in milliseconds.
    #[arg(long, default_value_t = 60_000)]
    idle_ms: u64,
    /// Comma-separated OpenRouter provider order, e.g. `anthropic,google-vertex`.
    #[arg(long, value_delimiter = ',')]
    provider_order: Vec<String>,
    #[arg(long)]
    allow_fallbacks: Option<bool>,
}

fn canned(args: &Args) -> GenSpec {
    GenSpec {
        service: RouteService::OpenRouter,
        model: args.model.clone(),
        messages: vec![
            Turn::system(
                "You are Tessera, a concise and friendly assistant. \
                 Earlier in this conversation the user said they are planning a trip to Lisbon.",
            ),
            Turn::user("I'm going to Lisbon next month."),
            Turn::assistant("Lovely! Spring there is mild. Anything you'd like to plan?"),
        ],
        prompt: "Suggest one neighbourhood to stay in, in one sentence.".into(),
        prompt_parts: Vec::new(),
        temperature: Some(args.temperature),
        max_output_tokens: Some(args.max_output_tokens),
        effort: Some(args.effort),
        routing: ProviderRouting {
            order: args.provider_order.clone(),
            allow_fallbacks: args.allow_fallbacks,
            extra: Default::default(),
        },
        idle: Duration::from_millis(args.idle_ms),
        session_id: None,
        cache_anchors: None,
    }
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    if let Err(err) = tessera_observability::load_dotenv() {
        eprintln!("tessera-spike: {err:#}");
        return std::process::ExitCode::FAILURE;
    }
    let args = Args::parse();
    if let Err(err) = tessera_observability::init_logging("warn") {
        eprintln!("tessera-spike: {err:#}");
        return std::process::ExitCode::FAILURE;
    }
    let mut config = OpenRouterConfig::new(args.api_key.clone());
    if let Some(url) = &args.base_url {
        config = config.with_base_url(url.clone());
    }
    let spec = canned(&args);
    match Generator::openrouter(config).generate(&spec, |_| {}).await {
        Ok(out) => {
            println!("{}", out.text);
            eprintln!(
                "model={} effort={} temperature={:?} input_tokens={:?} output_tokens={:?} \
                 reasoning_tokens={:?} cost_usd={:?} provider={:?}",
                spec.model,
                args.effort,
                spec.temperature,
                out.usage.input_tokens,
                out.usage.output_tokens,
                out.usage.reasoning_tokens,
                out.usage.cost_usd,
                out.upstream_provider,
            );
            std::process::ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("tessera-spike: {err}");
            std::process::ExitCode::FAILURE
        }
    }
}
