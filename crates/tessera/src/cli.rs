//! Command-line surface: one `tessera` binary, one subcommand per role.

use clap::{Parser, Subcommand};

use crate::config::RunArgs;

#[derive(Debug, Parser)]
#[command(name = "tessera", version, about = "Tessera agent daemon")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the daemon: intake door, drain workers, and outlet.
    Run(Box<RunArgs>),
    /// Run the post-processor that compacts stored Agent context from the
    /// postprocess queue and delivers fresh summaries to the sink.
    Postprocess(Box<crate::postprocess::consumer::PostprocessArgs>),
    /// Drive a local generation through the real intake with a loopback outlet.
    Simulate(Box<SimulateArgs>),
}

/// `tessera simulate`: backend-free local runs. One message with `--message`,
/// or line-by-line prompts with `--interactive` (`/quit` or EOF ends the
/// session). The model defaults to `OPENROUTER_MODEL`; `--base-url`
/// (or `OPENROUTER_BASE_URL`) points the inference leg at another
/// OpenAI-compatible endpoint for hermetic runs.
#[derive(Debug, Clone, clap::Args)]
pub struct SimulateArgs {
    /// One message to deliver; required unless `--interactive` is set.
    #[arg(long)]
    pub message: Option<String>,
    /// Read messages line by line from stdin instead of sending one push.
    #[arg(long, default_value_t = false)]
    pub interactive: bool,
    /// The agent the simulated pushes belong to.
    #[arg(long, default_value = "simulate-agent")]
    pub agent_id: String,
    /// The interface the simulated pushes arrive through.
    #[arg(long, default_value = "web")]
    pub interface_id: String,
    /// The agent name rendered into the identity prompt.
    #[arg(long)]
    pub agent_name: Option<String>,
    /// The inference model for every simulated push.
    #[arg(long, env = "OPENROUTER_MODEL", default_value = crate::config::DEFAULT_OPENROUTER_MODEL)]
    pub model: String,
    /// Reasoning effort for a simulated push; unset leaves the daemon default.
    #[arg(long, env = "GENERATION_EFFORT_DEFAULT")]
    pub effort: Option<crate::generation::Effort>,
    /// Sampling temperature for a simulated push: finite, 0-2; unset leaves
    /// the daemon default.
    #[arg(long, value_parser = parse_temperature)]
    pub temperature: Option<f64>,
    /// Output token ceiling for a simulated push (>= 1); unset leaves the
    /// daemon default.
    #[arg(long, value_parser = parse_max_output_tokens)]
    pub max_output_tokens: Option<u64>,
    /// OpenRouter key; `OPENROUTER_API_KEY` wins over omission.
    #[arg(long, env = "OPENROUTER_API_KEY", hide_env_values = true)]
    pub api_key: Option<String>,
    /// OpenAI-compatible base URL override (`OPENROUTER_BASE_URL`).
    #[arg(long, env = "OPENROUTER_BASE_URL")]
    pub base_url: Option<String>,
    /// Absolute backstop over one simulated generation.
    #[arg(
        long,
        env = "GENERATION_TOTAL_TIMEOUT_DEFAULT_MS",
        default_value_t = 60_000
    )]
    pub timeout_ms: u64,
    /// Abort a silent stream after this silence; only ever tightens the wait.
    #[arg(
        long,
        env = "GENERATION_STREAM_IDLE_TIMEOUT_MS",
        default_value_t = 35_000
    )]
    pub idle_ms: u64,
    /// The envelope's `search` field as JSON, validated up front (e.g.
    /// `'{"provider":["exa"]}'`); unset omits the field.
    #[arg(long)]
    pub search_json: Option<String>,
    /// The envelope's `fetch` field as JSON (e.g. `'{"methods":["POST"]}'`);
    /// unset omits the field.
    #[arg(long)]
    pub fetch_json: Option<String>,
    /// Force the envelope's fetch ring off (`fetch: {"off": true}`);
    /// conflicts with --fetch-json.
    #[arg(long, default_value_t = false)]
    pub fetch_off: bool,
    /// The envelope's dynamic prompt level; unset omits the field.
    #[arg(long)]
    pub dynamic_prompt: Option<String>,
    /// Caller-authored inline system message served verbatim (must not be blank).
    #[arg(long)]
    pub system_message: Option<String>,
    /// The envelope's inference policy as JSON (e.g.
    /// `'[{"service":"openrouter","model":"mock/direct"}]'`); unset keeps
    /// --model, and a non-default --model alongside it is refused.
    #[arg(long)]
    pub inference_json: Option<String>,
    /// The envelope's `mcp` field as JSON (e.g. `'{"servers":["reference"]}'`);
    /// unset omits the field.
    #[arg(long)]
    pub mcp_json: Option<String>,
    /// The envelope's `actor` field as JSON; unset omits the field.
    #[arg(long)]
    pub actor_json: Option<String>,
    /// The envelope's prompt selection name; unset omits the selection.
    #[arg(long)]
    pub prompt_name: Option<String>,
    /// The exact label the core prompt serves under (requires --prompt-name).
    #[arg(long)]
    pub prompt_label: Option<String>,
    /// The envelope's `ambient` field as JSON (e.g. `'{"timezone":"Europe/Paris"}'`).
    #[arg(long)]
    pub ambient_json: Option<String>,
    /// The envelope's `generation` field as JSON (e.g. `'{"idleMs":10000}'`).
    #[arg(long)]
    pub generation_json: Option<String>,
    /// Optional working lines for every push (default on; off carries
    /// `reportPlan: false`).
    #[arg(long, env = "REPORT_PLAN", default_value = "on")]
    pub report_plan: String,
    /// Override inline compaction on each push (`on` or `off`; omitted uses
    /// the daemon default).
    #[arg(long)]
    pub inline_compact: Option<String>,
    /// Attach one or more local files to the simulated push (repeatable).
    #[arg(long = "file")]
    pub files: Vec<String>,
    /// On one-shot runs, POST one steering entry this long after the push is
    /// accepted — the caller-steering rehearsal (requires --message and
    /// --steer-text; the session steers with /steer).
    #[arg(long)]
    pub steer_after_ms: Option<u64>,
    /// The steering text POSTed `steer-after-ms` after the accepted push.
    #[arg(long)]
    pub steer_text: Option<String>,
    /// Base URL of the intake door to drive instead of the local loopback
    /// inlet (external-daemon mode; `SIMULATOR_INTAKE_URL`).
    #[arg(long, env = "SIMULATOR_INTAKE_URL")]
    pub intake_url: Option<String>,
    /// One of the door's per-caller key values, sent as the `x-api-key`
    /// header (`SIMULATOR_INTAKE_KEY`).
    #[arg(long, env = "SIMULATOR_INTAKE_KEY", hide_env_values = true)]
    pub intake_key: Option<String>,
    /// Port the loopback outlet endpoint listens on in external-daemon mode.
    #[arg(long, default_value_t = 8099)]
    pub port: u16,
    /// Session only: warn once per still-pending turn after this long — a
    /// retry hint, never an expiry (turns never expire; 0 disables).
    #[arg(long, env = "SIMULATOR_PENDING_WARN_MS", default_value_t = 60_000)]
    pub pending_warn_ms: u64,
}

/// Clap boundary for `--temperature`: a finite number within 0-2.
fn parse_temperature(raw: &str) -> Result<f64, String> {
    let value: f64 = raw
        .parse()
        .map_err(|_| format!("--temperature must be a number, not {raw:?}"))?;
    if !value.is_finite() || !(0.0..=2.0).contains(&value) {
        return Err(format!(
            "--temperature must be finite within 0-2, not {raw:?}"
        ));
    }
    Ok(value)
}

/// Clap boundary for `--max-output-tokens`: an integer of at least 1.
fn parse_max_output_tokens(raw: &str) -> Result<u64, String> {
    let value: u64 = raw
        .parse()
        .map_err(|_| format!("--max-output-tokens must be an integer >= 1, not {raw:?}"))?;
    if value < 1 {
        return Err(format!(
            "--max-output-tokens must be an integer >= 1, not {raw:?}"
        ));
    }
    Ok(value)
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Run(_) => "run",
            Self::Postprocess(_) => "postprocess",
            Self::Simulate(_) => "simulate",
        }
    }
}

pub async fn dispatch(cli: Cli) -> anyhow::Result<()> {
    match cli.command {
        Command::Run(args) => crate::daemon::run(*args).await,
        Command::Simulate(args) => crate::simulate::run(*args).await,
        Command::Postprocess(args) => crate::postprocess::consumer::run(*args).await,
    }
}
