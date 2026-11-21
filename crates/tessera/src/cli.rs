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
    /// Run the post-processor that compacts stored Agent context.
    Postprocess,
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
    /// Reasoning effort for every simulated push (default high).
    #[arg(long, env = "GENERATION_EFFORT_DEFAULT", default_value = "high")]
    pub effort: crate::generation::Effort,
    /// OpenRouter key; `OPENROUTER_API_KEY` wins over omission.
    #[arg(long, env = "OPENROUTER_API_KEY", hide_env_values = true)]
    pub api_key: Option<String>,
    /// OpenAI-compatible base URL override (`OPENROUTER_BASE_URL`).
    #[arg(long, env = "OPENROUTER_BASE_URL")]
    pub base_url: Option<String>,
    /// Absolute backstop over one simulated generation.
    #[arg(long, env = "GENERATION_TIMEOUT_MS", default_value_t = 60_000)]
    pub timeout_ms: u64,
    /// Abort a silent stream after this silence; only ever tightens the wait.
    #[arg(long, env = "GENERATION_IDLE_TIMEOUT_MS", default_value_t = 35_000)]
    pub idle_ms: u64,
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Run(_) => "run",
            Self::Postprocess => "postprocess",
            Self::Simulate(_) => "simulate",
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CliError {
    #[error("`{0}` is not implemented yet")]
    NotImplemented(&'static str),
}

pub async fn dispatch(cli: Cli) -> anyhow::Result<()> {
    match cli.command {
        Command::Run(args) => crate::daemon::run(*args).await,
        Command::Simulate(args) => crate::simulate::run(*args).await,
        Command::Postprocess => Err(CliError::NotImplemented("postprocess").into()),
    }
}
