//! Command-line surface: one `tessera` binary, one subcommand per role.

use clap::{Parser, Subcommand};

use crate::config::RunArgs;
pub use tessera_sim::args::SimulateArgs;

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
    /// Drive a local generation through the real intake with a loopback outlet.
    Simulate(Box<SimulateArgs>),
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Run(_) => "run",
            Self::Simulate(_) => "simulate",
        }
    }
}

pub async fn dispatch(cli: Cli) -> anyhow::Result<()> {
    match cli.command {
        Command::Run(args) => crate::daemon::run(*args).await,
        Command::Simulate(args) => crate::simulate::run(*args).await,
    }
}
