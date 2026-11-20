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
    Simulate,
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Run(_) => "run",
            Self::Postprocess => "postprocess",
            Self::Simulate => "simulate",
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
        command @ (Command::Postprocess | Command::Simulate) => {
            Err(CliError::NotImplemented(command.name()).into())
        }
    }
}
