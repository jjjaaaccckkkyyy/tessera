//! Command-line surface: one `tessera` binary, one subcommand per role.

use clap::{Parser, Subcommand};

use crate::config::{HttpArgs, McpServerArgs, WorkerArgs};

#[derive(Debug, Parser)]
#[command(name = "tessera", version, about = "Tessera agent daemon")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Run the standalone OAuth 2.1 / OIDC identity and authorization server.
    Http(Box<HttpArgs>),
    /// Run the OAuth/OIDC-protected inbound MCP server and SSE gateway.
    Mcp(Box<McpServerArgs>),
    /// Run the SQS drain worker.
    Worker(Box<WorkerArgs>),
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Http(_) => "http",
            Self::Mcp(_) => "mcp",
            Self::Worker(_) => "worker",
        }
    }
}

pub async fn dispatch(cli: Cli) -> anyhow::Result<()> {
    match cli.command {
        Command::Http(args) => tessera_http::run(*args).await,
        Command::Mcp(args) => tessera_mcp_server::run(*args).await,
        Command::Worker(args) => tessera_worker::run(*args).await,
    }
}
