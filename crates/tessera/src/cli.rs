//! Command-line surface: one `tessera` binary, one subcommand per role.

use clap::{Parser, Subcommand};

use crate::config::{HttpArgs, InternalMcpArgs, McpServerArgs, SseGatewayArgs, WorkerArgs};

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
    /// Run the OAuth/OIDC-protected inbound MCP server.
    Mcp(Box<McpServerArgs>),
    /// Run the dedicated HTTP/1.1 + HTTP/2 SSE gateway backed by DynamoDB and HTTP/2 push.
    Sse(Box<SseGatewayArgs>),
    /// Run the OAuth-protected internal MCP Streamable HTTP resource server.
    InternalMcp(Box<InternalMcpArgs>),
    /// Run the SQS drain worker.
    Worker(Box<WorkerArgs>),
}

impl Command {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Http(_) => "http",
            Self::Mcp(_) => "mcp",
            Self::Sse(_) => "sse",
            Self::InternalMcp(_) => "internal-mcp",
            Self::Worker(_) => "worker",
        }
    }
}

pub async fn dispatch(cli: Cli) -> anyhow::Result<()> {
    match cli.command {
        Command::Http(args) => tessera_http::run(*args).await,
        Command::Mcp(args) => tessera_mcp_server::run(*args).await,
        Command::Sse(args) => tessera_sse_gateway::run(*args).await,
        Command::InternalMcp(args) => tessera_internal_mcp::run(*args).await,
        Command::Worker(args) => tessera_worker::run(*args).await,
    }
}
