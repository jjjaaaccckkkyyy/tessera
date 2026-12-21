//! `tessera-mcp-server`: standalone OAuth-protected inbound MCP Streamable HTTP
//! server and agent SSE gateway.

use clap::Parser;
use tessera_mcp_server::config::McpServerArgs;

#[derive(Debug, Parser)]
#[command(
    name = "tessera-mcp-server",
    version,
    about = "Tessera OAuth-protected MCP Streamable HTTP server and agent SSE gateway"
)]
struct Cli {
    #[command(flatten)]
    args: McpServerArgs,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tessera_observability::load_dotenv()?;
    let cli = Cli::parse();
    tessera_mcp_server::run(cli.args).await
}
