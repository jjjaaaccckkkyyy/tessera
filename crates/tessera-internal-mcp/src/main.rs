//! `tessera-internal-mcp`: standalone OAuth-protected internal MCP Streamable
//! HTTP resource server.

use clap::Parser;
use tessera_internal_mcp::config::InternalMcpArgs;

#[derive(Debug, Parser)]
#[command(
    name = "tessera-internal-mcp",
    version,
    about = "Tessera OAuth-protected internal MCP Streamable HTTP resource server"
)]
struct Cli {
    #[command(flatten)]
    args: InternalMcpArgs,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tessera_observability::load_dotenv()?;
    let cli = Cli::parse();
    tessera_internal_mcp::run(cli.args).await
}
