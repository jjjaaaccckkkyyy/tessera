//! `tessera-http`: standalone OAuth 2.1 / OIDC identity and authorization server
//! plus `/healthz` and `/readyz`.

use clap::Parser;
use tessera_http::config::HttpArgs;

#[derive(Debug, Parser)]
#[command(
    name = "tessera-http",
    version,
    about = "Tessera OAuth 2.1 / OIDC identity and authorization server"
)]
struct Cli {
    #[command(flatten)]
    args: HttpArgs,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tessera_observability::load_dotenv()?;
    let cli = Cli::parse();
    tessera_http::run(cli.args).await
}
