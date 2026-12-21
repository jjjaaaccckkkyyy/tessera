//! `tessera-worker`: standalone SQS drain worker, LLM generation runtime, and
//! SSE streaming outlet publisher (zero Axum, zero OAuth signing keys).

use clap::Parser;
use tessera_worker::config::WorkerArgs;

#[derive(Debug, Parser)]
#[command(
    name = "tessera-worker",
    version,
    about = "Tessera SQS drain worker and LLM generation runtime"
)]
struct Cli {
    #[command(flatten)]
    args: WorkerArgs,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tessera_observability::load_dotenv()?;
    let cli = Cli::parse();
    tessera_worker::run(cli.args).await
}
