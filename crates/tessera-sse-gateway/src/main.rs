use std::process::ExitCode;

use clap::Parser;
use tessera_sse_gateway::{SseGatewayArgs, run};

#[derive(Debug, Parser)]
#[command(
    name = "tessera-sse-gateway",
    version,
    about = "Dedicated HTTP/1.1 + HTTP/2 SSE gateway backed by DynamoDB and HTTP/2 push"
)]
struct Cli {
    #[command(flatten)]
    args: SseGatewayArgs,
}

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(error) = tessera_observability::load_dotenv() {
        eprintln!("tessera-sse-gateway: {error:#}");
        return ExitCode::FAILURE;
    }
    let cli = Cli::parse();
    match run(cli.args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("tessera-sse-gateway: {error:#}");
            ExitCode::FAILURE
        }
    }
}
