use clap::Parser;

#[tokio::main]
async fn main() -> std::process::ExitCode {
    if let Err(err) = tessera_observability::load_dotenv() {
        eprintln!("tessera: {err:#}");
        return std::process::ExitCode::FAILURE;
    }
    let cli = tessera::cli::Cli::parse();
    match tessera::cli::dispatch(cli).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("tessera: {err:#}");
            std::process::ExitCode::FAILURE
        }
    }
}
