mod dev;
mod env;
mod setup;
mod signal;
mod test_it;

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "cargo xtask", about = "Local workspace tasks for Tessera")]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Configure git hooks and apply the OpenTofu stack to LocalStack.
    Setup,
    /// Apply infra/opentofu to LocalStack (uses local tofu or Docker fallback).
    SetupLocalstack,
    /// Start tessera http, mcp, worker (and optionally web/).
    Dev {
        /// Skip starting the web/ Vite dev server.
        #[arg(long)]
        no_web: bool,
    },
    /// Spawn ephemeral Redis & LocalStack containers and run integration tests.
    TestIt {
        /// Arguments forwarded to cargo nextest / cargo test and test binaries.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
}

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("xtask crate sits at <root>/xtask")
        .to_path_buf()
}

fn main() -> ExitCode {
    signal::install_handlers();
    let cli = Cli::parse();
    let root = workspace_root();

    let result = match cli.command {
        Cmd::Setup => setup::run_setup(&root, &env::load_env(&root)),
        Cmd::SetupLocalstack => setup::run_setup_localstack(&root, &env::load_env(&root)),
        Cmd::Dev { no_web } => dev::run_dev(&root, env::load_env(&root), no_web),
        // Do not load `.env` for test-it: dev settings (KMS alias, origins, RUST_LOG)
        // must not leak into hermetic or integration tests.
        Cmd::TestIt { args } => test_it::run_test_it(&root, std::env::vars().collect(), &args),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e:#}");
            ExitCode::FAILURE
        }
    }
}
