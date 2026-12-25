mod dev;
mod env;
mod setup;
mod signal;
mod sse_bench;
mod test_it;

use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use anyhow::{Context, bail};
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
    /// Spawn ephemeral Redis, LocalStack & SurrealDB containers and run integration tests.
    TestIt {
        /// Arguments forwarded to cargo nextest / cargo test and test binaries.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Run CI parity checks (fmt, check, clippy -D warnings, and test-it).
    CiCheck {
        /// Arguments forwarded to `cargo xtask test-it`.
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Benchmark concurrent SSE delivery latency, memory, and backend ops.
    SseBench(sse_bench::SseBenchArgs),
}

fn run_cargo_gate(root: &Path, args: &[&str]) -> anyhow::Result<()> {
    let status = Command::new("cargo")
        .current_dir(root)
        .args(args)
        .status()
        .with_context(|| format!("running cargo {}", args.join(" ")))?;
    if !status.success() {
        bail!("cargo {} exited with {status}", args.join(" "));
    }
    Ok(())
}

fn run_ci_check(root: &Path, args: &[String]) -> anyhow::Result<()> {
    run_cargo_gate(root, &["fmt", "--check"])?;
    run_cargo_gate(root, &["check", "--workspace", "--all-targets"])?;
    run_cargo_gate(
        root,
        &[
            "clippy",
            "--workspace",
            "--all-targets",
            "--features",
            "tessera/it-sqs,tessera-internal-mcp/it-surreal",
            "--",
            "-D",
            "warnings",
        ],
    )?;
    test_it::run_test_it(root, std::env::vars().collect(), args)
}

fn resolve_workspace_root(cwd: Option<&Path>, manifest_dir: &Path) -> PathBuf {
    if let Some(dir) = cwd {
        for ancestor in dir.ancestors() {
            if ancestor.join("Cargo.toml").is_file() && ancestor.join("xtask/Cargo.toml").is_file()
            {
                return ancestor.to_path_buf();
            }
        }
    }
    manifest_dir
        .parent()
        .expect("xtask crate sits at <root>/xtask")
        .to_path_buf()
}

fn workspace_root() -> PathBuf {
    let cwd = std::env::current_dir().ok();
    resolve_workspace_root(cwd.as_deref(), Path::new(env!("CARGO_MANIFEST_DIR")))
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
        Cmd::CiCheck { args } => run_ci_check(&root, &args),
        Cmd::SseBench(args) => sse_bench::run_sse_bench(&root, args),
    };

    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e:#}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(label: &str) -> PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock after epoch")
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "tessera-xtask-{label}-{}-{nanos}",
            std::process::id()
        ));
        fs::create_dir_all(&dir).expect("create temp dir");
        dir
    }

    #[test]
    fn resolve_workspace_root_prefers_cwd_workspace_over_manifest_dir() {
        let root = temp_dir("cwd-wins");
        let nested = root.join("crates/tessera");
        fs::create_dir_all(root.join("xtask")).expect("create xtask dir");
        fs::create_dir_all(&nested).expect("create nested dir");
        fs::write(root.join("Cargo.toml"), "[workspace]\n").expect("write root Cargo.toml");
        fs::write(root.join("xtask/Cargo.toml"), "[package]\n").expect("write xtask Cargo.toml");
        let stale_manifest = Path::new("/nonexistent/worktree/xtask");

        assert_eq!(resolve_workspace_root(Some(&root), stale_manifest), root);
        assert_eq!(resolve_workspace_root(Some(&nested), stale_manifest), root);

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn resolve_workspace_root_falls_back_to_manifest_parent() {
        let outside = temp_dir("outside");
        let manifest_dir = Path::new("/fallback/tessera/xtask");
        let expected = PathBuf::from("/fallback/tessera");

        assert_eq!(
            resolve_workspace_root(Some(&outside), manifest_dir),
            expected
        );
        assert_eq!(resolve_workspace_root(None, manifest_dir), expected);

        let _ = fs::remove_dir_all(&outside);
    }
}
