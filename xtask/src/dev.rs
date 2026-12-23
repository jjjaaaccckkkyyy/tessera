use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::env::{
    env_first_or, env_or, http_get_body, parse_http_host_port, set_default, tcp_probe_redis,
};
use crate::signal::{send_sigkill, send_sigterm, stop_requested};

struct ChildGuard {
    children: Vec<(String, Child)>,
}

impl ChildGuard {
    fn new() -> Self {
        Self {
            children: Vec::new(),
        }
    }

    fn push(&mut self, name: impl Into<String>, child: Child) {
        self.children.push((name.into(), child));
    }

    fn stop_all(&mut self) {
        if self.children.is_empty() {
            return;
        }
        println!("[dev-stack] stopping child processes...");
        for (_, child) in &self.children {
            send_sigterm(child.id());
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        for (name, mut child) in self.children.drain(..) {
            loop {
                match child.try_wait() {
                    Ok(Some(_)) => break,
                    Ok(None) if Instant::now() < deadline => {
                        thread::sleep(Duration::from_millis(25));
                    }
                    _ => {
                        send_sigkill(child.id());
                        let _ = child.wait();
                        eprintln!("[dev-stack] force-killed {name}");
                        break;
                    }
                }
            }
        }
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        self.stop_all();
    }
}

pub fn run_dev(root: &Path, mut env_map: BTreeMap<String, String>, no_web: bool) -> Result<()> {
    let skip_web = no_web || env_map.get("DEV_SKIP_WEB").map(String::as_str) == Some("1");
    let http_port = env_first_or(&env_map, &["DEV_HTTP_PORT", "INTAKE_PORT"], "18090");
    let mcp_port = env_first_or(&env_map, &["DEV_MCP_PORT", "MCP_SERVER_PORT"], "18091");
    let worker_health_port = env_first_or(
        &env_map,
        &["DEV_WORKER_HEALTH_PORT", "WORKER_HEALTH_PORT"],
        "18092",
    );
    let web_origin = env_or(&env_map, "DEV_WEB_ORIGIN", "http://localhost:5173");
    let mail_bridge_port = env_or(&env_map, "TESSERA_MAIL_BRIDGE_PORT", "8026");

    set_default(
        &mut env_map,
        "TESSERA_HTTP_URL",
        format!("http://localhost:{http_port}"),
    );
    set_default(
        &mut env_map,
        "TESSERA_MCP_URL",
        format!("http://localhost:{mcp_port}"),
    );

    let auth_config_raw = env_or(
        &env_map,
        "AUTH_CONFIG_FILE",
        &root.join("config/auth.json").to_string_lossy(),
    );
    let auth_config_path = if Path::new(&auth_config_raw).is_absolute() {
        PathBuf::from(auth_config_raw)
    } else {
        root.join(auth_config_raw)
    };
    env_map.insert(
        "AUTH_CONFIG_FILE".to_string(),
        auth_config_path.to_string_lossy().to_string(),
    );

    set_default(&mut env_map, "AWS_REGION", "us-east-1".to_string());
    set_default(&mut env_map, "AWS_ACCESS_KEY_ID", "test".to_string());
    set_default(&mut env_map, "AWS_SECRET_ACCESS_KEY", "test".to_string());
    set_default(
        &mut env_map,
        "RUN_SQS_S3_ENDPOINT_URL",
        "http://127.0.0.1:14566".to_string(),
    );
    let sqs_endpoint = env_or(
        &env_map,
        "RUN_SQS_S3_ENDPOINT_URL",
        "http://127.0.0.1:14566",
    );
    set_default(&mut env_map, "KMS_ENDPOINT_URL", sqs_endpoint.clone());
    set_default(
        &mut env_map,
        "ENVELOPE_QUEUE_URL",
        "http://127.0.0.1:14566/000000000000/tessera-envelopes".to_string(),
    );
    set_default(
        &mut env_map,
        "S3_CLAIM_CHECK_BUCKET",
        "tessera-claim-check".to_string(),
    );
    set_default(
        &mut env_map,
        "REDIS_URI",
        "redis://127.0.0.1:16382/24".to_string(),
    );
    set_default(&mut env_map, "REDIS_KEY_PREFIX", "tessera:".to_string());
    set_default(&mut env_map, "AUTH_TABLE_NAME", "tessera-auth".to_string());
    set_default(&mut env_map, "CONTEXT_TABLE", "tessera-context".to_string());

    set_default(&mut env_map, "PUBLIC_HTTP_ORIGIN", web_origin.clone());
    set_default(&mut env_map, "PUBLIC_RP_ID", "localhost".to_string());
    set_default(
        &mut env_map,
        "OAUTH_ISSUER_URL",
        format!("http://localhost:{http_port}"),
    );
    set_default(
        &mut env_map,
        "OAUTH_AUDIENCE",
        format!("http://localhost:{http_port}"),
    );
    set_default(
        &mut env_map,
        "OAUTH_JWKS_URL",
        format!("http://localhost:{http_port}/.well-known/jwks.json"),
    );
    set_default(
        &mut env_map,
        "MAIL_URL",
        format!("http://127.0.0.1:{mail_bridge_port}/send"),
    );
    set_default(
        &mut env_map,
        "MAIL_TOKEN",
        "local-dev-mail-token-0123456789abcdef".to_string(),
    );
    set_default(
        &mut env_map,
        "COOKIE_SECRET",
        "local-dev-cookie-secret-0123456789abcdef0123456789abcdef".to_string(),
    );
    set_default(
        &mut env_map,
        "KMS_SIGNING_KEY_ID",
        "alias/tessera-auth-signing".to_string(),
    );
    set_default(&mut env_map, "KMS_SIGNING_KID", "local-kms-1".to_string());
    set_default(
        &mut env_map,
        "MCP_PUBLIC_URL",
        format!("http://localhost:{mcp_port}"),
    );
    set_default(
        &mut env_map,
        "MCP_ALLOWED_ORIGINS",
        format!(
            "http://localhost:{http_port},http://localhost:{mcp_port},http://127.0.0.1:{http_port},http://127.0.0.1:{mcp_port},{web_origin},http://127.0.0.1:5173,http://localhost:4173,http://127.0.0.1:4173"
        ),
    );

    let has_explicit_providers = env_map
        .get("INTAKE_ENABLED_PROVIDERS")
        .is_some_and(|v| !v.is_empty())
        && env_map
            .get("GENERATION_INFERENCE_ROUTING")
            .is_some_and(|v| !v.is_empty());
    if has_explicit_providers {
        println!(
            "[dev-stack] provider: from env (INTAKE_ENABLED_PROVIDERS={})",
            env_map["INTAKE_ENABLED_PROVIDERS"]
        );
    } else if env_map
        .get("ISOQUANT_API_KEY")
        .is_some_and(|v| !v.is_empty())
    {
        set_default(
            &mut env_map,
            "INTAKE_ENABLED_PROVIDERS",
            "isoquant".to_string(),
        );
        set_default(
            &mut env_map,
            "GENERATION_INFERENCE_ROUTING",
            r#"[{"service":"isoquant","model":"deepseek-v4.1-flash","effort":"low"}]"#.to_string(),
        );
        println!("[dev-stack] provider: isoquant (model=deepseek-v4.1-flash, effort=low)");
    } else if env_map
        .get("OPENROUTER_API_KEY")
        .is_some_and(|v| !v.is_empty())
    {
        set_default(
            &mut env_map,
            "INTAKE_ENABLED_PROVIDERS",
            "openrouter".to_string(),
        );
        set_default(
            &mut env_map,
            "OPENROUTER_MODEL",
            "deepseek/deepseek-v4.1-flash-1017".to_string(),
        );
        println!(
            "[dev-stack] provider: openrouter (model={})",
            env_map["OPENROUTER_MODEL"]
        );
    } else {
        bail!("[dev-stack] error: neither ISOQUANT_API_KEY nor OPENROUTER_API_KEY is set");
    }

    let (ls_host, ls_port) = parse_http_host_port(&sqs_endpoint)?;
    http_get_body(
        &ls_host,
        ls_port,
        "/_localstack/health",
        Duration::from_secs(2),
    )
    .with_context(|| {
        format!(
            "[dev-stack] LocalStack is not reachable at {sqs_endpoint}; run: docker compose up -d --wait && cargo xtask setup"
        )
    })?;

    let redis_uri = env_map["REDIS_URI"].clone();
    tcp_probe_redis(&redis_uri, Duration::from_secs(2)).with_context(|| {
        format!(
            "[dev-stack] Redis is not reachable at {redis_uri}; run: docker compose up -d --wait && cargo xtask setup"
        )
    })?;

    let tessera_bin = env_map
        .get("TESSERA_BIN")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("target/debug/tessera"));
    if !tessera_bin.is_file() {
        println!("[dev-stack] building tessera binary...");
        let status = Command::new("cargo")
            .current_dir(root)
            .args(["build", "--bin", "tessera"])
            .status()
            .context("failed to build tessera")?;
        if !status.success() {
            bail!("cargo build --bin tessera failed: {status}");
        }
    }

    let mut guard = ChildGuard::new();

    println!("[dev-stack] starting tessera http on :{http_port}");
    let http_child = Command::new(&tessera_bin)
        .current_dir(root)
        .arg("http")
        .envs(&env_map)
        .env("INTAKE_PORT", &http_port)
        .spawn()
        .context("spawn tessera http")?;
    guard.push("tessera http", http_child);

    println!("[dev-stack] starting tessera mcp on :{mcp_port}");
    let mcp_child = Command::new(&tessera_bin)
        .current_dir(root)
        .arg("mcp")
        .envs(&env_map)
        .env("MCP_SERVER_PORT", &mcp_port)
        .spawn()
        .context("spawn tessera mcp")?;
    guard.push("tessera mcp", mcp_child);

    println!("[dev-stack] starting tessera worker (health :{worker_health_port})");
    let worker_child = Command::new(&tessera_bin)
        .current_dir(root)
        .arg("worker")
        .envs(&env_map)
        .env("WORKER_HEALTH_PORT", &worker_health_port)
        .spawn()
        .context("spawn tessera worker")?;
    guard.push("tessera worker", worker_child);

    if !skip_web && root.join("web/package.json").is_file() {
        println!("[dev-stack] starting web/ dev server");
        let web_child = Command::new("npm")
            .current_dir(root.join("web"))
            .args(["run", "dev"])
            .envs(&env_map)
            .spawn()
            .context("spawn npm run dev")?;
        guard.push("web", web_child);
    }

    println!(
        "[dev-stack] stack running (http=:{http_port}, mcp=:{mcp_port}, worker-health=:{worker_health_port}); press Ctrl-C to stop"
    );

    loop {
        if stop_requested() {
            guard.stop_all();
            return Ok(());
        }
        let mut exited: Option<(String, ExitStatus)> = None;
        for (name, child) in &mut guard.children {
            if let Ok(Some(status)) = child.try_wait() {
                exited = Some((name.clone(), status));
                break;
            }
        }
        if let Some((name, status)) = exited {
            eprintln!("[dev-stack] {name} exited early with {status}");
            guard.stop_all();
            return if status.success() {
                Ok(())
            } else {
                bail!("{name} exited with {status}")
            };
        }
        thread::sleep(Duration::from_millis(50));
    }
}
