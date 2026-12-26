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
    let sse_port = env_first_or(&env_map, &["DEV_SSE_PORT", "SSE_GATEWAY_PORT"], "18094");
    let sse_live_push_port = env_first_or(&env_map, &["DEV_SSE_LIVE_PUSH_PORT"], "18095");
    let mcp_live_push_port = env_first_or(&env_map, &["DEV_MCP_LIVE_PUSH_PORT"], "18096");
    let internal_mcp_port = env_first_or(
        &env_map,
        &["DEV_INTERNAL_MCP_PORT", "INTERNAL_MCP_PORT"],
        "18093",
    );
    let worker_health_port = env_first_or(
        &env_map,
        &["DEV_WORKER_HEALTH_PORT", "WORKER_HEALTH_PORT"],
        "18092",
    );
    let web_origin = env_or(&env_map, "DEV_WEB_ORIGIN", "http://localhost:5173");
    let mail_bridge_port = env_or(&env_map, "TESSERA_MAIL_BRIDGE_PORT", "8026");
    let surrealdb_port = env_first_or(&env_map, &["TESSERA_SURREALDB_PORT"], "18000");

    set_default(
        &mut env_map,
        "TESSERA_HTTP_URL",
        format!("http://127.0.0.1:{http_port}"),
    );
    set_default(
        &mut env_map,
        "TESSERA_MCP_URL",
        format!("http://127.0.0.1:{mcp_port}"),
    );
    set_default(
        &mut env_map,
        "TESSERA_SSE_URL",
        format!("http://127.0.0.1:{sse_port}"),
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
    set_default(
        &mut env_map,
        "SURREALDB_URL",
        format!("ws://127.0.0.1:{surrealdb_port}"),
    );
    set_default(&mut env_map, "SURREALDB_NS", "tessera".to_string());
    set_default(&mut env_map, "SURREALDB_DB", "memory".to_string());
    set_default(&mut env_map, "SURREALDB_USER", "root".to_string());
    set_default(&mut env_map, "SURREALDB_PASS", "root".to_string());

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
        "SSE_PUBLIC_URL",
        format!("http://localhost:{sse_port}"),
    );
    set_default(
        &mut env_map,
        "INTERNAL_MCP_PUBLIC_URL",
        format!("http://127.0.0.1:{internal_mcp_port}"),
    );
    let oauth_issuer_url = env_map["OAUTH_ISSUER_URL"].clone();
    let internal_mcp_public_url = env_map["INTERNAL_MCP_PUBLIC_URL"]
        .trim_end_matches('/')
        .to_owned();
    let internal_mcp_resource_url = format!("{internal_mcp_public_url}/mcp");
    let worker_private_key_pem =
        resolve_dev_delegation_keys(&mut env_map, &internal_mcp_resource_url)?;
    set_default(
        &mut env_map,
        "MCP_TRUSTED_HOSTS",
        "127.0.0.1,localhost".to_string(),
    );
    set_default(
        &mut env_map,
        "MCP_TOOL_CATALOG_CACHE_ENABLED",
        "off".to_string(),
    );
    set_default(
        &mut env_map,
        "MCP_SERVER_REGISTRY_JSON",
        format!(
            r#"[{{"id":"internal","url":"{internal_mcp_resource_url}","protocolVersion":"2026-07-28","auth":{{"method":"private-key-jwt","clientId":"tessera-worker","keyEnv":"INTERNAL_MCP_CLIENT_KEY_PEM","expectedIssuer":"{oauth_issuer_url}","scope":"internal:tools","delegateSubject":true}}}}]"#
        ),
    );
    set_default(
        &mut env_map,
        "MCP_ALLOWED_ORIGINS",
        format!(
            "http://localhost:{http_port},http://localhost:{mcp_port},http://127.0.0.1:{http_port},http://127.0.0.1:{mcp_port},{web_origin},http://127.0.0.1:5173,http://localhost:4173,http://127.0.0.1:4173"
        ),
    );
    set_default(
        &mut env_map,
        "SSE_ALLOWED_ORIGINS",
        format!(
            "http://localhost:{http_port},http://localhost:{mcp_port},http://localhost:{sse_port},http://127.0.0.1:{http_port},http://127.0.0.1:{mcp_port},http://127.0.0.1:{sse_port},{web_origin},http://127.0.0.1:5173,http://localhost:4173,http://127.0.0.1:4173"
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

    let surreal_url = env_map["SURREALDB_URL"].clone();
    if let Some((surreal_host, surreal_port)) = parse_ws_host_port(&surreal_url)? {
        http_get_body(
            &surreal_host,
            surreal_port,
            "/health",
            Duration::from_secs(2),
        )
        .with_context(|| {
            format!(
                "[dev-stack] SurrealDB is not reachable at {surreal_url}; run: docker compose up -d --wait && cargo xtask setup"
            )
        })?;
    }

    let tessera_bin = match env_map
        .get("TESSERA_BIN")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
    {
        Some(path) => path,
        None => {
            println!("[dev-stack] building tessera binary...");
            let status = Command::new("cargo")
                .current_dir(root)
                .args(["build", "--bin", "tessera"])
                .status()
                .context("failed to build tessera")?;
            if !status.success() {
                bail!("cargo build --bin tessera failed: {status}");
            }
            root.join("target/debug/tessera")
        }
    };

    let http_port_num: u16 = http_port
        .parse()
        .with_context(|| format!("invalid HTTP port: {http_port}"))?;
    let mcp_port_num: u16 = mcp_port
        .parse()
        .with_context(|| format!("invalid MCP port: {mcp_port}"))?;
    let sse_port_num: u16 = sse_port
        .parse()
        .with_context(|| format!("invalid SSE port: {sse_port}"))?;
    let internal_mcp_port_num: u16 = internal_mcp_port
        .parse()
        .with_context(|| format!("invalid internal MCP port: {internal_mcp_port}"))?;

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
    wait_for_service_health(
        "tessera http",
        http_port_num,
        &mut guard,
        Duration::from_secs(15),
    )?;

    println!("[dev-stack] starting tessera mcp on :{mcp_port} (push :{mcp_live_push_port})");
    let mcp_child = Command::new(&tessera_bin)
        .current_dir(root)
        .arg("mcp")
        .envs(&env_map)
        .env("MCP_SERVER_PORT", &mcp_port)
        .env("LIVE_PUSH_PORT", &mcp_live_push_port)
        .spawn()
        .context("spawn tessera mcp")?;
    guard.push("tessera mcp", mcp_child);
    wait_for_service_health(
        "tessera mcp",
        mcp_port_num,
        &mut guard,
        Duration::from_secs(15),
    )?;

    println!("[dev-stack] starting tessera sse on :{sse_port} (push :{sse_live_push_port})");
    let sse_child = Command::new(&tessera_bin)
        .current_dir(root)
        .arg("sse")
        .envs(&env_map)
        .env("SSE_GATEWAY_PORT", &sse_port)
        .env("LIVE_PUSH_PORT", &sse_live_push_port)
        .spawn()
        .context("spawn tessera sse")?;
    guard.push("tessera sse", sse_child);
    wait_for_service_health(
        "tessera sse",
        sse_port_num,
        &mut guard,
        Duration::from_secs(15),
    )?;

    println!("[dev-stack] starting tessera internal-mcp on :{internal_mcp_port}");
    let internal_mcp_child = Command::new(&tessera_bin)
        .current_dir(root)
        .arg("internal-mcp")
        .envs(&env_map)
        .env("INTERNAL_MCP_PORT", &internal_mcp_port)
        .spawn()
        .context("spawn tessera internal-mcp")?;
    guard.push("tessera internal-mcp", internal_mcp_child);
    wait_for_service_health(
        "tessera internal-mcp",
        internal_mcp_port_num,
        &mut guard,
        Duration::from_secs(15),
    )?;

    println!("[dev-stack] starting tessera worker (health :{worker_health_port})");
    let mut worker_cmd = Command::new(&tessera_bin);
    worker_cmd
        .current_dir(root)
        .arg("worker")
        .envs(&env_map)
        .env("WORKER_HEALTH_PORT", &worker_health_port);
    if let Some(priv_pem) = &worker_private_key_pem {
        worker_cmd.env("INTERNAL_MCP_CLIENT_KEY_PEM", priv_pem);
    }
    let worker_child = worker_cmd.spawn().context("spawn tessera worker")?;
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
        "[dev-stack] stack running (http=:{http_port}, mcp=:{mcp_port}, sse=:{sse_port}, internal-mcp=:{internal_mcp_port}, worker-health=:{worker_health_port}); press Ctrl-C to stop"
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

fn resolve_dev_delegation_keys(
    env_map: &mut BTreeMap<String, String>,
    resource_url: &str,
) -> Result<Option<String>> {
    use ed25519_dalek::pkcs8::spki::der::pem::LineEnding;
    use ed25519_dalek::pkcs8::{
        DecodePrivateKey as _, EncodePrivateKey as _, EncodePublicKey as _,
    };

    let existing_priv = env_map
        .remove("INTERNAL_MCP_CLIENT_KEY_PEM")
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let has_pub = env_map
        .get("INTERNAL_MCP_CLIENT_PUBLIC_KEY_PEM")
        .is_some_and(|s| !s.trim().is_empty());

    let worker_priv = match (existing_priv, has_pub) {
        (Some(priv_pem), true) => Some(priv_pem),
        (Some(priv_pem), false) => {
            let sk = ed25519_dalek::SigningKey::from_pkcs8_pem(&priv_pem)
                .context("parse INTERNAL_MCP_CLIENT_KEY_PEM as PKCS#8 Ed25519 private key")?;
            let pub_pem = sk
                .verifying_key()
                .to_public_key_pem(LineEnding::LF)
                .context("encode INTERNAL_MCP_CLIENT_PUBLIC_KEY_PEM")?;
            env_map.insert("INTERNAL_MCP_CLIENT_PUBLIC_KEY_PEM".to_string(), pub_pem);
            Some(priv_pem)
        }
        (None, true) => None,
        (None, false) => {
            let mut seed = [0u8; 32];
            getrandom::fill(&mut seed).map_err(|e| anyhow::anyhow!("csprng failure: {e}"))?;
            let sk = ed25519_dalek::SigningKey::from_bytes(&seed);
            let priv_pem = sk
                .to_pkcs8_pem(LineEnding::LF)
                .context("encode ephemeral Ed25519 private key")?
                .to_string();
            let pub_pem = sk
                .verifying_key()
                .to_public_key_pem(LineEnding::LF)
                .context("encode ephemeral Ed25519 public key")?;
            env_map.insert("INTERNAL_MCP_CLIENT_PUBLIC_KEY_PEM".to_string(), pub_pem);
            println!("[dev-stack] generated ephemeral Ed25519 keypair for tessera-worker");
            Some(priv_pem)
        }
    };

    if env_map
        .get("INTERNAL_MCP_CLIENT_PUBLIC_KEY_PEM")
        .is_some_and(|s| !s.trim().is_empty())
    {
        set_default(
            env_map,
            "INTERNAL_MCP_ALLOWED_RESOURCES",
            resource_url.to_string(),
        );
    }

    Ok(worker_priv)
}

fn parse_ws_host_port(url: &str) -> Result<Option<(String, u16)>> {
    let (is_tls, stripped) = if let Some(rest) = url.strip_prefix("ws://") {
        (false, rest)
    } else if let Some(rest) = url.strip_prefix("wss://") {
        (true, rest)
    } else {
        bail!("only ws:// or wss:// URLs supported for SURREALDB_URL");
    };
    let authority = stripped.split(['/', '?', '#']).next().unwrap_or(stripped);
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, hp)| hp)
        .unwrap_or(authority);
    let default_port = if is_tls { 443 } else { 80 };
    let (host, port) = if let Some((h, port_s)) = host_port.rsplit_once(':') {
        let port = port_s
            .parse::<u16>()
            .context("invalid port in SURREALDB_URL")?;
        (h, port)
    } else {
        (host_port, default_port)
    };
    if host.is_empty() {
        bail!("missing host in SURREALDB_URL");
    }
    if is_tls {
        Ok(None)
    } else {
        Ok(Some((host.to_string(), port)))
    }
}

fn wait_for_service_health(
    name: &str,
    port: u16,
    guard: &mut ChildGuard,
    timeout: Duration,
) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        if stop_requested() {
            bail!("[dev-stack] interrupted while waiting for {name}");
        }
        for (child_name, child) in &mut guard.children {
            if let Ok(Some(status)) = child.try_wait() {
                bail!(
                    "[dev-stack] {child_name} exited early with {status} while waiting for {name}"
                );
            }
        }
        if http_get_body("127.0.0.1", port, "/healthz", Duration::from_millis(500)).is_ok() {
            return Ok(());
        }
        let now = Instant::now();
        if now >= deadline {
            bail!(
                "[dev-stack] {name} did not become healthy on 127.0.0.1:{port}/healthz within {}s",
                timeout.as_secs()
            );
        }
        thread::sleep((deadline - now).min(Duration::from_millis(100)));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    #[test]
    fn wait_for_service_health_waits_until_listener_serves_ok() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().expect("local addr").port();

        let server = thread::spawn(move || {
            for response in [
                "HTTP/1.0 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n",
                "HTTP/1.0 200 OK\r\nContent-Length: 15\r\n\r\n{\"status\":\"ok\"}",
            ] {
                let (mut stream, _) = listener.accept().expect("accept");
                let mut buf = [0u8; 512];
                let _ = stream.read(&mut buf);
                stream
                    .write_all(response.as_bytes())
                    .expect("write response");
                let _ = stream.flush();
            }
        });

        let mut guard = ChildGuard::new();
        let result = wait_for_service_health("test-svc", port, &mut guard, Duration::from_secs(5));
        assert!(result.is_ok(), "expected Ok, got: {result:?}");
        server.join().expect("server thread");
    }

    #[cfg(unix)]
    #[test]
    fn wait_for_service_health_fails_fast_when_child_exits_early() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().expect("local addr").port();
        drop(listener);

        let child = Command::new("sh")
            .args(["-c", "exit 1"])
            .spawn()
            .expect("spawn exiting child");
        let mut guard = ChildGuard::new();
        guard.push("exiting-child", child);

        let started = Instant::now();
        let err = wait_for_service_health("test-svc", port, &mut guard, Duration::from_secs(5))
            .expect_err("expected early exit error");
        let elapsed = started.elapsed();

        assert!(
            err.to_string().contains("exited early"),
            "unexpected error: {err}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "expected fast failure, took {elapsed:?}"
        );
    }

    #[test]
    fn parse_ws_host_port_handles_ws_wss_and_invalid_urls() {
        assert_eq!(
            parse_ws_host_port("ws://127.0.0.1:18000").unwrap(),
            Some(("127.0.0.1".to_string(), 18000))
        );
        assert_eq!(
            parse_ws_host_port("ws://localhost/rpc?foo=1").unwrap(),
            Some(("localhost".to_string(), 80))
        );
        assert_eq!(
            parse_ws_host_port("ws://user:pass@127.0.0.1:18000/rpc").unwrap(),
            Some(("127.0.0.1".to_string(), 18000))
        );
        assert_eq!(
            parse_ws_host_port("wss://cloud.surrealdb.example/rpc").unwrap(),
            None
        );
        assert!(parse_ws_host_port("http://127.0.0.1:18000").is_err());
        assert!(parse_ws_host_port("ws://127.0.0.1:notaport").is_err());
        assert!(parse_ws_host_port("wss://cloud.example:notaport").is_err());
        assert!(parse_ws_host_port("ws:///rpc").is_err());
    }
}
