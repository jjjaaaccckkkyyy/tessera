use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use crate::env::{command_exists, env_or, http_get_body};
use crate::signal::{send_sigterm, stop_requested};

const REQUIRED_LOCALSTACK_SERVICES: &[&str] = &["sqs", "s3", "dynamodb", "kms"];

#[derive(Deserialize)]
struct LocalStackHealth {
    #[serde(default)]
    services: BTreeMap<String, String>,
}

#[derive(Deserialize)]
struct CargoMessage {
    reason: String,
    profile: Option<CargoProfile>,
    executable: Option<String>,
    target: Option<CargoTarget>,
}

#[derive(Deserialize)]
struct CargoProfile {
    #[serde(default)]
    test: bool,
}

#[derive(Deserialize)]
struct CargoTarget {
    name: Option<String>,
}

struct BinaryResult {
    name: String,
    code: i32,
    elapsed: f64,
    output: String,
}

struct ContainerGuard {
    names: Vec<String>,
}

impl Drop for ContainerGuard {
    fn drop(&mut self) {
        if !self.names.is_empty() {
            let _ = Command::new("docker")
                .args(["rm", "-f"])
                .args(&self.names)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();
        }
    }
}

fn pick_free_port() -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").context("bind free port")?;
    Ok(listener.local_addr()?.port())
}

fn localstack_services_ready(health_json: &str) -> bool {
    let Ok(health) = serde_json::from_str::<LocalStackHealth>(health_json) else {
        return false;
    };
    REQUIRED_LOCALSTACK_SERVICES.iter().all(|svc| {
        health
            .services
            .get(*svc)
            .is_some_and(|state| state == "running" || state == "available")
    })
}

fn split_test_it_args(raw_args: &[String]) -> (Vec<String>, Vec<String>) {
    const VALUE_FLAGS: &[&str] = &[
        "-p",
        "--package",
        "--test",
        "--bin",
        "--example",
        "--manifest-path",
        "--target",
        "--profile",
        "--features",
    ];
    if raw_args.is_empty() {
        return (vec!["--workspace".to_string()], Vec::new());
    }
    let (pre_args, mut bin_args) = match raw_args.iter().position(|a| a == "--") {
        Some(pos) => (&raw_args[..pos], raw_args[pos + 1..].to_vec()),
        None => (raw_args, Vec::new()),
    };
    let mut cargo_args = Vec::new();
    let mut i = 0;
    while i < pre_args.len() {
        let arg = &pre_args[i];
        if VALUE_FLAGS.contains(&arg.as_str()) {
            cargo_args.push(arg.clone());
            if i + 1 < pre_args.len() {
                cargo_args.push(pre_args[i + 1].clone());
                i += 2;
                continue;
            }
        } else if arg.starts_with('-') {
            cargo_args.push(arg.clone());
        } else {
            bin_args.push(arg.clone());
        }
        i += 1;
    }
    (cargo_args, bin_args)
}

pub fn run_test_it(
    root: &Path,
    mut env_map: BTreeMap<String, String>,
    raw_args: &[String],
) -> Result<()> {
    let redis_port = pick_free_port()?;
    let mut localstack_port = pick_free_port()?;
    while localstack_port == redis_port {
        localstack_port = pick_free_port()?;
    }
    let mut surreal_port = pick_free_port()?;
    while surreal_port == redis_port || surreal_port == localstack_port {
        surreal_port = pick_free_port()?;
    }

    let pid = std::process::id();
    let redis_name = format!("tessera-it-redis-{pid}");
    let ls_name = format!("tessera-it-localstack-{pid}");
    let surreal_name = format!("tessera-it-surrealdb-{pid}");
    let _guard = ContainerGuard {
        names: vec![redis_name.clone(), ls_name.clone(), surreal_name.clone()],
    };

    let status = Command::new("docker")
        .args([
            "run",
            "-d",
            "--name",
            &redis_name,
            "-p",
            &format!("127.0.0.1:{redis_port}:6379"),
            "redis:7-alpine",
            "redis-server",
            "--databases",
            "32",
        ])
        .stdout(Stdio::null())
        .status()
        .context("failed to start redis container")?;
    if !status.success() {
        bail!("docker run redis failed: {status}");
    }

    let services_env = format!("SERVICES={}", REQUIRED_LOCALSTACK_SERVICES.join(","));
    let status = Command::new("docker")
        .args([
            "run",
            "-d",
            "--name",
            &ls_name,
            "-p",
            &format!("127.0.0.1:{localstack_port}:4566"),
            "-e",
            &services_env,
            "localstack/localstack:4.14.0",
        ])
        .stdout(Stdio::null())
        .status()
        .context("failed to start localstack container")?;
    if !status.success() {
        bail!("docker run localstack failed: {status}");
    }

    let status = Command::new("docker")
        .args([
            "run",
            "-d",
            "--name",
            &surreal_name,
            "-p",
            &format!("127.0.0.1:{surreal_port}:8000"),
            "surrealdb/surrealdb:v4.1.5",
            "start",
            "--user",
            "root",
            "--pass",
            "root",
            "memory",
        ])
        .stdout(Stdio::null())
        .status()
        .context("failed to start surrealdb container")?;
    if !status.success() {
        bail!("docker run surrealdb failed: {status}");
    }

    let deadline = Instant::now() + Duration::from_secs(60);
    let mut redis_ready = false;
    let mut ls_ready = false;
    let mut surreal_ready = false;

    while Instant::now() < deadline {
        if stop_requested() {
            bail!("interrupted while waiting for ephemeral services");
        }
        if !redis_ready
            && let Ok(out) = Command::new("docker")
                .args(["exec", &redis_name, "redis-cli", "-n", "25", "PING"])
                .stderr(Stdio::null())
                .output()
            && out.status.success()
            && String::from_utf8_lossy(&out.stdout).trim() == "PONG"
        {
            redis_ready = true;
        }
        if !ls_ready
            && let Ok(body) = http_get_body(
                "127.0.0.1",
                localstack_port,
                "/_localstack/health",
                Duration::from_secs(2),
            )
            && localstack_services_ready(&body)
        {
            ls_ready = true;
        }
        if !surreal_ready
            && http_get_body("127.0.0.1", surreal_port, "/health", Duration::from_secs(2)).is_ok()
        {
            surreal_ready = true;
        }
        if redis_ready && ls_ready && surreal_ready {
            break;
        }
        for _ in 0..10 {
            if stop_requested() {
                bail!("interrupted while waiting for ephemeral services");
            }
            thread::sleep(Duration::from_millis(100));
        }
    }

    if !redis_ready || !ls_ready || !surreal_ready {
        bail!(
            "timed out waiting for ephemeral services (redis={redis_ready}, localstack={ls_ready}, surreal={surreal_ready})"
        );
    }

    env_map.insert(
        "TEST_REDIS_URL".to_string(),
        format!("redis://127.0.0.1:{redis_port}/25"),
    );
    env_map.insert(
        "TEST_SQS_ENDPOINT_URL".to_string(),
        format!("http://127.0.0.1:{localstack_port}"),
    );
    env_map.insert(
        "TEST_DYNAMODB_ENDPOINT_URL".to_string(),
        format!("http://127.0.0.1:{localstack_port}"),
    );
    env_map.insert(
        "TEST_SURREALDB_URL".to_string(),
        format!("ws://127.0.0.1:{surreal_port}"),
    );

    if command_exists("cargo-nextest") {
        let mut cmd = Command::new("cargo");
        cmd.current_dir(root)
            .args([
                "nextest",
                "run",
                "--features",
                "tessera/it-sqs,tessera-internal-mcp/it-surreal",
            ])
            .envs(&env_map);
        if raw_args.is_empty() {
            cmd.arg("--workspace");
        } else {
            cmd.args(raw_args);
        }
        let mut child = cmd.spawn().context("spawn cargo nextest")?;
        loop {
            if stop_requested() {
                send_sigterm(child.id());
                let _ = child.wait();
                bail!("interrupted during cargo nextest");
            }
            if let Some(st) = child.try_wait().context("wait cargo nextest")? {
                return if st.success() {
                    Ok(())
                } else {
                    bail!("cargo nextest failed: {st}")
                };
            }
            thread::sleep(Duration::from_millis(50));
        }
    }

    let (cargo_args, bin_args) = split_test_it_args(raw_args);
    let mut cmd = Command::new("cargo");
    cmd.current_dir(root)
        .args([
            "test",
            "--no-run",
            "--message-format=json",
            "--features",
            "tessera/it-sqs,tessera-internal-mcp/it-surreal",
        ])
        .args(&cargo_args)
        .envs(&env_map)
        .stdout(Stdio::piped());
    let mut child = cmd.spawn().context("spawn cargo test")?;
    let stdout = child.stdout.take().context("missing cargo test stdout")?;

    let mut targets: Vec<(String, String)> = Vec::new();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    for line in BufReader::new(stdout).lines() {
        if stop_requested() {
            send_sigterm(child.id());
            let _ = child.wait();
            bail!("interrupted during test build");
        }
        let line = line.context("read cargo json")?;
        let Ok(msg) = serde_json::from_str::<CargoMessage>(&line) else {
            continue;
        };
        if msg.reason != "compiler-artifact" {
            continue;
        }
        let is_test = msg.profile.as_ref().is_some_and(|p| p.test);
        let Some(exe) = msg.executable else {
            continue;
        };
        if !is_test || !seen.insert(exe.clone()) {
            continue;
        }
        let name = msg.target.and_then(|t| t.name).unwrap_or_else(|| {
            Path::new(&exe)
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_else(|| exe.clone())
        });
        targets.push((name, exe));
    }
    let build_status = child.wait().context("wait cargo test")?;
    if !build_status.success() {
        bail!("cargo test --no-run failed: {build_status}");
    }
    if targets.is_empty() {
        bail!("No test binaries produced.");
    }

    let jobs: usize = env_or(&env_map, "TEST_JOBS", "8")
        .parse()
        .context("invalid TEST_JOBS")?;
    if jobs < 1 {
        bail!("TEST_JOBS must be >= 1, got {jobs}");
    }
    let workers = jobs.min(targets.len());
    let next_idx = Arc::new(AtomicUsize::new(0));
    let targets = Arc::new(targets);
    let results: Arc<Mutex<Vec<Option<BinaryResult>>>> = Arc::new(Mutex::new(
        std::iter::repeat_with(|| None)
            .take(targets.len())
            .collect(),
    ));
    let env_arc = Arc::new(env_map);
    let bin_args = Arc::new(bin_args);
    let phase_start = Instant::now();

    let mut handles = Vec::new();
    for _ in 0..workers {
        let next_idx = Arc::clone(&next_idx);
        let targets = Arc::clone(&targets);
        let results = Arc::clone(&results);
        let env_arc = Arc::clone(&env_arc);
        let bin_args = Arc::clone(&bin_args);
        handles.push(thread::spawn(move || {
            loop {
                if stop_requested() {
                    break;
                }
                let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                if idx >= targets.len() {
                    break;
                }
                let (ref name, ref exe) = targets[idx];
                let started = Instant::now();
                let res = Command::new(exe)
                    .args(bin_args.iter())
                    .envs(env_arc.iter())
                    .output();
                let elapsed = started.elapsed().as_secs_f64();
                let (code, combined) = match res {
                    Ok(out) => {
                        let mut text = String::from_utf8_lossy(&out.stdout).to_string();
                        text.push_str(&String::from_utf8_lossy(&out.stderr));
                        (out.status.code().unwrap_or(-1), text)
                    }
                    Err(e) => (-1, format!("failed to run {exe}: {e}\n")),
                };
                results.lock().unwrap()[idx] = Some(BinaryResult {
                    name: name.clone(),
                    code,
                    elapsed,
                    output: combined,
                });
            }
        }));
    }
    for h in handles {
        let _ = h.join();
    }

    if stop_requested() {
        bail!("interrupted during test execution");
    }

    let phase_elapsed = phase_start.elapsed().as_secs_f64();
    let mut failed = 0usize;
    let guard = results.lock().unwrap();
    for res in guard.iter().flatten() {
        let label = if res.code == 0 {
            "PASS".to_string()
        } else {
            failed += 1;
            format!("FAIL (exit {})", res.code)
        };
        println!("=== {label} [{:6.2}s] {} ===", res.elapsed, res.name);
        if !res.output.is_empty() {
            print!("{}", res.output);
            if !res.output.ends_with('\n') {
                println!();
            }
        }
    }
    let total = targets.len();
    println!(
        "Parallel summary [{phase_elapsed:.2}s] {total} binaries (jobs={workers}): {} passed, {failed} failed",
        total - failed
    );
    if failed > 0 {
        bail!("{failed} test binary/binaries failed");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|v| (*v).to_string()).collect()
    }

    #[test]
    fn split_test_it_args_routes_cargo_and_binary_args() {
        assert_eq!(split_test_it_args(&[]), (s(&["--workspace"]), s(&[])));
        assert_eq!(
            split_test_it_args(&s(&["-p", "tessera", "--test", "rig_isolation", "scanner"])),
            (
                s(&["-p", "tessera", "--test", "rig_isolation"]),
                s(&["scanner"])
            )
        );
        assert_eq!(
            split_test_it_args(&s(&["-p", "tessera", "--", "--nocapture", "foo"])),
            (s(&["-p", "tessera"]), s(&["--nocapture", "foo"]))
        );
    }

    #[test]
    fn localstack_services_ready_requires_sqs_s3_dynamodb_and_kms() {
        let ok = r#"{"services":{"sqs":"running","s3":"running","dynamodb":"available","kms":"running"}}"#;
        assert!(localstack_services_ready(ok));

        let missing_kms = r#"{"services":{"sqs":"running","s3":"running","dynamodb":"running"}}"#;
        assert!(!localstack_services_ready(missing_kms));

        let disabled_kms = r#"{"services":{"sqs":"running","s3":"running","dynamodb":"running","kms":"disabled"}}"#;
        assert!(!localstack_services_ready(disabled_kms));

        assert!(!localstack_services_ready("not json"));
    }
}
