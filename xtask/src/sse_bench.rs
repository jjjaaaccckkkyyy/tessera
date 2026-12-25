//! Dedicated SSE gateway (`tessera sse`) load benchmark over DynamoDB replay
//! and Direct Rust HTTP/2 push.

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, bail};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ScalarAttributeType, TableStatus,
};
use axum::Router;
use axum::http::header;
use axum::response::IntoResponse;
use axum::routing::get;
use clap::Args;
use futures::StreamExt;
use serde_json::json;
use tessera_auth::{test_auth, test_id_token, test_token};
use tessera_transport::{AllowedPushHosts, Http2BusConfig, Streams};
use tokio::sync::Notify;

const BENCH_SCOPES: &str = "openid outlets:read outlets:write prompts:write";
const BENCH_CLIENT_ID: &str = "sse-bench-client";
const DEV_PUSH_SECRET: &str = "tessera-dev-live-push-secret";

#[derive(Debug, Args)]
pub struct SseBenchArgs {
    /// Number of concurrent SSE client connections to open.
    #[arg(long, default_value_t = 2000)]
    pub connections: usize,
    /// Number of concurrent generations publishing deltas and a terminal reply.
    #[arg(long, default_value_t = 100)]
    pub generations: usize,
    /// Number of delta chunks emitted per generation.
    #[arg(long, default_value_t = 25)]
    pub deltas_per_gen: usize,
    /// Interval between consecutive deltas within one generation (ms).
    #[arg(long, default_value_t = 40)]
    pub delta_interval_ms: u64,
    /// DynamoDB endpoint override (LocalStack).
    #[arg(long, default_value = "http://127.0.0.1:14566")]
    pub dynamodb_endpoint: String,
    /// Temporary DynamoDB table prefix.
    #[arg(long, default_value = "bench-sse-")]
    pub table_prefix: String,
    /// Logical key prefix used for benchmark keys (cleaned up on exit).
    #[arg(long, default_value = "bench-sse:")]
    pub key_prefix: String,
    /// Path to prebuilt `tessera` binary (defaults to `target/debug/tessera`).
    #[arg(long)]
    pub tessera_bin: Option<PathBuf>,
}

struct ChildDrop(Child);

impl Drop for ChildDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> Result<u16> {
    let listener = TcpListener::bind("127.0.0.1:0").context("binding ephemeral port")?;
    Ok(listener.local_addr()?.port())
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_nanos() as u64
}

fn sample_rss_kib(pid: u32) -> Option<u64> {
    let out = Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse::<u64>()
        .ok()
}

fn percentile_ms(sorted_ns: &[u64], pct: f64) -> f64 {
    if sorted_ns.is_empty() {
        return 0.0;
    }
    let idx = ((sorted_ns.len() as f64 - 1.0) * pct).round() as usize;
    sorted_ns[idx] as f64 / 1_000_000.0
}

async fn wait_ready(client: &reqwest::Client, url: &str, timeout: Duration) -> Result<()> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(resp) = client.get(url).send().await
            && resp.status().is_success()
        {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    bail!("timed out waiting for {url}");
}

fn extract_ts_ns(data: &str) -> Option<u64> {
    let parsed: serde_json::Value = serde_json::from_str(data).ok()?;
    let text = parsed.get("text")?.as_str()?;
    let ts_str = text.split('|').next()?;
    ts_str.parse::<u64>().ok()
}

pub fn run_sse_bench(root: &Path, args: SseBenchArgs) -> Result<()> {
    if args.connections == 0 {
        bail!("--connections must be >= 1");
    }
    if args.generations > args.connections {
        bail!("--generations must be <= --connections");
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("building tokio runtime")?;
    rt.block_on(run_async(root, args))
}

async fn run_async(root: &Path, args: SseBenchArgs) -> Result<()> {
    let bin = args
        .tessera_bin
        .clone()
        .unwrap_or_else(|| root.join("target/debug/tessera"));
    if !bin.is_file() {
        bail!(
            "tessera binary not found at {}; build it first with `cargo build -p tessera`",
            bin.display()
        );
    }

    let auth = test_auth();
    let jwks_json = auth.jwks_json().to_string();
    let issuer = auth.issuer().to_owned();
    let audience = auth.audience().to_owned();

    let jwks_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .context("binding JWKS listener")?;
    let jwks_port = jwks_listener.local_addr()?.port();
    let jwks_router = Router::new().route(
        "/.well-known/jwks.json",
        get(move || {
            let body = jwks_json.clone();
            async move { ([(header::CONTENT_TYPE, "application/json")], body).into_response() }
        }),
    );
    let jwks_task = tokio::spawn(async move {
        let _ = axum::serve(jwks_listener, jwks_router).await;
    });

    let server_port = free_port()?;
    let push_port = free_port()?;
    let server_url = format!("http://127.0.0.1:{server_port}");
    let jwks_url = format!("http://127.0.0.1:{jwks_port}/.well-known/jwks.json");
    let table_name = format!(
        "{}{}",
        args.table_prefix,
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );

    let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region("us-east-1")
        .endpoint_url(&args.dynamodb_endpoint)
        .credentials_provider(aws_sdk_dynamodb::config::Credentials::new(
            "test",
            "test",
            None,
            None,
            "sse-bench",
        ))
        .load()
        .await;
    let db = aws_sdk_dynamodb::Client::new(&sdk);
    db.create_table()
        .table_name(&table_name)
        .billing_mode(BillingMode::PayPerRequest)
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("pk")
                .attribute_type(ScalarAttributeType::S)
                .build()?,
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("sk")
                .attribute_type(ScalarAttributeType::S)
                .build()?,
        )
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("pk")
                .key_type(KeyType::Hash)
                .build()?,
        )
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("sk")
                .key_type(KeyType::Range)
                .build()?,
        )
        .send()
        .await
        .with_context(|| format!("creating temp DynamoDB table {table_name}"))?;

    let mut child: Option<ChildDrop> = None;
    let mut bus_handle = None;

    let run_result: Result<()> = async {
        let wait_deadline = Instant::now() + Duration::from_secs(15);
        loop {
            let status = db
                .describe_table()
                .table_name(&table_name)
                .send()
                .await?
                .table
                .and_then(|t| t.table_status);
            if matches!(status, Some(TableStatus::Active)) {
                break;
            }
            if Instant::now() >= wait_deadline {
                bail!("timed out waiting for DynamoDB table {table_name} ACTIVE");
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        let mut cmd = Command::new(&bin);
        cmd.args(["sse"])
            .env("SSE_GATEWAY_PORT", server_port.to_string())
            .env("LIVE_PUSH_PORT", push_port.to_string())
            .env("SSE_PUBLIC_URL", &server_url)
            .env("OAUTH_ISSUER_URL", &issuer)
            .env("OAUTH_AUDIENCE", &audience)
            .env("OAUTH_JWKS_URL", &jwks_url)
            .env("CONTEXT_TABLE", &table_name)
            .env("REDIS_KEY_PREFIX", &args.key_prefix)
            .env("RUN_SQS_S3_ENDPOINT_URL", &args.dynamodb_endpoint)
            .env("SSE_MAX_CONNECTIONS", "20000")
            .env("SSE_DRAIN_WINDOW_MS", "0")
            .env("AWS_REGION", "us-east-1")
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env("RUST_LOG", "warn")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        let spawned = ChildDrop(cmd.spawn().context("spawning tessera sse")?);
        let server_pid = spawned.0.id();
        child = Some(spawned);

        let bus_config = Http2BusConfig::new(DEV_PUSH_SECRET, AllowedPushHosts::loopback())?;
        let (streams, bus) =
            Streams::dynamodb_with_http2(db.clone(), &table_name, &args.key_prefix, bus_config)?;
        bus_handle = Some(bus);

        let http_client = reqwest::Client::builder()
            .pool_max_idle_per_host(args.connections + 16)
            .build()?;
        wait_ready(
            &http_client,
            &format!("{server_url}/readyz"),
            Duration::from_secs(15),
        )
        .await?;
        let rss_idle_kib = sample_rss_kib(server_pid).unwrap_or(0);

        let setup_sem = Arc::new(tokio::sync::Semaphore::new(64));
        let mut setup_tasks = Vec::with_capacity(args.connections);
        for i in 0..args.connections {
            let streams = streams.clone();
            let sem = Arc::clone(&setup_sem);
            setup_tasks.push(tokio::spawn(async move {
                let _permit = sem.acquire().await.unwrap();
                let user = format!("bench-u-{i}");
                let outlet_id = streams
                    .ensure_for_user(&user, &user, BENCH_CLIENT_ID)
                    .await
                    .with_context(|| format!("ensure_for_user {user}"))?;
                let access = test_token(&user, BENCH_CLIENT_ID, BENCH_SCOPES);
                let id_tok = test_id_token(&user, BENCH_CLIENT_ID, Some(&user), None);
                Ok::<_, anyhow::Error>((user, outlet_id, access, id_tok))
            }));
        }
        let mut outlets = Vec::with_capacity(args.connections);
        let mut tokens = Vec::with_capacity(args.connections);
        for task in setup_tasks {
            let (user, outlet_id, access, id_tok) = task.await??;
            outlets.push((user, outlet_id));
            tokens.push((access, id_tok));
        }

        let connected = Arc::new(AtomicUsize::new(0));
        let failed_connect = Arc::new(AtomicUsize::new(0));
        let deltas_rx = Arc::new(AtomicUsize::new(0));
        let replies_rx = Arc::new(AtomicUsize::new(0));
        let latencies_ns = Arc::new(Mutex::new(Vec::with_capacity(
            args.generations * args.deltas_per_gen,
        )));
        let done_notify = Arc::new(Notify::new());
        let expected_replies = args.generations;
        let stop_notify = Arc::new(Notify::new());

        let connect_sem = Arc::new(tokio::sync::Semaphore::new(64));
        let mut readers = Vec::with_capacity(args.connections);
        for (access, id_tok) in tokens.iter().take(args.connections) {
            let client = http_client.clone();
            let url = format!("{server_url}/v1/events");
            let (access, id_tok) = (access.clone(), id_tok.clone());
            let connect_sem = Arc::clone(&connect_sem);
            let connected = Arc::clone(&connected);
            let failed_connect = Arc::clone(&failed_connect);
            let deltas_rx = Arc::clone(&deltas_rx);
            let replies_rx = Arc::clone(&replies_rx);
            let latencies_ns = Arc::clone(&latencies_ns);
            let done_notify = Arc::clone(&done_notify);
            let stop_notify = Arc::clone(&stop_notify);
            readers.push(tokio::spawn(async move {
                let permit = connect_sem.acquire().await.ok();
                let resp = client
                    .get(&url)
                    .header(header::AUTHORIZATION, format!("Bearer {access}"))
                    .header("x-id-token", id_tok)
                    .send()
                    .await;
                drop(permit);
                let resp = match resp {
                    Ok(r) => r,
                    Err(err) => {
                        if failed_connect.fetch_add(1, Ordering::Relaxed) < 3 {
                            eprintln!("sse-bench connect err: {err:?}");
                        }
                        return;
                    }
                };
                if !resp.status().is_success() {
                    if failed_connect.fetch_add(1, Ordering::Relaxed) < 3 {
                        eprintln!("sse-bench connect status: {}", resp.status());
                    }
                    return;
                }
                connected.fetch_add(1, Ordering::Relaxed);

                let mut stream = resp.bytes_stream();
                let mut buf = String::new();
                let mut cur_event = String::new();
                loop {
                    let chunk = tokio::select! {
                        _ = stop_notify.notified() => break,
                        item = stream.next() => match item {
                            Some(Ok(bytes)) => bytes,
                            _ => break,
                        }
                    };
                    if let Ok(s) = std::str::from_utf8(&chunk) {
                        buf.push_str(s);
                    }
                    while let Some(pos) = buf.find('\n') {
                        let line = buf[..pos].trim_end_matches('\r').to_owned();
                        buf.drain(..=pos);
                        if let Some(ev) = line.strip_prefix("event:") {
                            cur_event = ev.trim().to_owned();
                        } else if let Some(data) = line.strip_prefix("data:") {
                            let data = data.trim();
                            if cur_event == "delta" {
                                let recv_ns = now_ns();
                                deltas_rx.fetch_add(1, Ordering::Relaxed);
                                if let Some(sent_ns) = extract_ts_ns(data) {
                                    latencies_ns
                                        .lock()
                                        .unwrap()
                                        .push(recv_ns.saturating_sub(sent_ns));
                                }
                            } else if cur_event == "reply" {
                                let n = replies_rx.fetch_add(1, Ordering::Relaxed) + 1;
                                if n >= expected_replies {
                                    done_notify.notify_waiters();
                                }
                            }
                        } else if line.is_empty() {
                            cur_event.clear();
                        }
                    }
                }
            }));
        }

        let connect_deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < connect_deadline {
            let ok = connected.load(Ordering::Relaxed);
            let bad = failed_connect.load(Ordering::Relaxed);
            if ok + bad >= args.connections {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let connected_count = connected.load(Ordering::Relaxed);
        let failed_count = failed_connect.load(Ordering::Relaxed);
        let rss_conn_kib = sample_rss_kib(server_pid).unwrap_or(0);

        let t_start = Instant::now();
        let deltas_sent = Arc::new(AtomicUsize::new(0));
        let mut pubs = Vec::with_capacity(args.generations);
        for (g, (user, outlet_id)) in outlets.iter().enumerate().take(args.generations) {
            let (user, outlet_id) = (user.clone(), outlet_id.clone());
            let streams = streams.clone();
            let deltas_sent = Arc::clone(&deltas_sent);
            let deltas_per_gen = args.deltas_per_gen;
            let interval_ms = args.delta_interval_ms;
            pubs.push(tokio::spawn(async move {
                let gen_id = format!("bench-gen-{g}");
                let dp = streams.open_delta_publisher(&outlet_id, &user).await?;
                let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
                for d in 0..deltas_per_gen {
                    ticker.tick().await;
                    let payload = format!("{}|chunk-{d}", now_ns());
                    dp.publish_delta(&gen_id, "delta", &payload).await?;
                    deltas_sent.fetch_add(1, Ordering::Relaxed);
                }
                streams
                    .publish(
                        &outlet_id,
                        &user,
                        &gen_id,
                        "reply",
                        &json!({
                            "v": 1,
                            "userId": user,
                            "interfaceId": "bench",
                            "generationId": gen_id,
                            "outcome": "delivered",
                            "replyText": "bench-done",
                        }),
                    )
                    .await?;
                Ok::<(), anyhow::Error>(())
            }));
        }

        for p in pubs {
            p.await??;
        }

        let _ = tokio::time::timeout(Duration::from_secs(10), done_notify.notified()).await;
        let elapsed = t_start.elapsed();

        stop_notify.notify_waiters();
        for r in readers {
            r.abort();
        }

        let mut lats = latencies_ns.lock().unwrap().clone();
        lats.sort_unstable();
        let sent = deltas_sent.load(Ordering::Relaxed);
        let rx = deltas_rx.load(Ordering::Relaxed);
        let replies = replies_rx.load(Ordering::Relaxed);
        let rss_delta_kib = rss_conn_kib.saturating_sub(rss_idle_kib);
        let rss_per_conn_kib = if connected_count > 0 {
            rss_delta_kib as f64 / connected_count as f64
        } else {
            0.0
        };

        let report = json!({
            "mode": "sse-gateway",
            "connections_requested": args.connections,
            "connections_ok": connected_count,
            "connections_failed": failed_count,
            "generations": args.generations,
            "deltas_sent": sent,
            "deltas_received": rx,
            "deltas_dropped": sent.saturating_sub(rx),
            "replies_received": replies,
            "elapsed_ms": elapsed.as_millis() as u64,
            "latency_ms": {
                "p50": (percentile_ms(&lats, 0.50) * 100.0).round() / 100.0,
                "p95": (percentile_ms(&lats, 0.95) * 100.0).round() / 100.0,
                "p99": (percentile_ms(&lats, 0.99) * 100.0).round() / 100.0,
                "max": (percentile_ms(&lats, 1.00) * 100.0).round() / 100.0,
            },
            "rss_idle_kib": rss_idle_kib,
            "rss_connected_kib": rss_conn_kib,
            "rss_delta_kib": rss_delta_kib,
            "rss_per_conn_kib": (rss_per_conn_kib * 100.0).round() / 100.0,
        });
        println!("{}", serde_json::to_string_pretty(&report)?);

        if failed_count > 0 || replies < expected_replies {
            bail!(
                "benchmark failed: failed_connect={failed_count}, replies={replies}/{expected_replies}"
            );
        }
        Ok(())
    }
    .await;

    if let Some(bus) = bus_handle {
        bus.shutdown();
    }
    drop(child);
    let _ = db.delete_table().table_name(table_name).send().await;
    jwks_task.abort();

    run_result
}
