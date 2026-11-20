//! A loopback Outlet receiver: records every callback POST, verifies its
//! Digest proof under the receiver's secret, and answers scripted statuses.
//! An unverified request answers 403, as a real backend would. Shared by the
//! hermetic outlet tests and the service-backed drain tests.

#![allow(dead_code)]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri, header};
use axum::response::{IntoResponse, Response};
use serde_json::Value;
use tessera::digest_proof::{DIGEST_HEADER, TIMESTAMP_HEADER, now_seconds, verify_digest_proof};
use tokio::net::TcpListener;
use tokio::sync::Notify;

pub const CALLBACK_PATH: &str = "/cb";

#[derive(Clone, Debug)]
pub struct Callback {
    pub path: String,
    pub headers: HeaderMap,
    pub raw: Vec<u8>,
    pub body: Value,
    pub verified: bool,
}

impl Callback {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
}

struct Script {
    statuses: VecDeque<u16>,
    default_status: u16,
    location: Option<String>,
    delay: Duration,
}

struct Shared {
    secret: String,
    script: Mutex<Script>,
    received: Mutex<Vec<Callback>>,
    arrived: Notify,
}

pub struct OutletReceiver {
    base: String,
    shared: Arc<Shared>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for OutletReceiver {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl OutletReceiver {
    pub async fn start(secret: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind receiver");
        let base = format!("http://{}", listener.local_addr().unwrap());
        let shared = Arc::new(Shared {
            secret: secret.to_owned(),
            script: Mutex::new(Script {
                statuses: VecDeque::new(),
                default_status: 200,
                location: None,
                delay: Duration::ZERO,
            }),
            received: Mutex::new(Vec::new()),
            arrived: Notify::new(),
        });
        let app = Router::new()
            .fallback(record)
            .with_state(Arc::clone(&shared));
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self { base, shared, task }
    }

    /// The callback URL (`<base>/cb`).
    pub fn url(&self) -> String {
        format!("{}{CALLBACK_PATH}", self.base)
    }

    pub fn secret(&self) -> &str {
        &self.shared.secret
    }

    /// Statuses for the next requests, in order; afterwards the default applies.
    pub fn script(&self, statuses: &[u16]) {
        self.shared.script.lock().unwrap().statuses = statuses.iter().copied().collect();
    }

    pub fn set_default_status(&self, status: u16) {
        self.shared.script.lock().unwrap().default_status = status;
    }

    pub fn set_location(&self, location: &str) {
        self.shared.script.lock().unwrap().location = Some(location.to_owned());
    }

    /// Hold every answer this long (to exercise the per-attempt timeout).
    pub fn set_delay(&self, delay: Duration) {
        self.shared.script.lock().unwrap().delay = delay;
    }

    pub fn received(&self) -> Vec<Callback> {
        self.shared.received.lock().unwrap().clone()
    }

    /// Waits until at least `n` callbacks arrived, or panics after `within`.
    pub async fn wait_for(&self, n: usize, within: Duration) -> Vec<Callback> {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            let arrived = self.shared.arrived.notified();
            let received = self.received();
            if received.len() >= n {
                return received;
            }
            if tokio::time::timeout_at(deadline, arrived).await.is_err() {
                panic!(
                    "expected {n} callback(s) within {within:?}, got {}: {:?}",
                    received.len(),
                    received.iter().map(|c| &c.body).collect::<Vec<_>>()
                );
            }
        }
    }

    /// Asserts no further callback lands for `quiet`, then returns them all.
    pub async fn settle_quietly(&self, quiet: Duration) -> Vec<Callback> {
        tokio::time::sleep(quiet).await;
        self.received()
    }
}

async fn record(
    State(shared): State<Arc<Shared>>,
    uri: Uri,
    headers: HeaderMap,
    raw: Bytes,
) -> Response {
    let verified = verify_digest_proof(
        &shared.secret,
        &raw,
        headers.get(TIMESTAMP_HEADER).and_then(|v| v.to_str().ok()),
        headers.get(DIGEST_HEADER).and_then(|v| v.to_str().ok()),
        now_seconds(),
    );
    let (status, location, delay) = {
        let mut script = shared.script.lock().unwrap();
        let status = script.statuses.pop_front().unwrap_or(script.default_status);
        (status, script.location.clone(), script.delay)
    };
    shared.received.lock().unwrap().push(Callback {
        path: uri.path().to_owned(),
        headers,
        body: serde_json::from_slice(&raw).unwrap_or(Value::Null),
        raw: raw.to_vec(),
        verified,
    });
    shared.arrived.notify_waiters();
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
    let status = if verified { status } else { 403 };
    let mut response = (StatusCode::from_u16(status).unwrap(), "receiver").into_response();
    if let Some(location) = location {
        response
            .headers_mut()
            .insert(header::LOCATION, HeaderValue::from_str(&location).unwrap());
    }
    response
}
