//! A hermetic Langfuse Prompt Management server. It records every prompt
//! fetch and answers from a scripted map: `GET
//! /api/public/v2/prompts/{name}?label={label}` returns the scripted
//! `{version, body}` as a text prompt, a 404 when the name is unscripted,
//! or a hung response when the mode is `hang`.

#![allow(dead_code)]

use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use tokio::sync::Mutex;

#[derive(Clone, Debug)]
pub struct ServedPrompt {
    pub version: u64,
    pub body: Value,
}

impl ServedPrompt {
    pub fn text(version: u64, body: &str) -> Self {
        Self {
            version,
            body: Value::String(body.into()),
        }
    }
}

#[derive(Clone)]
struct AppState {
    recorded: Recorded,
    prompts: Arc<Mutex<HashMap<String, ServedPrompt>>>,
    hang: bool,
}

#[derive(Clone, Default)]
pub struct Recorded(Arc<Mutex<Vec<(String, String, HeaderMap)>>>);

impl Recorded {
    pub async fn calls(&self) -> Vec<(String, String, HeaderMap)> {
        self.0.lock().await.clone()
    }

    pub async fn names(&self) -> Vec<(String, Option<String>)> {
        self.0
            .lock()
            .await
            .iter()
            .map(|(name, label, headers)| {
                (
                    name.clone(),
                    headers
                        .get(axum::http::header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .map(|_| label.clone()),
                )
            })
            .collect()
    }
}

pub struct MockLangfuse {
    pub base_url: String,
    pub recorded: Recorded,
    prompts: Arc<Mutex<HashMap<String, ServedPrompt>>>,
}

impl MockLangfuse {
    pub async fn set(&self, name: &str, prompt: ServedPrompt) {
        self.prompts.lock().await.insert(name.into(), prompt);
    }
}

pub async fn start() -> MockLangfuse {
    start_with_hang(false).await
}

pub async fn start_hanging() -> MockLangfuse {
    start_with_hang(true).await
}

async fn start_with_hang(hang: bool) -> MockLangfuse {
    let recorded = Recorded::default();
    let prompts = Arc::new(Mutex::new(HashMap::new()));
    let state = AppState {
        recorded: recorded.clone(),
        prompts: prompts.clone(),
        hang,
    };
    let app = Router::new()
        .route("/api/public/v2/prompts/{name}", get(serve))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    MockLangfuse {
        base_url: format!("http://{addr}"),
        recorded,
        prompts,
    }
}

async fn serve(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(query): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    let label = query.get("label").cloned().unwrap_or_default();
    state
        .recorded
        .0
        .lock()
        .await
        .push((name.clone(), label.clone(), headers));
    if state.hang {
        tokio::time::sleep(Duration::from_secs(3600)).await;
        return StatusCode::REQUEST_TIMEOUT.into_response();
    }
    let prompts = state.prompts.lock().await;
    match prompts.get(&name) {
        Some(served) => axum::Json(json!({
            "name": name,
            "version": served.version,
            "type": "text",
            "prompt": served.body,
            "labels": [label],
        }))
        .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}
