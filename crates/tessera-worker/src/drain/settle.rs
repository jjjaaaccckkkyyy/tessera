//! Settlement of one received message, in this order:
//!
//! 1. The record's `settling` status, before the outlet ladder: a redelivery
//!    that lands while the outlet, the context append, or the marks MULTI is
//!    still running loses its register to the task guards instead of
//!    reviving the entry.
//! 2. `stream.finish(body)`. When a replayable service (`sse`) returns
//!    `TerminalReceipt { canonical: Some(stored), .. }`, `stored` becomes the
//!    canonical `CallbackBody`. After `finish()` succeeds, `HSETNX
//!    terminalBodyJson <canonical_json>` plus `EXPIRE` commits inside one
//!    atomic Redis `MULTI` so redeliveries skip LLM re-generation and resume
//!    post-finish settlement cleanly.
//! 3. Error handling:
//!    - `OutletError::Cancelled` / `Retryable`: return early without writing
//!      `terminalBodyJson`, appending context, marking settled, or deleting SQS.
//!    - `OutletError::Permanent`: skip context append, mark poison (`settled`
//!      + `failed`), and clean up S3/SQS per `disposition`.
//!    - `OutletError::Exhausted`: settle anyway only when the service declares
//!      `capabilities().settle_on_exhausted == true`; otherwise return early.
//! 4. Post-finish settlement (`resume_post_finish_settle`):
//!    - Context append for delivered outcomes only (keyed by `ContextKey`).
//!    - Marks `MULTI`: `settled`, verdict, `settledAtMs`, steering clear, task
//!      retirement, and TTL refresh.
//!    - S3 claim-check delete and SQS `DeleteMessage` (only for
//!      `Disposition::Delete`).
//!    - Durable usage fallback write (when the responder did not already
//!      record a richer generation `UsageRecord`).
//!    - Compaction for delivered outcomes only.

use super::Claim;
use crate::context::ContextKey;
use crate::envelope::Envelope;
use crate::keys::Keys;
use crate::outlet::{CallbackBody, Outcome, OutletError, OutletStream};
use crate::record::{
    GENERATION_RECORD_SETTLED_AT_FIELD, GENERATION_RECORD_SETTLED_STATUS,
    GENERATION_RECORD_STATUS_FIELD, GENERATION_RECORD_STEERING_COUNT_FIELD,
    GENERATION_RECORD_STEERING_JSON_FIELD, GENERATION_RECORD_TERMINAL_BODY_FIELD,
    GENERATION_RECORD_VERDICT_FIELD,
};

use super::Shared;
use super::responder::Responder;

/// The task-done verdict written to the record's `verdict` field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TaskDoneVerdict {
    Accomplished,
    Expired,
    Failed,
}

impl TaskDoneVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Accomplished => "accomplished",
            Self::Expired => "expired",
            Self::Failed => "failed",
        }
    }

    pub fn of(body: &CallbackBody) -> Self {
        match (body.outcome, body.error.as_deref()) {
            (Outcome::Delivered, _) => Self::Accomplished,
            (_, Some(crate::outlet::STALE_ENVELOPE_DROPPED)) => Self::Expired,
            _ => Self::Failed,
        }
    }
}

/// Whether the settle ends with an SQS delete.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Delete,
    /// Leave the message for the queue-side redrive (the DLQ audit copy).
    KeepForRedrive,
}

/// Writes the record's settle status, clears its pending steering, and
/// retires task state atomically. The drained count comes from the cleared
/// array's length. The record expiry rides the same MULTI: an `HSET` on a
/// missing key creates it TTL-less, and the settle paths below can be the
/// record's first write (a stale drop with no steers or usage), so the TTL
/// refreshes here rather than trusting an earlier write.
pub fn settle_marks(
    keys: &Keys,
    envelope: &Envelope,
    verdict: TaskDoneVerdict,
    record_ttl_seconds: u64,
    now_ms: u64,
) -> redis::Pipeline {
    let generation_id = envelope.generation_id();
    let agent_id = envelope.agent_id();
    let record = keys.generation_record(generation_id);
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("HMGET")
        .arg(&record)
        .arg(GENERATION_RECORD_STEERING_JSON_FIELD)
        .cmd("HSET")
        .arg(&record)
        .arg(GENERATION_RECORD_STATUS_FIELD)
        .arg(GENERATION_RECORD_SETTLED_STATUS)
        .arg(GENERATION_RECORD_VERDICT_FIELD)
        .arg(verdict.as_str())
        .arg(GENERATION_RECORD_SETTLED_AT_FIELD)
        .arg(now_ms)
        .cmd("HDEL")
        .arg(&record)
        .arg(GENERATION_RECORD_STEERING_COUNT_FIELD)
        .arg(GENERATION_RECORD_STEERING_JSON_FIELD)
        .cmd("SREM")
        .arg(keys.task_index(agent_id))
        .arg(generation_id)
        .ignore()
        .cmd("DEL")
        .arg(keys.task_entry(agent_id, generation_id))
        .ignore()
        .cmd("EXPIRE")
        .arg(&record)
        .arg(record_ttl_seconds)
        .ignore();
    pipe
}

/// The redelivery clear: what a failed attempt left unread, read back
/// before the HDEL so the dropped total counts entries, not fields.
/// `settle_marks` folds the same read into the settle MULTI; this one runs
/// alone because the redelivery never settles here.
pub fn clear_stale_steering_marks(
    keys: &crate::keys::Keys,
    generation_id: &str,
) -> redis::Pipeline {
    let record = keys.generation_record(generation_id);
    let mut pipe = redis::pipe();
    pipe.atomic()
        .cmd("HMGET")
        .arg(&record)
        .arg(crate::record::GENERATION_RECORD_STEERING_JSON_FIELD)
        .cmd("HDEL")
        .arg(&record)
        .arg(crate::record::GENERATION_RECORD_STEERING_COUNT_FIELD)
        .arg(crate::record::GENERATION_RECORD_STEERING_JSON_FIELD);
    pipe
}

/// Marks a push poison (`status = settled`, `verdict = failed`), retires task
/// state, refreshes the TTL, deletes any claim-check object for
/// `Disposition::Delete`, and deletes the SQS message only when
/// `disposition == Disposition::Delete`.
pub(super) async fn mark_poison_and_cleanup<R>(
    shared: &Shared<R>,
    envelope: &Envelope,
    receipt: &str,
    disposition: Disposition,
    claim: Option<&Claim>,
) {
    let marks = settle_marks(
        &shared.keys,
        envelope,
        TaskDoneVerdict::Failed,
        shared.knobs.record_ttl_seconds,
        crate::record::now_ms(),
    );
    let mut con = shared.redis.clone();
    if let Err(error) = marks
        .query_async::<(Vec<Option<String>>, i64, i64)>(&mut con)
        .await
    {
        log::error!(
            error:%,
            generation_id = envelope.generation_id();
            "poison marks MULTI failed — message left for redelivery"
        );
        return;
    }
    if disposition == Disposition::Delete {
        if let Some(claim) = claim {
            super::delete_claim(claim, envelope.generation_id()).await;
        }
        shared.delete(receipt).await;
    }
    log::info!(
        verdict = TaskDoneVerdict::Failed.as_str(),
        disposition:?;
        "poison settled"
    );
}

pub(super) struct SettleContext<'a> {
    pub envelope: &'a Envelope,
    pub receipt: &'a str,
    pub disposition: Disposition,
    pub claim: Option<&'a Claim>,
    pub parent: Option<&'a opentelemetry::trace::SpanContext>,
}

pub(super) async fn settle<R: Responder>(
    shared: &Shared<R>,
    ctx: SettleContext<'_>,
    stream: OutletStream,
    body: CallbackBody,
) {
    let SettleContext {
        envelope,
        receipt,
        disposition,
        claim,
        parent,
    } = ctx;
    let record = shared.keys.generation_record(envelope.generation_id());
    let mut settling = redis::pipe();
    settling
        .atomic()
        .cmd("HSET")
        .arg(&record)
        .arg(GENERATION_RECORD_STATUS_FIELD)
        .arg(crate::record::GENERATION_RECORD_SETTLING_STATUS)
        .ignore()
        .cmd("EXPIRE")
        .arg(&record)
        .arg(shared.knobs.record_ttl_seconds)
        .ignore();
    if let Err(error) = settling.query_async::<()>(&mut shared.redis.clone()).await {
        log::error!(error:%; "settling MULTI failed — message left for redelivery");
        stream.abort().await;
        return;
    }
    log::debug!(stage = "settling_marked", outcome:? = body.outcome; "settle stage completed");

    let canonical = match stream.finish(body.clone()).await {
        Ok(terminal) => {
            let canonical = terminal.canonical.unwrap_or(body);
            log::debug!(
                stage = "outlet_delivered",
                outlet_service = envelope.outlet_service(),
                outcome:? = canonical.outcome,
                dropped_events = terminal.dropped_events,
                terminal_attempts = terminal.terminal_attempts;
                "settle stage completed"
            );
            if let Ok(canonical_json) = serde_json::to_string(&canonical) {
                let mut save = redis::pipe();
                save.atomic()
                    .cmd("HSETNX")
                    .arg(&record)
                    .arg(GENERATION_RECORD_TERMINAL_BODY_FIELD)
                    .arg(&canonical_json)
                    .ignore()
                    .cmd("EXPIRE")
                    .arg(&record)
                    .arg(shared.knobs.record_ttl_seconds)
                    .ignore();
                if let Err(error) = save.query_async::<()>(&mut shared.redis.clone()).await {
                    // Continue so settle_marks can commit without re-running the LLM; if Redis is down, settle_marks fails and leaves SQS for redelivery.
                    log::warn!(
                        error:%,
                        generation_id = envelope.generation_id();
                        "terminalBodyJson HSETNX MULTI failed — continuing settlement"
                    );
                }
            }
            canonical
        }
        Err(OutletError::Cancelled) => {
            log::warn!(
                outcome:? = body.outcome;
                "outlet finish cancelled — message left for redelivery"
            );
            return;
        }
        Err(OutletError::Permanent { code, reason }) => {
            log::warn!(
                error_code = code,
                reason:%,
                outcome:? = body.outcome;
                "outlet finish permanently refused — marking poison"
            );
            mark_poison_and_cleanup(shared, envelope, receipt, disposition, claim).await;
            return;
        }
        Err(OutletError::Retryable { reason }) => {
            log::warn!(
                reason:%,
                outcome:? = body.outcome;
                "outlet finish retryable failure — message left for redelivery"
            );
            return;
        }
        Err(OutletError::Exhausted { attempts, last }) => {
            let settle_on_exhausted = shared
                .outlet_registry
                .capabilities(envelope.outlet_service())
                .is_some_and(|c| c.settle_on_exhausted);
            if !settle_on_exhausted {
                log::error!(
                    attempts,
                    last:%,
                    outcome:? = body.outcome;
                    "outlet exhausted — message left for redelivery"
                );
                return;
            }
            log::error!(
                attempts,
                last:%,
                outcome:? = body.outcome;
                "outlet exhausted — reply lost"
            );
            body
        }
        Err(OutletError::UnknownService { service }) => {
            log::warn!(
                outlet_service = service;
                "unknown outlet service during finish — leaving SQS for redelivery"
            );
            return;
        }
    };

    resume_post_finish_settle(
        shared,
        SettleContext {
            envelope,
            receipt,
            disposition,
            claim,
            parent,
        },
        canonical,
    )
    .await;
}

/// Runs post-finish durability: context append (delivered only), `settle_marks`
/// `MULTI`, claim-check + SQS delete (for `Disposition::Delete`), and
/// post-settle compaction. Safe to invoke on redelivery when `terminalBodyJson`
/// is already saved in Redis.
pub(super) async fn resume_post_finish_settle<R: Responder>(
    shared: &Shared<R>,
    ctx: SettleContext<'_>,
    body: CallbackBody,
) {
    let SettleContext {
        envelope,
        receipt,
        disposition,
        claim,
        parent,
    } = ctx;
    let key = ContextKey::new(envelope.agent_id(), envelope.session_id());
    if !envelope.is_system_task() {
        if let Err(error) =
            crate::context::append_settled_pair(&shared.context, &key, envelope, &body).await
        {
            log::error!(error:%; "context append failed — message left for redelivery");
            return;
        }
        log::debug!(stage = "context_appended"; "settle stage completed");
    }
    let verdict = TaskDoneVerdict::of(&body);
    let marks = settle_marks(
        &shared.keys,
        envelope,
        verdict,
        shared.knobs.record_ttl_seconds,
        crate::record::now_ms(),
    );
    let mut con = shared.redis.clone();
    // SREM, DEL, and EXPIRE run `.ignore()`d, so only the HMGET array and
    // the HSET/HDEL counts come back.
    match marks
        .query_async::<(Vec<Option<String>>, i64, i64)>(&mut con)
        .await
    {
        Ok((json, ..)) => {
            let dropped = crate::record::cleared_steering_count(json);
            if dropped > 0 {
                log::warn!(dropped; "settle dropped steering entries");
            }
            log::debug!(
                stage = "marks_settled",
                dropped,
                verdict = verdict.as_str();
                "settle stage completed"
            );
        }
        Err(error) => {
            log::error!(error:%; "settled marks MULTI failed — message left for redelivery");
            return;
        }
    }
    if disposition == Disposition::Delete {
        if let Some(claim) = claim {
            super::delete_claim(claim, envelope.generation_id()).await;
        }
        shared.delete(receipt).await;
    }
    if body.outcome == Outcome::Delivered
        && let Some(durable) = &shared.durable_usage
        && let Some(usage_val) = body.extra.get("usage")
        && let Ok(total) = serde_json::from_value::<crate::usage::UsageTotal>(usage_val.clone())
        && durable
            .get(
                envelope.agent_id(),
                envelope.generation_id(),
                tessera_core::types::UsageRecordKind::Generation,
            )
            .await
            .ok()
            .flatten()
            .is_none()
    {
        let cost_usd = total.cost_usd.filter(|c| c.is_finite() && *c >= 0.0);
        let steps = body
            .extra
            .get("toolTurns")
            .and_then(serde_json::Value::as_u64)
            .map_or(1, |t| t.saturating_add(1));
        let record = tessera_core::types::UsageRecord {
            agent_id: envelope.agent_id().to_owned(),
            session_id: envelope.session_id().to_owned(),
            generation_id: envelope.generation_id().to_owned(),
            kind: tessera_core::types::UsageRecordKind::Generation,
            service: None,
            model: None,
            input_tokens: total.input_tokens.max(0) as u64,
            output_tokens: total.output_tokens.max(0) as u64,
            total_tokens: total.total_tokens.max(0) as u64,
            cached_input_tokens: total.cached_input_tokens.unwrap_or(0).max(0) as u64,
            reasoning_tokens: 0,
            cost_nano_usd: crate::usage::cost_usd_to_nano_usd(cost_usd),
            cost_usd,
            cost_estimated: total.cost_estimated.unwrap_or(false),
            cost_details: None,
            steps,
            recorded_at_ms: crate::record::now_ms(),
        };
        if let Err(error) = durable.put(&record).await {
            log::warn!(
                error:%,
                generation_id = envelope.generation_id();
                "durable usage write failed"
            );
        }
    }
    if !envelope.is_system_task()
        && let Some(compactor) = &shared.compactor
    {
        match compactor.compact_settled(envelope, &body, parent).await {
            Ok(crate::compaction::Compacted::Compacted { kept }) => {
                log::info!(kept; "compacted Agent context after settle");
            }
            Ok(crate::compaction::Compacted::Skipped) => {}
            Err(error) => {
                log::warn!(error:%; "compaction failed — store left for the next settle");
            }
        }
    }
    log::info!(outcome:? = body.outcome, verdict = verdict.as_str(), disposition:?; "settled");
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::Router;
    use axum::http::StatusCode;
    use axum::routing::post;
    use serde_json::{Map, json};
    use tessera_transport::Streams;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;
    use tokio::sync::Mutex;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::context::{ContextError, ContextLoader, ContextStore, LoadedContext};
    use crate::drain::{AttemptError, DrainKnobs, Reply, StubResponder, run_generation};
    use crate::envelope::{InferenceRoute, validate_envelope};
    use crate::outlet::{
        BoxFuture, CallbackService, OutletCapabilities, OutletEmitter, OutletEvent, OutletRegistry,
        OutletService, OutletSink, OutletTarget, StreamKnobs, StreamOpen, TerminalReceipt,
    };
    use crate::sqs::{Received, SqsFabric};

    async fn read_resp_command<R: AsyncBufReadExt + Unpin>(reader: &mut R) -> Option<Vec<String>> {
        let mut line = String::new();
        loop {
            line.clear();
            let n = reader.read_line(&mut line).await.ok()?;
            if n == 0 {
                return None;
            }
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed.is_empty() {
                continue;
            }
            if let Some(count_str) = trimmed.strip_prefix('*') {
                let count: usize = count_str.parse().ok()?;
                let mut args = Vec::with_capacity(count);
                for _ in 0..count {
                    let mut len_line = String::new();
                    reader.read_line(&mut len_line).await.ok()?;
                    let len: usize = len_line
                        .trim_end_matches(['\r', '\n'])
                        .strip_prefix('$')?
                        .parse()
                        .ok()?;
                    let mut buf = vec![0u8; len + 2];
                    reader.read_exact(&mut buf).await.ok()?;
                    args.push(String::from_utf8_lossy(&buf[..len]).into_owned());
                }
                return Some(args);
            }
            return Some(trimmed.split_whitespace().map(str::to_owned).collect());
        }
    }

    fn resp_bulk(val: Option<&str>) -> String {
        match val {
            Some(s) => format!("${}\r\n{}\r\n", s.len(), s),
            None => "$-1\r\n".to_owned(),
        }
    }

    async fn start_fake_redis() -> (
        redis::aio::ConnectionManager,
        Arc<Mutex<Vec<Vec<String>>>>,
        Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let commands: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let store: Arc<Mutex<HashMap<String, HashMap<String, String>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let recorded = Arc::clone(&commands);
        let state = Arc::clone(&store);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let recorded = Arc::clone(&recorded);
                let state = Arc::clone(&state);
                tokio::spawn(async move {
                    let (read_half, mut write_half) = stream.into_split();
                    let mut reader = BufReader::new(read_half);
                    let mut in_multi = false;
                    let mut queued: Vec<Vec<String>> = Vec::new();
                    while let Some(cmd) = read_resp_command(&mut reader).await {
                        let name = cmd
                            .first()
                            .map(|s| s.to_ascii_uppercase())
                            .unwrap_or_default();
                        recorded.lock().await.push(cmd.clone());
                        if in_multi {
                            if name == "EXEC" {
                                in_multi = false;
                                let mut reply = format!("*{}\r\n", queued.len());
                                let mut db = state.lock().await;
                                for q in queued.drain(..) {
                                    let op = q
                                        .first()
                                        .map(|s| s.to_ascii_uppercase())
                                        .unwrap_or_default();
                                    match op.as_str() {
                                        "HMGET" => {
                                            let key = q.get(1).cloned().unwrap_or_default();
                                            let fields = &q[2..];
                                            reply.push_str(&format!("*{}\r\n", fields.len()));
                                            for f in fields {
                                                let v = db
                                                    .get(&key)
                                                    .and_then(|h| h.get(f))
                                                    .map(String::as_str);
                                                reply.push_str(&resp_bulk(v));
                                            }
                                        }
                                        "HSET" => {
                                            let key = q.get(1).cloned().unwrap_or_default();
                                            let hash = db.entry(key).or_default();
                                            let mut added = 0i64;
                                            for pair in q[2..].chunks(2) {
                                                if pair.len() == 2
                                                    && hash
                                                        .insert(pair[0].clone(), pair[1].clone())
                                                        .is_none()
                                                {
                                                    added += 1;
                                                }
                                            }
                                            reply.push_str(&format!(":{added}\r\n"));
                                        }
                                        "HSETNX" => {
                                            let key = q.get(1).cloned().unwrap_or_default();
                                            let field = q.get(2).cloned().unwrap_or_default();
                                            let val = q.get(3).cloned().unwrap_or_default();
                                            let hash = db.entry(key).or_default();
                                            if let std::collections::hash_map::Entry::Vacant(e) =
                                                hash.entry(field)
                                            {
                                                e.insert(val);
                                                reply.push_str(":1\r\n");
                                            } else {
                                                reply.push_str(":0\r\n");
                                            }
                                        }
                                        "HDEL" => {
                                            let key = q.get(1).cloned().unwrap_or_default();
                                            let mut removed = 0i64;
                                            if let Some(hash) = db.get_mut(&key) {
                                                for f in &q[2..] {
                                                    if hash.remove(f).is_some() {
                                                        removed += 1;
                                                    }
                                                }
                                            }
                                            reply.push_str(&format!(":{removed}\r\n"));
                                        }
                                        _ => reply.push_str(":1\r\n"),
                                    }
                                }
                                let _ = write_half.write_all(reply.as_bytes()).await;
                            } else {
                                queued.push(cmd);
                                let _ = write_half.write_all(b"+QUEUED\r\n").await;
                            }
                            continue;
                        }
                        let response = match name.as_str() {
                            "HELLO" => "-ERR unknown command 'HELLO'\r\n".to_owned(),
                            "PING" => "+PONG\r\n".to_owned(),
                            "MULTI" => {
                                in_multi = true;
                                "+OK\r\n".to_owned()
                            }
                            "HMGET" => {
                                let db = state.lock().await;
                                let key = cmd.get(1).cloned().unwrap_or_default();
                                let fields = &cmd[2..];
                                let mut out = format!("*{}\r\n", fields.len());
                                for f in fields {
                                    let v = db.get(&key).and_then(|h| h.get(f)).map(String::as_str);
                                    out.push_str(&resp_bulk(v));
                                }
                                out
                            }
                            _ => "+OK\r\n".to_owned(),
                        };
                        let _ = write_half.write_all(response.as_bytes()).await;
                    }
                });
            }
        });
        let client = redis::Client::open(format!("redis://127.0.0.1:{}/0", addr.port())).unwrap();
        let manager = client
            .get_connection_manager_lazy(
                redis::aio::ConnectionManagerConfig::new().set_number_of_retries(0),
            )
            .unwrap();
        (manager, commands, store, task)
    }

    async fn start_fake_sqs() -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let deletes = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&deletes);
        let app = Router::new().route(
            "/",
            post(move || {
                let counter = Arc::clone(&counter);
                async move {
                    counter.fetch_add(1, Ordering::SeqCst);
                    (StatusCode::OK, "{}")
                }
            }),
        );
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (format!("http://{addr}"), deletes, task)
    }

    fn knobs() -> StreamKnobs {
        StreamKnobs {
            report_plan_enabled: true,
            attempts: 2,
            attempt_timeout: Duration::from_millis(250),
            backoff_base: Duration::from_millis(10),
            flush_timeout: Duration::from_millis(100),
            channel_capacity: 64,
        }
    }

    async fn shared_for_test<R: Responder>(
        registry: OutletRegistry,
        responder: R,
        context_loader: Option<Arc<dyn ContextLoader>>,
    ) -> (
        Shared<R>,
        Arc<Mutex<Vec<Vec<String>>>>,
        Arc<Mutex<HashMap<String, HashMap<String, String>>>>,
        Arc<AtomicUsize>,
        Vec<tokio::task::JoinHandle<()>>,
    ) {
        let (redis, commands, store, redis_task) = start_fake_redis().await;
        let (sqs_endpoint, sqs_deletes, sqs_task) = start_fake_sqs().await;
        let sdk = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .endpoint_url(&sqs_endpoint)
            .region(aws_config::Region::new("us-east-1"))
            .credentials_provider(aws_sdk_sqs::config::Credentials::new(
                "test", "test", None, None, "static",
            ))
            .load()
            .await;
        let fabric = SqsFabric::new(&sdk, &format!("{sqs_endpoint}/000000000000/test-q"));
        let keys = Keys::with_prefix("test:");
        let context = ContextStore::memory(keys.clone(), 3600);
        let loader = context_loader.unwrap_or_else(|| Arc::new(context.clone()));
        let shared = Shared {
            redis,
            keys,
            extender: Arc::new(fabric.clone()),
            fabric,
            outlet_registry: Arc::new(registry),
            responder,
            default_route: vec![InferenceRoute::openrouter("a/b")],
            store: None,
            usage: None,
            durable_usage: None,
            compactor: None,
            knobs: DrainKnobs {
                loops: 1,
                concurrency: 1,
                visibility_seconds: 30,
                heartbeat_interval: Duration::from_secs(10),
                hold_deadline: Duration::from_secs(60),
                receive_wait_seconds: 1,
                stale_envelope_ms: 120_000,
                record_ttl_seconds: 3600,
                context_idle_ttl_seconds: 3600,
                error_backoff: Duration::from_millis(50),
                shutdown_grace: Duration::from_secs(5),
            },
            context_loader: loader,
            context,
            cancel: CancellationToken::new(),
            unsettled: Arc::new(Mutex::new(HashSet::new())),
        };
        (
            shared,
            commands,
            store,
            sqs_deletes,
            vec![redis_task, sqs_task],
        )
    }

    fn envelope_sse(
        generation_id: &str,
        session_id: Option<&str>,
        outlet_id: Option<&str>,
    ) -> Envelope {
        let mut wire = json!({
            "v": 1,
            "agentId": "agent-1",
            "interfaceId": "web",
            "prompt": "hello",
            "generationId": generation_id,
            "queuedAt": "2026-11-20T00:00:00.000Z"
        });
        if let Some(sid) = session_id {
            wire["sessionId"] = json!(sid);
        }
        if let Some(id) = outlet_id {
            wire["outlet"] = json!({"service": "sse", "target": {"outletId": id}});
        }
        validate_envelope(&wire, &[InferenceRoute::openrouter("a/b")]).unwrap()
    }

    fn envelope_service(generation_id: &str, service: &str) -> Envelope {
        let wire = json!({
            "v": 1,
            "agentId": "agent-1",
            "interfaceId": "web",
            "prompt": "hello",
            "generationId": generation_id,
            "outlet": {"service": service, "target": {}},
            "queuedAt": chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
        });
        validate_envelope(&wire, &[InferenceRoute::openrouter("a/b")]).unwrap()
    }

    fn received(receipt: &str, receive_count: u32) -> Received {
        Received {
            body: "{}".into(),
            receipt_handle: receipt.into(),
            sent_timestamp_ms: None,
            receive_count: Some(receive_count),
        }
    }

    struct FaultService {
        name: &'static str,
        open_err: Option<OutletError>,
        finish_err: Option<OutletError>,
        settle_on_exhausted: bool,
        aborted: Arc<AtomicUsize>,
    }

    impl OutletService for FaultService {
        fn name(&self) -> &str {
            self.name
        }

        fn capabilities(&self) -> OutletCapabilities {
            OutletCapabilities {
                settle_on_exhausted: self.settle_on_exhausted,
            }
        }

        fn validate_target(&self, _target: &OutletTarget) -> Result<(), OutletError> {
            Ok(())
        }

        fn open_sink<'a>(
            &'a self,
            _open: &'a StreamOpen,
        ) -> BoxFuture<'a, Result<Box<dyn OutletSink>, OutletError>> {
            let open_err = self.open_err.clone();
            let finish_err = self.finish_err.clone();
            let aborted = Arc::clone(&self.aborted);
            Box::pin(async move {
                if let Some(err) = open_err {
                    return Err(err);
                }
                Ok(Box::new(FaultSink {
                    finish_err,
                    aborted,
                }) as Box<dyn OutletSink>)
            })
        }
    }

    struct FaultSink {
        finish_err: Option<OutletError>,
        aborted: Arc<AtomicUsize>,
    }

    impl OutletSink for FaultSink {
        fn send<'a>(&'a mut self, _event: OutletEvent) -> BoxFuture<'a, Result<(), OutletError>> {
            Box::pin(async { Ok(()) })
        }

        fn finish<'a>(
            &'a mut self,
            _body: &'a CallbackBody,
        ) -> BoxFuture<'a, Result<TerminalReceipt, OutletError>> {
            let err = self.finish_err.clone();
            Box::pin(async move {
                match err {
                    Some(err) => Err(err),
                    None => Ok(TerminalReceipt {
                        canonical: None,
                        external_id: None,
                        dropped_events: 0,
                        terminal_attempts: 1,
                    }),
                }
            })
        }

        fn abort(self: Box<Self>) -> BoxFuture<'static, ()> {
            Box::pin(async move {
                self.aborted.fetch_add(1, Ordering::SeqCst);
            })
        }
    }

    struct CountingResponder {
        calls: Arc<AtomicUsize>,
        reply: &'static str,
    }

    impl Responder for CountingResponder {
        async fn respond(
            &self,
            _envelope: &Envelope,
            context: LoadedContext,
            _emitter: OutletEmitter,
            _delivery_count: Option<u32>,
            _cancel: CancellationToken,
        ) -> Result<Reply, AttemptError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(Reply::text(format!(
                "{}:ctx={}",
                self.reply,
                context.context.messages.len()
            )))
        }
    }

    struct CountingUnavailableLoader {
        calls: Arc<AtomicUsize>,
    }

    impl ContextLoader for CountingUnavailableLoader {
        fn load<'a>(
            &'a self,
            _key: &'a ContextKey,
        ) -> BoxFuture<'a, Result<LoadedContext, ContextError>> {
            let calls = Arc::clone(&self.calls);
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(ContextError::Unavailable("ddb down".into()))
            })
        }
    }

    #[tokio::test]
    async fn retryable_finish_returns_early_leaving_sqs_for_redelivery() {
        let aborted = Arc::new(AtomicUsize::new(0));
        let mut registry = OutletRegistry::new(knobs());
        registry.register(Arc::new(FaultService {
            name: "fault",
            open_err: None,
            finish_err: Some(OutletError::Retryable {
                reason: "temporary 503".into(),
            }),
            settle_on_exhausted: false,
            aborted,
        }));
        let (shared, commands, store, sqs_deletes, tasks) =
            shared_for_test(registry, StubResponder::default(), None).await;
        let env = envelope_service("m-retry-finish", "fault");
        let stream = shared
            .outlet_registry
            .open_stream(
                super::super::stream_open_for(&env),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let body = CallbackBody::delivered(&env, "answer".into(), Map::new());

        settle(
            &shared,
            SettleContext {
                envelope: &env,
                receipt: "receipt-1",
                disposition: Disposition::Delete,
                claim: None,
                parent: None,
            },
            stream,
            body,
        )
        .await;

        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 0);
        let key = ContextKey::new("agent-1", "default");
        assert!(
            shared
                .context
                .load(&key)
                .await
                .unwrap()
                .context
                .messages
                .is_empty()
        );
        let db = store.lock().await;
        assert!(
            db.get("test:gen:m-retry-finish")
                .and_then(|h| h.get("terminalBodyJson"))
                .is_none()
        );
        let cmds = commands.lock().await;
        assert!(!cmds.iter().any(|c| {
            c.first().is_some_and(|op| op.eq_ignore_ascii_case("HSET"))
                && c.iter().any(|arg| arg == "settled")
        }));
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn permanent_finish_marks_poison_skips_context_and_deletes_sqs() {
        let aborted = Arc::new(AtomicUsize::new(0));
        let mut registry = OutletRegistry::new(knobs());
        registry.register(Arc::new(FaultService {
            name: "fault",
            open_err: None,
            finish_err: Some(OutletError::Permanent {
                code: "forbidden",
                reason: "sink 403".into(),
            }),
            settle_on_exhausted: false,
            aborted,
        }));
        let (shared, _commands, store, sqs_deletes, tasks) =
            shared_for_test(registry, StubResponder::default(), None).await;
        let env = envelope_service("m-perm-finish", "fault");
        let stream = shared
            .outlet_registry
            .open_stream(
                super::super::stream_open_for(&env),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let body = CallbackBody::delivered(&env, "answer".into(), Map::new());

        settle(
            &shared,
            SettleContext {
                envelope: &env,
                receipt: "receipt-perm",
                disposition: Disposition::Delete,
                claim: None,
                parent: None,
            },
            stream,
            body,
        )
        .await;

        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 1);
        let key = ContextKey::new("agent-1", "default");
        assert!(
            shared
                .context
                .load(&key)
                .await
                .unwrap()
                .context
                .messages
                .is_empty()
        );
        let db = store.lock().await;
        let rec = db.get("test:gen:m-perm-finish").expect("record written");
        assert_eq!(rec.get("status").map(String::as_str), Some("settled"));
        assert_eq!(rec.get("verdict").map(String::as_str), Some("failed"));
        assert!(rec.get("terminalBodyJson").is_none());
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn cancelled_finish_does_not_persist_terminal_body_or_settle() {
        let aborted = Arc::new(AtomicUsize::new(0));
        let mut registry = OutletRegistry::new(knobs());
        registry.register(Arc::new(FaultService {
            name: "fault",
            open_err: None,
            finish_err: Some(OutletError::Cancelled),
            settle_on_exhausted: false,
            aborted,
        }));
        let (shared, _commands, store, sqs_deletes, tasks) =
            shared_for_test(registry, StubResponder::default(), None).await;
        let env = envelope_service("m-cancel-finish", "fault");
        let stream = shared
            .outlet_registry
            .open_stream(
                super::super::stream_open_for(&env),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let body = CallbackBody::delivered(&env, "answer".into(), Map::new());

        settle(
            &shared,
            SettleContext {
                envelope: &env,
                receipt: "receipt-cancel",
                disposition: Disposition::Delete,
                claim: None,
                parent: None,
            },
            stream,
            body,
        )
        .await;

        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 0);
        let db = store.lock().await;
        let rec = db
            .get("test:gen:m-cancel-finish")
            .expect("settling written");
        assert_eq!(rec.get("status").map(String::as_str), Some("settling"));
        assert!(rec.get("terminalBodyJson").is_none());
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn retried_settlement_converges_on_original_stored_reply_and_persists_terminal_body() {
        let streams = Streams::memory();
        let outlet_id = streams.register("agent-1", "sub-1", "cli-1").await.unwrap();
        let registry = OutletRegistry::with_sse(knobs(), streams.clone());
        let env = envelope_sse("m-retry-sse", Some("sess-a"), Some(&outlet_id));

        // Attempt 1 stored a delivered reply on the stream before crashing.
        let original = CallbackBody::delivered(&env, "original stored reply".into(), Map::new());
        streams
            .publish(
                &outlet_id,
                "agent-1",
                "m-retry-sse",
                "reply",
                &serde_json::to_value(&original).unwrap(),
            )
            .await
            .unwrap();

        let (shared, commands, store, sqs_deletes, tasks) =
            shared_for_test(registry, StubResponder::default(), None).await;
        let stream = shared
            .outlet_registry
            .open_stream(
                super::super::stream_open_for(&env),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let divergent = CallbackBody::failed(&env, "divergent late failure");
        settle(
            &shared,
            SettleContext {
                envelope: &env,
                receipt: "receipt-2",
                disposition: Disposition::Delete,
                claim: None,
                parent: None,
            },
            stream,
            divergent,
        )
        .await;

        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 1);
        let key = ContextKey::new("agent-1", "sess-a");
        let loaded = shared.context.load(&key).await.unwrap().context;
        assert_eq!(loaded.messages.len(), 2);
        assert_eq!(loaded.messages[0].text, "hello");
        assert_eq!(loaded.messages[1].text, "original stored reply");

        let db = store.lock().await;
        let saved = db
            .get("test:gen:m-retry-sse")
            .and_then(|h| h.get("terminalBodyJson"))
            .expect("terminalBodyJson saved");
        let parsed: CallbackBody = serde_json::from_str(saved).unwrap();
        assert_eq!(parsed.reply_text.as_deref(), Some("original stored reply"));

        let cmds = commands.lock().await;
        assert!(cmds.iter().any(|c| {
            c.first()
                .is_some_and(|op| op.eq_ignore_ascii_case("HSETNX"))
                && c.get(2).map(String::as_str) == Some("terminalBodyJson")
        }));
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn callback_mode_exhausted_still_settles_and_deletes_when_opted_in() {
        let mut registry = OutletRegistry::new(StreamKnobs {
            attempts: 1,
            attempt_timeout: Duration::from_millis(100),
            backoff_base: Duration::from_millis(10),
            ..knobs()
        });
        registry.register(Arc::new(CallbackService::new(
            "http://127.0.0.1:1/unreachable",
            "callback-secret-0123456789",
            true,
        )));
        let (shared, _commands, store, sqs_deletes, tasks) =
            shared_for_test(registry, StubResponder::default(), None).await;
        let env = envelope_service("m-cb-exhausted", "callback");
        let stream = shared
            .outlet_registry
            .open_stream(
                super::super::stream_open_for(&env),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        let body = CallbackBody::delivered(&env, "local reply".into(), Map::new());

        settle(
            &shared,
            SettleContext {
                envelope: &env,
                receipt: "receipt-3",
                disposition: Disposition::Delete,
                claim: None,
                parent: None,
            },
            stream,
            body,
        )
        .await;

        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 1);
        let key = ContextKey::new("agent-1", "default");
        let loaded = shared.context.load(&key).await.unwrap().context;
        assert_eq!(loaded.messages.len(), 2);
        assert_eq!(loaded.messages[1].text, "local reply");
        let db = store.lock().await;
        assert_eq!(
            db.get("test:gen:m-cb-exhausted")
                .and_then(|h| h.get("status"))
                .map(String::as_str),
            Some("settled")
        );
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn unknown_service_abandons_sqs_and_past_cap_marks_poison_for_dlq() {
        let streams = Streams::memory();
        let registry = OutletRegistry::with_sse(knobs(), streams);
        let calls = Arc::new(AtomicUsize::new(0));
        let (shared, _commands, store, sqs_deletes, tasks) = shared_for_test(
            registry,
            CountingResponder {
                calls: Arc::clone(&calls),
                reply: "never",
            },
            None,
        )
        .await;
        let env = envelope_service("m-unknown-svc", "future-service");

        // Delivery 1: rolling-deploy skew abandons SQS without deleting or marking poison.
        let cancel = CancellationToken::new();
        let hold = super::super::start_hold(&shared, "r-1", &cancel).await;
        run_generation(
            &shared,
            &env,
            &received("r-1", 1),
            hold,
            cancel,
            None,
            std::time::Instant::now(),
        )
        .await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 0);
        assert!(store.lock().await.get("test:gen:m-unknown-svc").is_none());

        // Delivery 9 (past DELIVERY_CAP): marks poison and keeps SQS for DLQ redrive.
        super::super::attempt_inline(&shared, &env, &received("r-9", 9), 9).await;
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 0);
        let db = store.lock().await;
        let rec = db.get("test:gen:m-unknown-svc").expect("poison marked");
        assert_eq!(rec.get("status").map(String::as_str), Some("settled"));
        assert_eq!(rec.get("verdict").map(String::as_str), Some("failed"));
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn known_service_permanent_open_error_marks_poison_and_deletes_immediately() {
        let streams = Streams::memory();
        let registry = OutletRegistry::with_sse(knobs(), streams);
        let calls = Arc::new(AtomicUsize::new(0));
        let (shared, _commands, store, sqs_deletes, tasks) = shared_for_test(
            registry,
            CountingResponder {
                calls: Arc::clone(&calls),
                reply: "never",
            },
            None,
        )
        .await;
        let env = envelope_sse("m-missing-stream", None, Some("missing-outlet-id"));
        let cancel = CancellationToken::new();
        let hold = super::super::start_hold(&shared, "r-miss", &cancel).await;
        run_generation(
            &shared,
            &env,
            &received("r-miss", 1),
            hold,
            cancel,
            None,
            std::time::Instant::now(),
        )
        .await;

        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 1);
        let db = store.lock().await;
        let rec = db.get("test:gen:m-missing-stream").expect("poison marked");
        assert_eq!(rec.get("status").map(String::as_str), Some("settled"));
        assert_eq!(rec.get("verdict").map(String::as_str), Some("failed"));
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn redelivery_short_circuits_settled_status_and_saved_terminal_body() {
        let streams = Streams::memory();
        let outlet_id = streams.register("agent-1", "sub-1", "cli-1").await.unwrap();
        let registry = OutletRegistry::with_sse(knobs(), streams);
        let responder_calls = Arc::new(AtomicUsize::new(0));
        let loader_calls = Arc::new(AtomicUsize::new(0));
        let (shared, _commands, store, sqs_deletes, tasks) = shared_for_test(
            registry,
            CountingResponder {
                calls: Arc::clone(&responder_calls),
                reply: "never",
            },
            Some(Arc::new(CountingUnavailableLoader {
                calls: Arc::clone(&loader_calls),
            })),
        )
        .await;

        let env_settled = envelope_sse("m-already-settled", Some("s1"), Some(&outlet_id));
        store.lock().await.insert(
            "test:gen:m-already-settled".into(),
            HashMap::from([("status".into(), "settled".into())]),
        );
        let cancel = CancellationToken::new();
        let hold = super::super::start_hold(&shared, "r-settled", &cancel).await;
        run_generation(
            &shared,
            &env_settled,
            &received("r-settled", 2),
            hold,
            cancel,
            None,
            std::time::Instant::now(),
        )
        .await;
        assert_eq!(responder_calls.load(Ordering::SeqCst), 0);
        assert_eq!(loader_calls.load(Ordering::SeqCst), 0);
        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 1);
        assert!(
            shared
                .context
                .load(&ContextKey::new("agent-1", "s1"))
                .await
                .unwrap()
                .context
                .messages
                .is_empty()
        );

        let env_resume = envelope_sse("m-resume-body", Some("s2"), Some(&outlet_id));
        let saved = CallbackBody::delivered(&env_resume, "saved reply".into(), Map::new());
        store.lock().await.insert(
            "test:gen:m-resume-body".into(),
            HashMap::from([
                ("status".into(), "settling".into()),
                (
                    "terminalBodyJson".into(),
                    serde_json::to_string(&saved).unwrap(),
                ),
            ]),
        );
        let cancel = CancellationToken::new();
        let hold = super::super::start_hold(&shared, "r-resume", &cancel).await;
        run_generation(
            &shared,
            &env_resume,
            &received("r-resume", 2),
            hold,
            cancel,
            None,
            std::time::Instant::now(),
        )
        .await;
        assert_eq!(responder_calls.load(Ordering::SeqCst), 0);
        assert_eq!(loader_calls.load(Ordering::SeqCst), 0);
        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 2);
        let s2 = shared
            .context
            .load(&ContextKey::new("agent-1", "s2"))
            .await
            .unwrap()
            .context;
        assert_eq!(s2.messages.len(), 2);
        assert_eq!(s2.messages[1].text, "saved reply");
        assert_eq!(
            store
                .lock()
                .await
                .get("test:gen:m-resume-body")
                .and_then(|h| h.get("status"))
                .map(String::as_str),
            Some("settled")
        );
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn context_loader_unavailable_aborts_stream_and_abandons_sqs() {
        let aborted = Arc::new(AtomicUsize::new(0));
        let mut registry = OutletRegistry::new(knobs());
        registry.register(Arc::new(FaultService {
            name: "fault",
            open_err: None,
            finish_err: None,
            settle_on_exhausted: false,
            aborted: Arc::clone(&aborted),
        }));
        let responder_calls = Arc::new(AtomicUsize::new(0));
        let loader_calls = Arc::new(AtomicUsize::new(0));
        let (shared, _commands, _store, sqs_deletes, tasks) = shared_for_test(
            registry,
            CountingResponder {
                calls: Arc::clone(&responder_calls),
                reply: "never",
            },
            Some(Arc::new(CountingUnavailableLoader {
                calls: Arc::clone(&loader_calls),
            })),
        )
        .await;
        let env = envelope_service("m-ctx-down", "fault");
        let cancel = CancellationToken::new();
        let hold = super::super::start_hold(&shared, "r-ctx", &cancel).await;
        run_generation(
            &shared,
            &env,
            &received("r-ctx", 1),
            hold,
            cancel,
            None,
            std::time::Instant::now(),
        )
        .await;

        assert_eq!(loader_calls.load(Ordering::SeqCst), 1);
        assert_eq!(responder_calls.load(Ordering::SeqCst), 0);
        assert_eq!(aborted.load(Ordering::SeqCst), 1);
        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 0);
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn drain_isolates_multiple_sessions_for_same_agent() {
        let streams = Streams::memory();
        let outlet_id = streams.register("agent-1", "sub-1", "cli-1").await.unwrap();
        let registry = OutletRegistry::with_sse(knobs(), streams);
        let calls = Arc::new(AtomicUsize::new(0));
        let (shared, _commands, _store, sqs_deletes, tasks) = shared_for_test(
            registry,
            CountingResponder {
                calls: Arc::clone(&calls),
                reply: "ok",
            },
            None,
        )
        .await;

        // First turn on session A (0 prior messages).
        let env_a1 = envelope_sse("m-a1", Some("sess-a"), Some(&outlet_id));
        let cancel = CancellationToken::new();
        let hold = super::super::start_hold(&shared, "r-a1", &cancel).await;
        run_generation(
            &shared,
            &env_a1,
            &received("r-a1", 1),
            hold,
            cancel,
            None,
            std::time::Instant::now(),
        )
        .await;

        // First turn on session B sees 0 prior messages (isolated from session A).
        let env_b1 = envelope_sse("m-b1", Some("sess-b"), Some(&outlet_id));
        let cancel = CancellationToken::new();
        let hold = super::super::start_hold(&shared, "r-b1", &cancel).await;
        run_generation(
            &shared,
            &env_b1,
            &received("r-b1", 1),
            hold,
            cancel,
            None,
            std::time::Instant::now(),
        )
        .await;

        let a = shared
            .context
            .load(&ContextKey::new("agent-1", "sess-a"))
            .await
            .unwrap()
            .context;
        let b = shared
            .context
            .load(&ContextKey::new("agent-1", "sess-b"))
            .await
            .unwrap()
            .context;
        assert_eq!(a.messages[1].text, "ok:ctx=0");
        assert_eq!(b.messages[1].text, "ok:ctx=0");
        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 2);
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn delivered_settle_persists_durable_generation_usage() {
        let streams = Streams::memory();
        let registry = OutletRegistry::with_sse(knobs(), streams);
        let (mut shared, _cmds, _store, _deletes, tasks) = shared_for_test(
            registry,
            CountingResponder {
                calls: Arc::new(AtomicUsize::new(0)),
                reply: "unused",
            },
            None,
        )
        .await;
        let durable = crate::usage::DurableUsageStore::memory(shared.keys.clone());
        shared.durable_usage = Some(durable.clone());

        let env = envelope_sse("m-durable-1", Some("sess-d"), None);
        let mut extra = Map::new();
        extra.insert(
            "usage".into(),
            json!({
                "inputTokens": 120,
                "outputTokens": 30,
                "totalTokens": 150,
                "cachedInputTokens": 25,
                "costUsd": 0.000246,
                "costEstimated": true
            }),
        );
        extra.insert("toolTurns".into(), json!(2));
        let body = CallbackBody::delivered(&env, "final reply".to_string(), extra);

        resume_post_finish_settle(
            &shared,
            SettleContext {
                envelope: &env,
                receipt: "r-d1",
                disposition: Disposition::Delete,
                claim: None,
                parent: None,
            },
            body,
        )
        .await;

        let saved = durable
            .get(
                "agent-1",
                "m-durable-1",
                tessera_core::types::UsageRecordKind::Generation,
            )
            .await
            .unwrap()
            .expect("delivered settle persists generation UsageRecord");
        assert_eq!(saved.input_tokens, 120);
        assert_eq!(saved.output_tokens, 30);
        assert_eq!(saved.total_tokens, 150);
        assert_eq!(saved.cached_input_tokens, 25);
        assert_eq!(saved.cost_usd, Some(0.000246));
        assert_eq!(saved.cost_nano_usd, Some(246_000));
        assert!(saved.cost_estimated);
        assert_eq!(saved.steps, 3);

        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn agent_prompt_store_error_aborts_stream_and_abandons_sqs() {
        let aborted = Arc::new(AtomicUsize::new(0));
        let mut registry = OutletRegistry::new(knobs());
        registry.register(Arc::new(FaultService {
            name: "fault",
            open_err: None,
            finish_err: None,
            settle_on_exhausted: false,
            aborted: Arc::clone(&aborted),
        }));
        let creds = aws_sdk_dynamodb::config::Credentials::new("test", "test", None, None, "test");
        let ddb_cfg = aws_sdk_dynamodb::Config::builder()
            .behavior_version_latest()
            .region(aws_sdk_dynamodb::config::Region::new("us-east-1"))
            .credentials_provider(creds)
            .endpoint_url("http://127.0.0.1:1")
            .retry_config(aws_sdk_dynamodb::config::retry::RetryConfig::disabled())
            .build();
        let failing_store = crate::agent_prompt::AgentPromptStore::dynamodb(
            aws_sdk_dynamodb::Client::from_conf(ddb_cfg),
            "unused-table",
            Keys::with_prefix("t85-drain:"),
        );
        let gen_config = crate::generation::GenerationConfig {
            effort_default: crate::generation::Effort::High,
            effort_max: crate::generation::Effort::Max,
            max_output_tokens: 3500,
            temperature: 0.9,
            timeout_ms: 60_000,
            idle_timeout_ms: 35_000,
            total_ceiling_ms: 115_000,
            recursion_limit: Some(17),
            compaction_enabled: false,
            compaction_token_threshold: crate::generation::DEFAULT_INLINE_COMPACT_TOKEN_THRESHOLD,
            compaction_keep_messages: crate::generation::DEFAULT_INLINE_COMPACT_KEEP_MESSAGES,
            compaction_summary_target_tokens:
                crate::generation::DEFAULT_INLINE_COMPACT_SUMMARY_TARGET_TOKENS,
            compaction_timeout_ms: crate::generation::DEFAULT_INLINE_COMPACT_TIMEOUT_MS,
            compaction_inference_routing: None,
            has_openrouter_key: true,
            has_isoquant_key: true,
        };
        let responder = crate::drain::GenerationResponder::new(
            crate::generation::Generator::openrouter(crate::generation::OpenRouterConfig::new(
                "sk-or-test",
            )),
            gen_config,
        )
        .with_agent_prompts(failing_store);
        let (shared, _commands, _store, sqs_deletes, tasks) =
            shared_for_test(registry, responder, None).await;
        let env = validate_envelope(
            &json!({
                "v": 1,
                "agentId": "agent-1",
                "interfaceId": "web",
                "botId": "bot-1",
                "prompt": "hi",
                "generationId": "m-prompt-down",
                "queuedAt": "2026-12-20T00:00:00.000Z",
                "outlet": {"service": "fault", "target": {}}
            }),
            &[crate::envelope::InferenceRoute::openrouter(
                "operator/default",
            )],
        )
        .unwrap();
        let cancel = CancellationToken::new();
        let hold = super::super::start_hold(&shared, "r-prompt", &cancel).await;
        run_generation(
            &shared,
            &env,
            &received("r-prompt", 1),
            hold,
            cancel,
            None,
            std::time::Instant::now(),
        )
        .await;

        assert_eq!(aborted.load(Ordering::SeqCst), 1);
        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 0);
        for task in tasks {
            task.abort();
        }
    }
}
