//! Settlement of one received message, in this order:
//!
//! 1. The record's `settling` status, before the outlet ladder: a redelivery
//!    that lands while the outlet, the context append, or the marks MULTI is
//!    still running loses its register to the task guards instead of
//!    reviving the entry.
//! 2. Outlet delivery. In streaming mode, publishes the terminal `"reply"`
//!    event to the registered SSE stream with timeout/retry before context
//!    append and settle marks: a failed SSE write returns early leaving the
//!    SQS message for redelivery, and a retried settle converges on the
//!    original stored reply when `publish` returns a prior event id. In local
//!    callback mode, an exhausted outlet logs "reply lost" and the settle goes
//!    on: a duplicate generation is worse than a lost reply.
//! 3. The context append, for delivered outcomes only: the human text plus
//!    the AI reply, atomically, with a refreshed idle TTL. A failed append
//!    leaves the message for redelivery; failed, stale, and cap-exceeded
//!    settles skip this step and never touch the store.
//! 4. The marks `MULTI`: settled status, steering clear, task retirement,
//!    and the record TTL refresh, atomically.
//! 5. SQS `DeleteMessage`, last, so a crash mid-settle redelivers to an
//!    idempotent receiver instead of losing the outcome. Delivery-cap
//!    settles skip it so the queue-side redrive moves the message to the DLQ.
//! 6. Compaction, for delivered outcomes only: when the store grew past the
//!    cap, one inference folds the dropped prefix into a fresh summary and
//!    the rewrite trims the messages back under the cap.

use super::Claim;
use crate::envelope::Envelope;
use crate::keys::Keys;
use crate::outlet::{CallbackBody, Outcome};
use crate::record::{
    GENERATION_RECORD_SETTLED_AT_FIELD, GENERATION_RECORD_SETTLED_STATUS,
    GENERATION_RECORD_STATUS_FIELD, GENERATION_RECORD_STEERING_COUNT_FIELD,
    GENERATION_RECORD_STEERING_JSON_FIELD, GENERATION_RECORD_VERDICT_FIELD,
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
    let message_id = envelope.message_id();
    let agent_id = envelope.agent_id();
    let record = keys.generation_record(message_id);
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
        .arg(message_id)
        .ignore()
        .cmd("DEL")
        .arg(keys.task_entry(agent_id, message_id))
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
pub fn clear_stale_steering_marks(keys: &crate::keys::Keys, message_id: &str) -> redis::Pipeline {
    let record = keys.generation_record(message_id);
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

pub(super) async fn settle<R: Responder>(
    shared: &Shared<R>,
    envelope: &Envelope,
    body: CallbackBody,
    receipt: &str,
    disposition: Disposition,
    claim: Option<&Claim>,
    parent: Option<&opentelemetry::trace::SpanContext>,
) {
    // The list-versus-settle race closes here: from this write until the
    // settle MULTI below confirms, the registry refuses late task writes
    // and the live list skips this push. The write carries the record TTL
    // in the same MULTI — a first-delivery settle can create the record
    // here, and a crash between two separate writes would strand it without
    // expiry. A write failure leaves the message for redelivery.
    let record = shared.keys.generation_record(envelope.message_id());
    let mut settling = redis::pipe();
    settling
        .atomic()
        .cmd("HSET")
        .arg(&record)
        .arg(crate::record::GENERATION_RECORD_STATUS_FIELD)
        .arg(crate::record::GENERATION_RECORD_SETTLING_STATUS)
        .ignore()
        .cmd("EXPIRE")
        .arg(&record)
        .arg(shared.knobs.record_ttl_seconds)
        .ignore();
    if let Err(error) = settling.query_async::<()>(&mut shared.redis.clone()).await {
        log::error!(error:%; "settling MULTI failed — message left for redelivery");
        return;
    }
    log::debug!(stage = "settling_marked", outcome:? = body.outcome; "settle stage completed");
    let body = match shared
        .outlet
        .deliver(&body, envelope.outlet_id(), envelope.reply_to().as_ref())
        .await
    {
        Ok(canonical) => {
            log::debug!(stage = "outlet_delivered", outlet_id = envelope.outlet_id().unwrap_or(""), outcome:? = canonical.outcome; "settle stage completed");
            canonical
        }
        Err(error) => {
            if shared.outlet.is_streaming() {
                log::error!(
                    outcome:? = body.outcome,
                    error:%;
                    "streaming outlet failed — message left for redelivery"
                );
                return;
            }
            log::error!(outcome:? = body.outcome, error:%; "outlet exhausted — reply lost");
            body
        }
    };
    // Only settled delivered pairs reach the store: the human text plus the
    // AI reply, appended before the marks MULTI so a failed append leaves the
    // message for redelivery instead of settling a history gap. Failed,
    // stale, and cap-exceeded settles never touch the store.
    if let Err(error) = crate::context::append_settled_pair(&shared.context, envelope, &body).await
    {
        log::error!(error:%; "context append failed — message left for redelivery");
        return;
    }
    log::debug!(stage = "context_appended"; "settle stage completed");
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
        // The object goes before the SQS delete; the cap settle keeps both
        // with the pointer for the DLQ audit copy.
        if let Some(claim) = claim {
            super::delete_claim(claim, envelope.message_id()).await;
        }
        shared.delete(receipt).await;
    }
    // Compaction runs after the settle completed: the outcome is already
    // durable, so a compaction failure only logs and the next over-cap
    // settle retries. Only delivered outcomes can push the store over the
    // cap; everything else skips inside the compactor.
    if let Some(compactor) = &shared.compactor {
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
    use std::collections::HashSet;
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
    use crate::context::ContextStore;
    use crate::drain::{DrainKnobs, StubResponder};
    use crate::envelope::{InferenceRoute, validate_envelope};
    use crate::outlet::{Outlet, OutletConfig};
    use crate::sqs::SqsFabric;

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

    async fn start_fake_redis() -> (
        redis::aio::ConnectionManager,
        Arc<Mutex<Vec<Vec<String>>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let commands: Arc<Mutex<Vec<Vec<String>>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&commands);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let recorded = Arc::clone(&recorded);
                tokio::spawn(async move {
                    let (read_half, mut write_half) = stream.into_split();
                    let mut reader = BufReader::new(read_half);
                    let mut in_multi = false;
                    let mut queued: Vec<String> = Vec::new();
                    while let Some(cmd) = read_resp_command(&mut reader).await {
                        let name = cmd
                            .first()
                            .map(|s| s.to_ascii_uppercase())
                            .unwrap_or_default();
                        recorded.lock().await.push(cmd);
                        if in_multi {
                            if name == "EXEC" {
                                in_multi = false;
                                let mut reply = format!("*{}\r\n", queued.len());
                                for q in queued.drain(..) {
                                    if q == "HMGET" {
                                        reply.push_str("*1\r\n$-1\r\n");
                                    } else {
                                        reply.push_str(":1\r\n");
                                    }
                                }
                                let _ = write_half.write_all(reply.as_bytes()).await;
                            } else {
                                queued.push(name);
                                let _ = write_half.write_all(b"+QUEUED\r\n").await;
                            }
                            continue;
                        }
                        let response = match name.as_str() {
                            "HELLO" => "-ERR unknown command 'HELLO'\r\n",
                            "PING" => "+PONG\r\n",
                            "MULTI" => {
                                in_multi = true;
                                "+OK\r\n"
                            }
                            _ => "+OK\r\n",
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
        (manager, commands, task)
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

    async fn shared_for_test(
        outlet: Outlet,
    ) -> (
        Shared<StubResponder>,
        Arc<Mutex<Vec<Vec<String>>>>,
        Arc<AtomicUsize>,
        Vec<tokio::task::JoinHandle<()>>,
    ) {
        let (redis, commands, redis_task) = start_fake_redis().await;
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
        let shared = Shared {
            redis,
            keys,
            extender: Arc::new(fabric.clone()),
            fabric,
            outlet,
            responder: StubResponder::default(),
            default_route: vec![InferenceRoute::openrouter("a/b")],
            store: None,
            usage: None,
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
            context,
            cancel: CancellationToken::new(),
            unsettled: Arc::new(Mutex::new(HashSet::new())),
        };
        (shared, commands, sqs_deletes, vec![redis_task, sqs_task])
    }

    fn streaming_config() -> OutletConfig {
        OutletConfig {
            callback_url: String::new(),
            callback_secret: String::new(),
            attempts: 2,
            attempt_timeout: Duration::from_millis(250),
            backoff_base: Duration::from_millis(10),
            report_plan_enabled: true,
        }
    }

    fn envelope_with_outlet(message_id: &str, outlet_id: Option<&str>) -> Envelope {
        let mut wire = json!({
            "v": 1,
            "agentId": "agent-1",
            "interfaceId": "web",
            "messageText": "hello",
            "messageId": message_id,
            "triage": {"confidence": 1, "gate": 0.5, "questions": []},
            "queuedAt": "2026-11-20T00:00:00.000Z"
        });
        if let Some(id) = outlet_id {
            wire["outletId"] = json!(id);
        }
        validate_envelope(&wire, &[InferenceRoute::openrouter("a/b")]).unwrap()
    }

    #[tokio::test]
    async fn failed_sse_write_returns_early_leaving_sqs_for_redelivery() {
        let streams = Streams::memory();
        let outlet = Outlet::streaming(streaming_config(), streams);
        let (shared, commands, sqs_deletes, tasks) = shared_for_test(outlet).await;
        let env = envelope_with_outlet("m-fail-sse", Some("unregistered-outlet-id"));
        let body = CallbackBody::delivered(&env, "answer".into(), Map::new());

        settle(
            &shared,
            &env,
            body,
            "receipt-1",
            Disposition::Delete,
            None,
            None,
        )
        .await;

        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 0);
        let loaded = shared.context.load("agent-1", "web").await.unwrap();
        assert!(loaded.messages.is_empty());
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
    async fn retried_settlement_converges_on_original_stored_reply() {
        let streams = Streams::memory();
        let outlet_id = streams.register("agent-1", "sub-1", "cli-1").await.unwrap();
        let outlet = Outlet::streaming(streaming_config(), streams.clone());
        let env = envelope_with_outlet("m-retry-sse", Some(&outlet_id));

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

        // Redelivery runs settle with a divergent reply (even a different outcome).
        let (shared, commands, sqs_deletes, tasks) = shared_for_test(outlet).await;
        let divergent = CallbackBody::failed(&env, "divergent late failure");
        settle(
            &shared,
            &env,
            divergent,
            "receipt-2",
            Disposition::Delete,
            None,
            None,
        )
        .await;

        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 1);
        let loaded = shared.context.load("agent-1", "web").await.unwrap();
        assert_eq!(loaded.messages.len(), 2);
        assert_eq!(loaded.messages[0].text, "hello");
        assert_eq!(loaded.messages[1].text, "original stored reply");

        let cmds = commands.lock().await;
        assert!(cmds.iter().any(|c| {
            c.first().is_some_and(|op| op.eq_ignore_ascii_case("HSET"))
                && c.windows(2).any(|w| w == ["verdict", "accomplished"])
        }));
        for task in tasks {
            task.abort();
        }
    }

    #[tokio::test]
    async fn callback_mode_exhausted_still_settles_and_deletes() {
        let outlet = Outlet::new(OutletConfig {
            callback_url: "http://127.0.0.1:1/unreachable".into(),
            callback_secret: "callback-secret-0123456789".into(),
            attempts: 1,
            attempt_timeout: Duration::from_millis(100),
            backoff_base: Duration::from_millis(10),
            report_plan_enabled: true,
        });
        let (shared, commands, sqs_deletes, tasks) = shared_for_test(outlet).await;
        let env = envelope_with_outlet("m-cb-exhausted", None);
        let body = CallbackBody::delivered(&env, "local reply".into(), Map::new());

        settle(
            &shared,
            &env,
            body,
            "receipt-3",
            Disposition::Delete,
            None,
            None,
        )
        .await;

        assert_eq!(sqs_deletes.load(Ordering::SeqCst), 1);
        let loaded = shared.context.load("agent-1", "web").await.unwrap();
        assert_eq!(loaded.messages.len(), 2);
        assert_eq!(loaded.messages[1].text, "local reply");
        let cmds = commands.lock().await;
        assert!(cmds.iter().any(|c| {
            c.first().is_some_and(|op| op.eq_ignore_ascii_case("HSET"))
                && c.iter().any(|arg| arg == "settled")
        }));
        for task in tasks {
            task.abort();
        }
    }
}
