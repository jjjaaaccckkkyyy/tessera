use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tessera_transport::Streams;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::{
    CallbackBody, OutletCapabilities, OutletCatalog, OutletError, OutletEvent, OutletService,
    OutletSink, OutletTarget, SseService, StreamKnobs, StreamOpen, TerminalReceipt,
};

/// Cheap cloneable sync emitter passed into `FnMut(Delta)` and `PlanHook::on_tool_round(&self)`.
#[derive(Clone)]
pub struct OutletEmitter {
    tx: mpsc::Sender<OutletEvent>,
    report_plan: bool,
    closed: Arc<AtomicBool>,
    dropped: Arc<AtomicU64>,
}

impl OutletEmitter {
    /// Non-blocking, infallible, strict-FIFO emission. Drops intermediate frames on full
    /// bounded queue rather than stalling generation or tripping the idle watchdog.
    pub fn emit(&self, event: OutletEvent) {
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        if matches!(event, OutletEvent::Plan(_)) && !self.report_plan {
            return;
        }
        match self.tx.try_send(event) {
            Ok(()) | Err(TrySendError::Closed(_)) => {}
            Err(TrySendError::Full(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub fn dropped_events(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    pub fn report_plan_enabled(&self) -> bool {
        self.report_plan
    }
}

enum ControlCmd {
    Finish {
        body: CallbackBody,
        reply: oneshot::Sender<Result<TerminalReceipt, OutletError>>,
    },
    Abort {
        done: oneshot::Sender<()>,
    },
}

/// Deep concrete per-attempt stream handle owned by Drain.
/// Consuming `finish(self, ...)` prevents post-terminal double-finish at compile time.
pub struct OutletStream {
    emitter: OutletEmitter,
    control_tx: Option<oneshot::Sender<ControlCmd>>,
    dropped: Arc<AtomicU64>,
}

impl OutletStream {
    pub fn emitter(&self) -> OutletEmitter {
        self.emitter.clone()
    }

    pub async fn finish(mut self, body: CallbackBody) -> Result<TerminalReceipt, OutletError> {
        self.emitter.closed.store(true, Ordering::Release);
        let Some(control_tx) = self.control_tx.take() else {
            return Err(OutletError::Cancelled);
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if control_tx
            .send(ControlCmd::Finish {
                body,
                reply: reply_tx,
            })
            .is_err()
        {
            return Err(OutletError::Cancelled);
        }
        match reply_rx.await {
            Ok(Ok(mut receipt)) => {
                receipt.dropped_events = self.dropped.load(Ordering::Relaxed);
                Ok(receipt)
            }
            Ok(Err(err)) => Err(err),
            Err(_) => Err(OutletError::Cancelled),
        }
    }

    pub async fn abort(mut self) {
        self.emitter.closed.store(true, Ordering::Release);
        if let Some(control_tx) = self.control_tx.take() {
            let (done_tx, done_rx) = oneshot::channel();
            if control_tx.send(ControlCmd::Abort { done: done_tx }).is_ok() {
                let _ = done_rx.await;
            }
        }
    }
}

impl Drop for OutletStream {
    fn drop(&mut self) {
        self.emitter.closed.store(true, Ordering::Release);
        if let Some(control_tx) = self.control_tx.take() {
            let (done_tx, _done_rx) = oneshot::channel();
            let _ = control_tx.send(ControlCmd::Abort { done: done_tx });
        }
    }
}

async fn cancel_stream(
    sink: Box<dyn OutletSink>,
    reply: Option<oneshot::Sender<Result<TerminalReceipt, OutletError>>>,
) {
    sink.abort().await;
    if let Some(reply) = reply {
        let _ = reply.send(Err(OutletError::Cancelled));
    }
}

async fn abort_with_ack(sink: Box<dyn OutletSink>, done: Option<oneshot::Sender<()>>) {
    sink.abort().await;
    if let Some(done) = done {
        let _ = done.send(());
    }
}

enum Step {
    Done,
    Finish,
    Abort(Option<oneshot::Sender<()>>),
    Cancelled,
}

#[allow(clippy::too_many_arguments)]
async fn drive_sink_step(
    fut: impl Future<Output = Result<(), OutletError>>,
    cancel: &CancellationToken,
    control_rx: &mut oneshot::Receiver<ControlCmd>,
    deferred_finish: &mut Option<(
        CallbackBody,
        oneshot::Sender<Result<TerminalReceipt, OutletError>>,
    )>,
    flush_deadline: &mut Option<tokio::time::Instant>,
    knobs: &StreamKnobs,
    op: &'static str,
) -> Step {
    tokio::pin!(fut);
    loop {
        tokio::select! {
            biased;
            () = cancel.cancelled() => return Step::Cancelled,
            cmd = &mut *control_rx, if deferred_finish.is_none() => {
                match cmd {
                    Ok(ControlCmd::Finish { body, reply }) => {
                        // Let the active send or flush finish rather than dropping it mid-frame.
                        *deferred_finish = Some((body, reply));
                        *flush_deadline = Some(tokio::time::Instant::now() + knobs.flush_timeout);
                    }
                    Ok(ControlCmd::Abort { done }) => return Step::Abort(Some(done)),
                    Err(_) => return Step::Abort(None),
                }
            }
            res = &mut fut => {
                if let Err(err) = res {
                    log::warn!(error:% = err, op; "outlet intermediate frame send failed");
                }
                return if deferred_finish.is_some() { Step::Finish } else { Step::Done };
            }
        }
    }
}

async fn pump_loop(
    mut sink: Box<dyn OutletSink>,
    mut event_rx: mpsc::Receiver<OutletEvent>,
    mut control_rx: oneshot::Receiver<ControlCmd>,
    knobs: StreamKnobs,
    cancel: CancellationToken,
    dropped: Arc<AtomicU64>,
) {
    let mut deferred_finish: Option<(
        CallbackBody,
        oneshot::Sender<Result<TerminalReceipt, OutletError>>,
    )> = None;
    let mut flush_deadline: Option<tokio::time::Instant> = None;

    let finish_cmd = loop {
        let next_flush = sink.next_flush_deadline();
        let sleep_flush = async move {
            match next_flush {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                cancel_stream(sink, None).await;
                return;
            }
            cmd = &mut control_rx => {
                match cmd {
                    Ok(ControlCmd::Finish { body, reply }) => break Some((body, reply)),
                    Ok(ControlCmd::Abort { done }) => {
                        abort_with_ack(sink, Some(done)).await;
                        return;
                    }
                    Err(_) => {
                        abort_with_ack(sink, None).await;
                        return;
                    }
                }
            }
            () = sleep_flush, if next_flush.is_some() => {
                let step = drive_sink_step(
                    sink.flush(),
                    &cancel,
                    &mut control_rx,
                    &mut deferred_finish,
                    &mut flush_deadline,
                    &knobs,
                    "flush",
                )
                .await;
                match step {
                    Step::Done => {}
                    Step::Finish => break deferred_finish.take(),
                    Step::Abort(done) => {
                        abort_with_ack(sink, done).await;
                        return;
                    }
                    Step::Cancelled => {
                        let reply = deferred_finish.take().map(|(_, reply)| reply);
                        cancel_stream(sink, reply).await;
                        return;
                    }
                }
            }
            maybe = event_rx.recv() => {
                match maybe {
                    Some(ev) => {
                        let step = drive_sink_step(
                            sink.send(ev),
                            &cancel,
                            &mut control_rx,
                            &mut deferred_finish,
                            &mut flush_deadline,
                            &knobs,
                            "send",
                        )
                        .await;
                        match step {
                            Step::Done => {}
                            Step::Finish => break deferred_finish.take(),
                            Step::Abort(done) => {
                                abort_with_ack(sink, done).await;
                                return;
                            }
                            Step::Cancelled => {
                                let reply = deferred_finish.take().map(|(_, reply)| reply);
                                cancel_stream(sink, reply).await;
                                return;
                            }
                        }
                    }
                    None => {
                        tokio::select! {
                            biased;
                            () = cancel.cancelled() => {
                                cancel_stream(sink, None).await;
                                return;
                            }
                            cmd = &mut control_rx => match cmd {
                                Ok(ControlCmd::Finish { body, reply }) => break Some((body, reply)),
                                Ok(ControlCmd::Abort { done }) => {
                                    abort_with_ack(sink, Some(done)).await;
                                    return;
                                }
                                Err(_) => {
                                    abort_with_ack(sink, None).await;
                                    return;
                                }
                            }
                        }
                    }
                }
            }
        }
    };

    let Some((body, reply)) = finish_cmd else {
        return;
    };

    let flush_deadline =
        flush_deadline.unwrap_or_else(|| tokio::time::Instant::now() + knobs.flush_timeout);
    while let Ok(ev) = event_rx.try_recv() {
        // Check the deadline before starting each send so no queued write is cancelled mid-frame.
        if tokio::time::Instant::now() >= flush_deadline {
            dropped.fetch_add(1, Ordering::Relaxed);
            break;
        }
        tokio::select! {
            biased;
            () = cancel.cancelled() => {
                cancel_stream(sink, Some(reply)).await;
                return;
            }
            res = sink.send(ev) => {
                if let Err(err) = res {
                    log::warn!(error:% = err; "outlet intermediate frame send failed during flush");
                }
            }
        }
    }
    while event_rx.try_recv().is_ok() {
        dropped.fetch_add(1, Ordering::Relaxed);
    }
    if sink.next_flush_deadline().is_some() {
        if tokio::time::Instant::now() >= flush_deadline {
            dropped.fetch_add(1, Ordering::Relaxed);
        } else {
            tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    cancel_stream(sink, Some(reply)).await;
                    return;
                }
                res = sink.flush() => {
                    if let Err(err) = res {
                        log::warn!(error:% = err; "outlet intermediate buffer flush failed");
                    }
                }
            }
        }
    }

    let attempts = knobs.attempts.max(1);
    let mut last = String::new();
    for attempt in 1..=attempts {
        if cancel.is_cancelled() {
            cancel_stream(sink, Some(reply)).await;
            return;
        }
        let step = tokio::select! {
            biased;
            () = cancel.cancelled() => {
                cancel_stream(sink, Some(reply)).await;
                return;
            }
            r = tokio::time::timeout(knobs.attempt_timeout, sink.finish(&body)) => r,
        };
        match step {
            Ok(Ok(mut receipt)) => {
                receipt.terminal_attempts = attempt;
                let _ = reply.send(Ok(receipt));
                return;
            }
            Ok(Err(OutletError::Cancelled)) => {
                cancel_stream(sink, Some(reply)).await;
                return;
            }
            Ok(Err(err))
                if err.is_permanent() || matches!(err, OutletError::UnknownService { .. }) =>
            {
                let _ = reply.send(Err(err));
                return;
            }
            Ok(Err(err)) => {
                last = err.to_string();
            }
            Err(_) => {
                last = format!(
                    "outlet finish timed out after {} ms",
                    knobs.attempt_timeout.as_millis()
                );
            }
        }
        if attempt < attempts {
            let shift = (attempt - 1).min(30);
            let backoff = knobs.backoff_base.saturating_mul(1u32 << shift);
            tokio::select! {
                biased;
                () = cancel.cancelled() => {
                    cancel_stream(sink, Some(reply)).await;
                    return;
                }
                () = tokio::time::sleep(backoff) => {}
            }
        }
    }
    let _ = reply.send(Err(OutletError::Exhausted { attempts, last }));
}

/// Operator-owned registry of drop-in `OutletService` implementations.
pub struct OutletRegistry {
    services: HashMap<String, Arc<dyn OutletService>>,
    knobs: StreamKnobs,
}

impl std::fmt::Debug for OutletRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutletRegistry")
            .field("services", &self.services.keys().collect::<Vec<_>>())
            .field("knobs", &self.knobs)
            .finish()
    }
}

impl OutletRegistry {
    pub fn new(knobs: StreamKnobs) -> Self {
        Self {
            services: HashMap::new(),
            knobs,
        }
    }

    pub fn with_sse(knobs: StreamKnobs, streams: Streams) -> Self {
        let mut registry = Self::new(knobs);
        registry.register(Arc::new(SseService::new(streams)));
        registry
    }

    pub fn register(&mut self, service: Arc<dyn OutletService>) {
        self.services.insert(service.name().to_owned(), service);
    }

    pub fn capabilities(&self, service: &str) -> Option<OutletCapabilities> {
        self.services.get(service).map(|svc| svc.capabilities())
    }

    pub fn contains(&self, service: &str) -> bool {
        self.services.contains_key(service)
    }

    pub fn knobs(&self) -> &StreamKnobs {
        &self.knobs
    }

    pub fn catalog(&self) -> OutletCatalog {
        OutletCatalog::from_registry(self)
    }

    pub(crate) fn services(&self) -> impl Iterator<Item = (&str, &Arc<dyn OutletService>)> {
        self.services.iter().map(|(k, v)| (k.as_str(), v))
    }

    pub fn validate_target(&self, target: &OutletTarget) -> Result<(), OutletError> {
        let svc =
            self.services
                .get(&target.service)
                .ok_or_else(|| OutletError::UnknownService {
                    service: target.service.clone(),
                })?;
        svc.validate_target(target)
    }

    pub async fn open_stream(
        &self,
        open: StreamOpen,
        cancel: CancellationToken,
    ) -> Result<OutletStream, OutletError> {
        let svc =
            self.services
                .get(&open.target.service)
                .ok_or_else(|| OutletError::UnknownService {
                    service: open.target.service.clone(),
                })?;
        svc.validate_target(&open.target)?;
        if cancel.is_cancelled() {
            return Err(OutletError::Cancelled);
        }
        let sink = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(OutletError::Cancelled),
            res = svc.open_sink(&open) => res?,
        };
        let (tx, rx) = mpsc::channel(self.knobs.channel_capacity.max(1));
        let (control_tx, control_rx) = oneshot::channel();
        let dropped = Arc::new(AtomicU64::new(0));
        let closed = Arc::new(AtomicBool::new(false));
        let emitter = OutletEmitter {
            tx,
            report_plan: self.knobs.effective_report_plan(open.envelope_report_plan),
            closed,
            dropped: Arc::clone(&dropped),
        };
        tokio::spawn(pump_loop(
            sink,
            rx,
            control_rx,
            self.knobs.clone(),
            cancel,
            Arc::clone(&dropped),
        ));
        Ok(OutletStream {
            emitter,
            control_tx: Some(control_tx),
            dropped,
        })
    }
}
