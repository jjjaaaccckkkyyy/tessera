use std::collections::HashMap;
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

enum SinkOp {
    Send(OutletEvent),
    Flush,
}

struct PumpState {
    control_rx: oneshot::Receiver<ControlCmd>,
    knobs: StreamKnobs,
    cancel: CancellationToken,
    deferred_finish: Option<(
        CallbackBody,
        oneshot::Sender<Result<TerminalReceipt, OutletError>>,
    )>,
    flush_deadline: Option<tokio::time::Instant>,
}

impl PumpState {
    async fn drive_sink_op(&mut self, sink: &mut dyn OutletSink, op: SinkOp) -> Step {
        let (op_name, fut) = match op {
            SinkOp::Send(ev) => ("send", sink.send(ev)),
            SinkOp::Flush => ("flush", sink.flush()),
        };
        tokio::pin!(fut);
        loop {
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Step::Cancelled,
                cmd = &mut self.control_rx, if self.deferred_finish.is_none() => {
                    match cmd {
                        Ok(ControlCmd::Finish { body, reply }) => {
                            // Let the active send or flush finish rather than dropping it mid-frame.
                            self.deferred_finish = Some((body, reply));
                            self.flush_deadline =
                                Some(tokio::time::Instant::now() + self.knobs.flush_timeout);
                        }
                        Ok(ControlCmd::Abort { done }) => return Step::Abort(Some(done)),
                        Err(_) => return Step::Abort(None),
                    }
                }
                res = &mut fut => {
                    if let Err(err) = res {
                        log::warn!(error:% = err, op = op_name; "outlet intermediate frame send failed");
                    }
                    return if self.deferred_finish.is_some() {
                        Step::Finish
                    } else {
                        Step::Done
                    };
                }
            }
        }
    }
}

async fn pump_loop(
    mut sink: Box<dyn OutletSink>,
    mut event_rx: mpsc::Receiver<OutletEvent>,
    control_rx: oneshot::Receiver<ControlCmd>,
    knobs: StreamKnobs,
    cancel: CancellationToken,
    dropped: Arc<AtomicU64>,
) {
    let mut state = PumpState {
        control_rx,
        knobs,
        cancel,
        deferred_finish: None,
        flush_deadline: None,
    };
    let mut event_rx_closed = false;

    let finish_cmd = loop {
        let next_flush = sink.next_flush_deadline();
        let sleep_flush = async move {
            match next_flush {
                Some(deadline) => tokio::time::sleep_until(deadline).await,
                None => std::future::pending().await,
            }
        };
        let op = tokio::select! {
            biased;
            () = state.cancel.cancelled() => {
                cancel_stream(sink, None).await;
                return;
            }
            cmd = &mut state.control_rx => {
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
            () = sleep_flush, if next_flush.is_some() => SinkOp::Flush,
            maybe = event_rx.recv(), if !event_rx_closed => match maybe {
                Some(ev) => SinkOp::Send(ev),
                None => {
                    // Keep looping so any armed coalescing deadline still flushes.
                    event_rx_closed = true;
                    continue;
                }
            },
        };
        match state.drive_sink_op(&mut *sink, op).await {
            Step::Done => {}
            Step::Finish => break state.deferred_finish.take(),
            Step::Abort(done) => {
                abort_with_ack(sink, done).await;
                return;
            }
            Step::Cancelled => {
                let reply = state.deferred_finish.take().map(|(_, reply)| reply);
                cancel_stream(sink, reply).await;
                return;
            }
        }
    };

    let PumpState {
        knobs,
        cancel,
        flush_deadline,
        ..
    } = state;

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
            sink.discard_pending();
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

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::Duration;

    use tokio::time::Instant;

    use super::*;
    use crate::outlet::{BoxFuture, Outcome};

    #[derive(Clone, Default)]
    struct PendingProbeState {
        pending: bool,
        flushes: usize,
        discards: usize,
        saw_pending_in_finish: bool,
        send_delay: Duration,
        pending_window: Duration,
    }

    struct PendingProbeSink {
        state: Arc<Mutex<PendingProbeState>>,
        deadline: Option<Instant>,
    }

    impl OutletSink for PendingProbeSink {
        fn send<'a>(&'a mut self, _event: OutletEvent) -> BoxFuture<'a, Result<(), OutletError>> {
            Box::pin(async move {
                let (send_delay, pending_window) = {
                    let s = self.state.lock().unwrap();
                    (s.send_delay, s.pending_window)
                };
                if !send_delay.is_zero() {
                    tokio::time::sleep(send_delay).await;
                }
                self.state.lock().unwrap().pending = true;
                self.deadline = Some(Instant::now() + pending_window);
                Ok(())
            })
        }

        fn next_flush_deadline(&self) -> Option<Instant> {
            self.deadline
        }

        fn flush<'a>(&'a mut self) -> BoxFuture<'a, Result<(), OutletError>> {
            Box::pin(async move {
                let mut s = self.state.lock().unwrap();
                s.pending = false;
                s.flushes += 1;
                self.deadline = None;
                Ok(())
            })
        }

        fn discard_pending(&mut self) {
            let mut s = self.state.lock().unwrap();
            s.pending = false;
            s.discards += 1;
            self.deadline = None;
        }

        fn finish<'a>(
            &'a mut self,
            _body: &'a CallbackBody,
        ) -> BoxFuture<'a, Result<TerminalReceipt, OutletError>> {
            Box::pin(async move {
                let mut s = self.state.lock().unwrap();
                if s.pending {
                    s.saw_pending_in_finish = true;
                    s.pending = false;
                    self.deadline = None;
                }
                Ok(TerminalReceipt {
                    canonical: None,
                    external_id: None,
                    dropped_events: 0,
                    terminal_attempts: 1,
                })
            })
        }
    }

    fn test_body() -> CallbackBody {
        CallbackBody {
            v: 1,
            agent_id: "a".into(),
            interface_id: "i".into(),
            generation_id: "g".into(),
            outcome: Outcome::Delivered,
            reply_text: Some("ok".into()),
            error: None,
            extra: serde_json::Map::new(),
        }
    }

    #[tokio::test]
    async fn pump_loop_flushes_pending_deadline_after_event_rx_closes() {
        let state = Arc::new(Mutex::new(PendingProbeState {
            pending_window: Duration::from_millis(25),
            ..Default::default()
        }));
        let sink = Box::new(PendingProbeSink {
            state: Arc::clone(&state),
            deadline: None,
        });
        let (event_tx, event_rx) = mpsc::channel(4);
        let (control_tx, control_rx) = oneshot::channel();
        let dropped = Arc::new(AtomicU64::new(0));
        let task = tokio::spawn(pump_loop(
            sink,
            event_rx,
            control_rx,
            StreamKnobs::default(),
            CancellationToken::new(),
            Arc::clone(&dropped),
        ));

        event_tx
            .send(OutletEvent::Delta("tail".into()))
            .await
            .unwrap();
        // Close event_rx before finish() while the coalescing deadline is still armed.
        drop(event_tx);

        tokio::time::sleep(Duration::from_millis(100)).await;
        let flushes = state.lock().unwrap().flushes;
        let _ = control_tx.send(ControlCmd::Abort {
            done: oneshot::channel().0,
        });
        let _ = task.await;
        assert_eq!(
            flushes, 1,
            "pending deadline must flush even after event_rx closes"
        );
    }

    #[tokio::test]
    async fn pump_loop_discards_pending_when_flush_timeout_expires() {
        let state = Arc::new(Mutex::new(PendingProbeState {
            send_delay: Duration::from_millis(60),
            pending_window: Duration::from_secs(5),
            ..Default::default()
        }));
        let sink = Box::new(PendingProbeSink {
            state: Arc::clone(&state),
            deadline: None,
        });
        let (event_tx, event_rx) = mpsc::channel(4);
        let (control_tx, control_rx) = oneshot::channel();
        let dropped = Arc::new(AtomicU64::new(0));
        let knobs = StreamKnobs {
            flush_timeout: Duration::from_millis(15),
            ..Default::default()
        };
        let task = tokio::spawn(pump_loop(
            sink,
            event_rx,
            control_rx,
            knobs,
            CancellationToken::new(),
            Arc::clone(&dropped),
        ));

        event_tx
            .send(OutletEvent::Delta("slow".into()))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        let (reply_tx, reply_rx) = oneshot::channel();
        control_tx
            .send(ControlCmd::Finish {
                body: test_body(),
                reply: reply_tx,
            })
            .ok()
            .expect("pump loop alive");
        let _ = reply_rx.await.unwrap().unwrap();
        task.await.unwrap();
        drop(event_tx);

        let s = state.lock().unwrap();
        assert_eq!(dropped.load(Ordering::Relaxed), 1);
        assert_eq!(s.discards, 1);
        assert!(
            !s.saw_pending_in_finish,
            "expired flush_timeout must discard pending before calling finish()"
        );
    }
}
