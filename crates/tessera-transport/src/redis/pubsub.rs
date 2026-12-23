use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Mutex;
use std::time::Duration;

use futures::StreamExt as _;
use redis::aio::{PubSubSink, PubSubStream};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::{LiveSignal, LiveSubscription};

const BROADCAST_CAPACITY: usize = 256;
const RECONNECT_BASE_DELAY: Duration = Duration::from_millis(50);
const RECONNECT_MAX_DELAY: Duration = Duration::from_secs(2);
const PUBSUB_IO_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) struct PubSubMux {
    client: redis::Client,
    sender: Mutex<Option<mpsc::UnboundedSender<MuxCommand>>>,
}

impl PubSubMux {
    pub(crate) fn new(client: redis::Client) -> Self {
        Self {
            client,
            sender: Mutex::new(None),
        }
    }

    fn sender(&self) -> mpsc::UnboundedSender<MuxCommand> {
        let mut guard = self.sender.lock().expect("pubsub mux lock poisoned");
        if let Some(tx) = guard.as_ref()
            && !tx.is_closed()
        {
            return tx.clone();
        }
        let (tx, rx) = mpsc::unbounded_channel();
        let client = self.client.clone();
        tokio::spawn(run_mux(client, rx));
        *guard = Some(tx.clone());
        tx
    }

    pub(crate) async fn subscribe(&self, channel: String) -> anyhow::Result<LiveSubscription> {
        let tx = self.sender();
        let (ack_tx, ack_rx) = oneshot::channel();
        tx.send(MuxCommand::Subscribe {
            channel: channel.clone(),
            ack: ack_tx,
        })
        .map_err(|_| anyhow::anyhow!("redis pubsub mux closed"))?;
        let (entry_id, rx) = ack_rx
            .await
            .map_err(|_| anyhow::anyhow!("redis pubsub mux dropped subscribe ack"))??;
        let guard = MuxGuard {
            cmd_tx: tx,
            channel,
            entry_id,
        };
        Ok(LiveSubscription::mux(rx, guard))
    }
}

pub(crate) struct MuxGuard {
    cmd_tx: mpsc::UnboundedSender<MuxCommand>,
    channel: String,
    entry_id: u64,
}

impl Drop for MuxGuard {
    fn drop(&mut self) {
        let _ = self.cmd_tx.send(MuxCommand::Unsubscribe {
            channel: std::mem::take(&mut self.channel),
            entry_id: self.entry_id,
        });
    }
}

enum MuxCommand {
    Subscribe {
        channel: String,
        ack: oneshot::Sender<anyhow::Result<(u64, broadcast::Receiver<LiveSignal>)>>,
    },
    Unsubscribe {
        channel: String,
        entry_id: u64,
    },
}

struct ChannelEntry {
    id: u64,
    tx: broadcast::Sender<LiveSignal>,
    refs: usize,
}

struct PubSubConn {
    sink: PubSubSink,
    stream: PubSubStream,
}

struct MuxState {
    client: redis::Client,
    conn: Option<PubSubConn>,
    entries: HashMap<String, ChannelEntry>,
    next_entry_id: u64,
    reconnect_attempt: u32,
    reconnect_sleep: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl MuxState {
    fn new(client: redis::Client) -> Self {
        Self {
            client,
            conn: None,
            entries: HashMap::new(),
            next_entry_id: 1,
            reconnect_attempt: 0,
            reconnect_sleep: None,
        }
    }

    fn reset_reconnect(&mut self) {
        self.reconnect_sleep = None;
        self.reconnect_attempt = 0;
    }

    fn schedule_reconnect(&mut self) -> Duration {
        let delay = reconnect_backoff(self.reconnect_attempt);
        self.reconnect_attempt = self.reconnect_attempt.saturating_add(1);
        self.reconnect_sleep = Some(Box::pin(tokio::time::sleep(delay)));
        delay
    }

    fn register_entry(&mut self, channel: String) -> (u64, broadcast::Receiver<LiveSignal>) {
        let entry_id = self.next_entry_id;
        self.next_entry_id = self.next_entry_id.wrapping_add(1).max(1);
        let (tx, rx) = broadcast::channel(BROADCAST_CAPACITY);
        self.entries.insert(
            channel,
            ChannelEntry {
                id: entry_id,
                tx,
                refs: 1,
            },
        );
        (entry_id, rx)
    }

    async fn handle_subscribe(
        &mut self,
        channel: String,
        ack: oneshot::Sender<anyhow::Result<(u64, broadcast::Receiver<LiveSignal>)>>,
    ) -> bool {
        if ack.is_closed() {
            return false;
        }

        if let Some(entry) = self.entries.get_mut(&channel) {
            let rx = entry.tx.subscribe();
            let entry_id = entry.id;
            entry.refs += 1;
            if ack.send(Ok((entry_id, rx))).is_err() {
                return self.handle_unsubscribe(&channel, entry_id).await;
            }
            return false;
        }

        // Track channels arriving during reconnect without blocking or opening a second connection.
        if self.conn.is_none() && self.reconnect_sleep.is_some() {
            let (entry_id, rx) = self.register_entry(channel.clone());
            if ack.send(Ok((entry_id, rx))).is_err() {
                return self.handle_unsubscribe(&channel, entry_id).await;
            }
            return false;
        }

        let active = match self.conn.as_mut() {
            Some(active) => active,
            None => {
                match connect_pubsub(&self.client, "connect redis pubsub for outlet stream").await {
                    Ok(new_conn) => self.conn.insert(new_conn),
                    Err(err) => {
                        let _ = ack.send(Err(err));
                        return false;
                    }
                }
            }
        };

        if let Err(err) = subscribe_with_timeout(
            &mut active.sink,
            &channel,
            "subscribe to outlet live channel",
        )
        .await
        {
            self.conn = None;
            if self.entries.is_empty() {
                let _ = ack.send(Err(err));
                return false;
            }
            log::warn!(
                active_channels = self.entries.len(),
                error:% = err;
                "redis pubsub subscribe failed with active channels; scheduling reconnect"
            );
            let (entry_id, rx) = self.register_entry(channel.clone());
            if ack.send(Ok((entry_id, rx))).is_err() {
                let _ = self.handle_unsubscribe(&channel, entry_id).await;
            }
            return !self.entries.is_empty();
        }

        let (entry_id, rx) = self.register_entry(channel.clone());
        if ack.send(Ok((entry_id, rx))).is_err() {
            return self.handle_unsubscribe(&channel, entry_id).await;
        }
        false
    }

    async fn handle_unsubscribe(&mut self, channel: &str, entry_id: u64) -> bool {
        let Some(entry) = self.entries.get_mut(channel) else {
            return false;
        };
        if entry.id != entry_id {
            return false;
        }
        entry.refs -= 1;
        if entry.refs > 0 {
            return false;
        }
        self.entries.remove(channel);
        if let Some(active) = self.conn.as_mut()
            && let Err(err) = active.sink.unsubscribe(channel).await
        {
            log::warn!(
                active_channels = self.entries.len(),
                error:% = err;
                "redis pubsub unsubscribe failed; resetting connection"
            );
            self.conn = None;
            return !self.entries.is_empty();
        }
        false
    }
}

async fn run_mux(client: redis::Client, mut cmd_rx: mpsc::UnboundedReceiver<MuxCommand>) {
    let mut state = MuxState::new(client);

    loop {
        tokio::select! {
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else {
                    break;
                };
                match cmd {
                    MuxCommand::Subscribe { channel, ack } => {
                        let start_reconnect = state.handle_subscribe(channel, ack).await;
                        if start_reconnect && state.reconnect_sleep.is_none() {
                            state.schedule_reconnect();
                        }
                    }
                    MuxCommand::Unsubscribe { channel, entry_id } => {
                        let start_reconnect = state.handle_unsubscribe(&channel, entry_id).await;
                        if state.entries.is_empty() {
                            state.reset_reconnect();
                        } else if start_reconnect && state.reconnect_sleep.is_none() {
                            state.schedule_reconnect();
                        }
                    }
                }
            }
            msg = next_message(&mut state.conn), if state.conn.is_some() => {
                match msg {
                    Some(msg) => dispatch_message(&state.entries, msg),
                    None => {
                        state.conn = None;
                        if state.entries.is_empty() {
                            state.reset_reconnect();
                        } else {
                            let delay = state.schedule_reconnect();
                            log::warn!(
                                delay_ms = delay.as_millis() as u64,
                                active_channels = state.entries.len();
                                "redis pubsub stream ended; scheduling reconnect"
                            );
                        }
                    }
                }
            }
            () = wait_reconnect(&mut state.reconnect_sleep), if state.reconnect_sleep.is_some() => {
                state.reconnect_sleep = None;
                if state.entries.is_empty() {
                    state.reconnect_attempt = 0;
                    continue;
                }
                match reconnect_and_resubscribe(&state.client, &state.entries).await {
                    Ok(new_conn) => {
                        state.conn = Some(new_conn);
                        state.reconnect_attempt = 0;
                        broadcast_catchup(&state.entries);
                        log::info!(
                            active_channels = state.entries.len();
                            "redis pubsub reconnected; resubscribed active channels"
                        );
                    }
                    Err(err) => {
                        let attempt = state.reconnect_attempt;
                        let delay = state.schedule_reconnect();
                        log::warn!(
                            attempt,
                            delay_ms = delay.as_millis() as u64,
                            active_channels = state.entries.len(),
                            error:% = err;
                            "redis pubsub reconnect failed; retrying"
                        );
                    }
                }
            }
        }
    }
}

async fn next_message(conn: &mut Option<PubSubConn>) -> Option<redis::Msg> {
    conn.as_mut()?.stream.next().await
}

async fn wait_reconnect(sleep: &mut Option<Pin<Box<tokio::time::Sleep>>>) {
    if let Some(timer) = sleep.as_mut() {
        timer.as_mut().await;
    }
}

async fn connect_pubsub(
    client: &redis::Client,
    context: &'static str,
) -> anyhow::Result<PubSubConn> {
    let pubsub = tokio::time::timeout(PUBSUB_IO_TIMEOUT, client.get_async_pubsub())
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "{context}: timed out after {}s",
                PUBSUB_IO_TIMEOUT.as_secs()
            )
        })?
        .map_err(|err| anyhow::Error::from(err).context(context))?;
    let (sink, stream) = pubsub.split();
    Ok(PubSubConn { sink, stream })
}

async fn subscribe_with_timeout<T: redis::ToRedisArgs>(
    sink: &mut PubSubSink,
    channels: T,
    context: &'static str,
) -> anyhow::Result<()> {
    tokio::time::timeout(PUBSUB_IO_TIMEOUT, sink.subscribe(channels))
        .await
        .map_err(|_| {
            anyhow::anyhow!(
                "{context}: timed out after {}s",
                PUBSUB_IO_TIMEOUT.as_secs()
            )
        })?
        .map_err(|err| anyhow::Error::from(err).context(context))
}

fn reconnect_backoff(attempt: u32) -> Duration {
    let shift = attempt.min(6);
    let exp_ms = RECONNECT_BASE_DELAY
        .as_millis()
        .saturating_mul(1u128 << shift)
        .min(RECONNECT_MAX_DELAY.as_millis()) as u64;
    let half = exp_ms / 2;
    let span = exp_ms - half;
    let jitter = if span == 0 {
        0
    } else {
        (uuid::Uuid::new_v4().as_u128() as u64) % (span + 1)
    };
    Duration::from_millis(half + jitter)
}

async fn reconnect_and_resubscribe(
    client: &redis::Client,
    entries: &HashMap<String, ChannelEntry>,
) -> anyhow::Result<PubSubConn> {
    let mut conn = connect_pubsub(client, "reconnect redis pubsub").await?;
    let channels: Vec<&str> = entries.keys().map(String::as_str).collect();
    if !channels.is_empty() {
        subscribe_with_timeout(
            &mut conn.sink,
            &channels,
            "resubscribe to outlet live channel",
        )
        .await?;
    }
    Ok(conn)
}

fn broadcast_catchup(entries: &HashMap<String, ChannelEntry>) {
    let catchup = LiveSignal::catchup();
    for entry in entries.values() {
        let _ = entry.tx.send(catchup.clone());
    }
}

fn dispatch_message(entries: &HashMap<String, ChannelEntry>, msg: redis::Msg) {
    let Some(entry) = entries.get(msg.get_channel_name()) else {
        return;
    };
    let Ok(payload) = msg.get_payload::<String>() else {
        return;
    };
    let Ok(signal) = serde_json::from_str::<LiveSignal>(&payload) else {
        return;
    };
    let _ = entry.tx.send(signal);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconnect_backoff_is_bounded_exponential_with_jitter() {
        for attempt in 0..20 {
            let exp_ms = RECONNECT_BASE_DELAY
                .as_millis()
                .saturating_mul(1u128 << attempt.min(6))
                .min(RECONNECT_MAX_DELAY.as_millis()) as u64;
            let min = Duration::from_millis(exp_ms / 2);
            let max = Duration::from_millis(exp_ms);
            for _ in 0..16 {
                let d = reconnect_backoff(attempt);
                assert!(
                    d >= min && d <= max,
                    "attempt {attempt}: delay {d:?} outside [{min:?}, {max:?}]"
                );
                assert!(d <= RECONNECT_MAX_DELAY);
            }
        }
    }
}
