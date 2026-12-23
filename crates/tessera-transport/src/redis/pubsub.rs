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

async fn run_mux(client: redis::Client, mut cmd_rx: mpsc::UnboundedReceiver<MuxCommand>) {
    let mut conn: Option<PubSubConn> = None;
    let mut entries: HashMap<String, ChannelEntry> = HashMap::new();
    let mut next_entry_id: u64 = 1;
    let mut reconnect_attempt: u32 = 0;
    let mut reconnect_sleep: Option<Pin<Box<tokio::time::Sleep>>> = None;

    loop {
        let reconnecting = reconnect_sleep.is_some();
        tokio::select! {
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else {
                    break;
                };
                match cmd {
                    MuxCommand::Subscribe { channel, ack } => {
                        let start_reconnect = handle_subscribe(
                            &client,
                            &mut conn,
                            &mut entries,
                            &mut next_entry_id,
                            reconnecting,
                            channel,
                            ack,
                        )
                        .await;
                        if start_reconnect && reconnect_sleep.is_none() {
                            schedule_reconnect(&mut reconnect_sleep, &mut reconnect_attempt);
                        }
                    }
                    MuxCommand::Unsubscribe { channel, entry_id } => {
                        let start_reconnect =
                            handle_unsubscribe(&mut conn, &mut entries, &channel, entry_id).await;
                        if entries.is_empty() {
                            reconnect_sleep = None;
                            reconnect_attempt = 0;
                        } else if start_reconnect && reconnect_sleep.is_none() {
                            schedule_reconnect(&mut reconnect_sleep, &mut reconnect_attempt);
                        }
                    }
                }
            }
            msg = next_message(&mut conn), if conn.is_some() => {
                match msg {
                    Some(msg) => dispatch_message(&entries, msg),
                    None => {
                        conn = None;
                        if entries.is_empty() {
                            reconnect_sleep = None;
                            reconnect_attempt = 0;
                        } else {
                            let delay = schedule_reconnect(&mut reconnect_sleep, &mut reconnect_attempt);
                            log::warn!(
                                delay_ms = delay.as_millis() as u64,
                                active_channels = entries.len();
                                "redis pubsub stream ended; scheduling reconnect"
                            );
                        }
                    }
                }
            }
            () = wait_reconnect(&mut reconnect_sleep), if reconnect_sleep.is_some() => {
                reconnect_sleep = None;
                if entries.is_empty() {
                    reconnect_attempt = 0;
                    continue;
                }
                match reconnect_and_resubscribe(&client, &entries).await {
                    Ok(new_conn) => {
                        conn = Some(new_conn);
                        reconnect_attempt = 0;
                        broadcast_catchup(&entries);
                        log::info!(
                            active_channels = entries.len();
                            "redis pubsub reconnected; resubscribed active channels"
                        );
                    }
                    Err(err) => {
                        let attempt = reconnect_attempt;
                        let delay = schedule_reconnect(&mut reconnect_sleep, &mut reconnect_attempt);
                        log::warn!(
                            attempt,
                            delay_ms = delay.as_millis() as u64,
                            active_channels = entries.len(),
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

fn schedule_reconnect(
    sleep: &mut Option<Pin<Box<tokio::time::Sleep>>>,
    attempt: &mut u32,
) -> Duration {
    let delay = reconnect_backoff(*attempt);
    *attempt = attempt.saturating_add(1);
    *sleep = Some(Box::pin(tokio::time::sleep(delay)));
    delay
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
    let pubsub = client
        .get_async_pubsub()
        .await
        .map_err(|err| anyhow::Error::from(err).context("reconnect redis pubsub"))?;
    let (mut sink, stream) = pubsub.split();
    for channel in entries.keys() {
        sink.subscribe(channel).await.map_err(|err| {
            anyhow::Error::from(err).context("resubscribe to outlet live channel")
        })?;
    }
    Ok(PubSubConn { sink, stream })
}

fn broadcast_catchup(entries: &HashMap<String, ChannelEntry>) {
    let catchup = LiveSignal::DurableWake {
        id: String::new(),
        kind: "catchup".to_owned(),
    };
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

fn register_entry(
    entries: &mut HashMap<String, ChannelEntry>,
    next_entry_id: &mut u64,
    channel: String,
) -> (u64, broadcast::Receiver<LiveSignal>) {
    let entry_id = *next_entry_id;
    *next_entry_id = next_entry_id.wrapping_add(1).max(1);
    let (tx, rx) = broadcast::channel(BROADCAST_CAPACITY);
    entries.insert(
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
    client: &redis::Client,
    conn: &mut Option<PubSubConn>,
    entries: &mut HashMap<String, ChannelEntry>,
    next_entry_id: &mut u64,
    reconnecting: bool,
    channel: String,
    ack: oneshot::Sender<anyhow::Result<(u64, broadcast::Receiver<LiveSignal>)>>,
) -> bool {
    if ack.is_closed() {
        return false;
    }

    if let Some(entry) = entries.get_mut(&channel) {
        let rx = entry.tx.subscribe();
        let entry_id = entry.id;
        entry.refs += 1;
        if ack.send(Ok((entry_id, rx))).is_err() {
            return handle_unsubscribe(conn, entries, &channel, entry_id).await;
        }
        return false;
    }

    // Track channels arriving during reconnect without blocking or opening a second connection.
    if conn.is_none() && reconnecting {
        let (entry_id, rx) = register_entry(entries, next_entry_id, channel.clone());
        if ack.send(Ok((entry_id, rx))).is_err() {
            return handle_unsubscribe(conn, entries, &channel, entry_id).await;
        }
        return false;
    }

    if conn.is_none() {
        match client.get_async_pubsub().await {
            Ok(pubsub) => {
                let (sink, stream) = pubsub.split();
                *conn = Some(PubSubConn { sink, stream });
            }
            Err(err) => {
                let _ = ack.send(Err(
                    anyhow::Error::from(err).context("connect redis pubsub for outlet stream")
                ));
                return false;
            }
        }
    }

    if let Err(err) = conn
        .as_mut()
        .expect("pubsub connection initialized")
        .sink
        .subscribe(&channel)
        .await
    {
        *conn = None;
        if entries.is_empty() {
            let _ = ack.send(Err(
                anyhow::Error::from(err).context("subscribe to outlet live channel")
            ));
            return false;
        }
        log::warn!(
            active_channels = entries.len(),
            error:% = err;
            "redis pubsub subscribe failed with active channels; scheduling reconnect"
        );
        let (entry_id, rx) = register_entry(entries, next_entry_id, channel.clone());
        if ack.send(Ok((entry_id, rx))).is_err() {
            let _ = handle_unsubscribe(conn, entries, &channel, entry_id).await;
        }
        return !entries.is_empty();
    }

    let (entry_id, rx) = register_entry(entries, next_entry_id, channel.clone());
    if ack.send(Ok((entry_id, rx))).is_err() {
        return handle_unsubscribe(conn, entries, &channel, entry_id).await;
    }
    false
}

async fn handle_unsubscribe(
    conn: &mut Option<PubSubConn>,
    entries: &mut HashMap<String, ChannelEntry>,
    channel: &str,
    entry_id: u64,
) -> bool {
    let Some(entry) = entries.get_mut(channel) else {
        return false;
    };
    if entry.id != entry_id {
        return false;
    }
    entry.refs -= 1;
    if entry.refs > 0 {
        return false;
    }
    entries.remove(channel);
    if let Some(active) = conn.as_mut()
        && let Err(err) = active.sink.unsubscribe(channel).await
    {
        log::warn!(
            channel,
            active_channels = entries.len(),
            error:% = err;
            "redis pubsub unsubscribe failed; resetting connection"
        );
        *conn = None;
        return !entries.is_empty();
    }
    false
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
