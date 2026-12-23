use std::collections::HashMap;
use std::sync::Mutex;

use futures::StreamExt as _;
use redis::aio::{PubSubSink, PubSubStream};
use tokio::sync::{broadcast, mpsc, oneshot};

use crate::{LiveSignal, LiveSubscription};

const BROADCAST_CAPACITY: usize = 256;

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

    loop {
        tokio::select! {
            cmd = cmd_rx.recv() => {
                let Some(cmd) = cmd else {
                    break;
                };
                match cmd {
                    MuxCommand::Subscribe { channel, ack } => {
                        handle_subscribe(
                            &client,
                            &mut conn,
                            &mut entries,
                            &mut next_entry_id,
                            channel,
                            ack,
                        )
                        .await;
                    }
                    MuxCommand::Unsubscribe { channel, entry_id } => {
                        handle_unsubscribe(&mut conn, &mut entries, &channel, entry_id).await;
                    }
                }
            }
            msg = next_message(&mut conn), if conn.is_some() => {
                match msg {
                    Some(msg) => dispatch_message(&entries, msg),
                    None => {
                        log::debug!("redis pubsub stream ended; clearing active subscriptions");
                        conn = None;
                        entries.clear();
                    }
                }
            }
        }
    }
}

async fn next_message(conn: &mut Option<PubSubConn>) -> Option<redis::Msg> {
    conn.as_mut()?.stream.next().await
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

async fn handle_subscribe(
    client: &redis::Client,
    conn: &mut Option<PubSubConn>,
    entries: &mut HashMap<String, ChannelEntry>,
    next_entry_id: &mut u64,
    channel: String,
    ack: oneshot::Sender<anyhow::Result<(u64, broadcast::Receiver<LiveSignal>)>>,
) {
    if ack.is_closed() {
        return;
    }

    if let Some(entry) = entries.get_mut(&channel) {
        let rx = entry.tx.subscribe();
        let entry_id = entry.id;
        entry.refs += 1;
        if ack.send(Ok((entry_id, rx))).is_err() {
            handle_unsubscribe(conn, entries, &channel, entry_id).await;
        }
        return;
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
                return;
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
        entries.clear();
        let _ = ack.send(Err(
            anyhow::Error::from(err).context("subscribe to outlet live channel")
        ));
        return;
    }

    let entry_id = *next_entry_id;
    *next_entry_id = next_entry_id.wrapping_add(1).max(1);
    let (tx, rx) = broadcast::channel(BROADCAST_CAPACITY);
    entries.insert(
        channel.clone(),
        ChannelEntry {
            id: entry_id,
            tx,
            refs: 1,
        },
    );

    if ack.send(Ok((entry_id, rx))).is_err() {
        handle_unsubscribe(conn, entries, &channel, entry_id).await;
    }
}

async fn handle_unsubscribe(
    conn: &mut Option<PubSubConn>,
    entries: &mut HashMap<String, ChannelEntry>,
    channel: &str,
    entry_id: u64,
) {
    let Some(entry) = entries.get_mut(channel) else {
        return;
    };
    if entry.id != entry_id {
        return;
    }
    entry.refs -= 1;
    if entry.refs > 0 {
        return;
    }
    entries.remove(channel);
    if let Some(active) = conn.as_mut()
        && let Err(err) = active.sink.unsubscribe(channel).await
    {
        log::debug!(channel, error:% = err; "redis pubsub unsubscribe failed; resetting connection");
        *conn = None;
        entries.clear();
    }
}
