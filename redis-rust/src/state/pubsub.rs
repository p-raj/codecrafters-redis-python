//! Pub/sub registry — port of `app/server_state.py::PubSubRegistry`.
//!
//! ## Model
//!
//! * `channels: channel → set(client_ids)` — who subscribes to what.
//! * `clients: client_id → outbound sender` — how to reach them.
//!
//! `PUBLISH` snapshots the subscriber list under the lock, then performs the
//! writes **outside** the lock (Python parity: slow subscribers must not block
//! unrelated state updates). Each message is delivered as
//! `*3\r\n$7\r\nmessage\r\n$<len>\r\n<channel>\r\n$<len>\r\n<payload>\r\n`.
//!
//! ## Unsubscribe subtlety (tested in Python)
//!
//! `test_pubsub_unsubscribe_preserves_client_with_other_channels`: removing a
//! client from one channel must keep its `clients` entry while it is still
//! subscribed elsewhere. We replicate the exact cleanup rule.
//!
//! ## Design difference (like the slave registry)
//!
//! Python stores raw `StreamWriter`s; we store `mpsc::Sender<Bytes>` to each
//! connection's writer task, so deliveries are frame-atomic and never
//! interleave with the subscriber's own command responses mid-frame.

use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use parking_lot::RwLock;

/// Registry — PY: `PubSubRegistry`.
#[derive(Default)]
pub struct PubSubRegistry {
    inner: RwLock<Inner>,
}

#[derive(Default)]
struct Inner {
    channels: HashMap<Bytes, HashSet<String>>,
    clients: HashMap<String, tokio::sync::mpsc::Sender<Bytes>>,
}

impl PubSubRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// PY: `subscribe(client_id, channel, reader, writer)`.
    pub fn subscribe(
        &self,
        client_id: &str,
        channel: &Bytes,
        outbound: tokio::sync::mpsc::Sender<Bytes>,
    ) {
        let mut inner = self.inner.write();
        inner
            .channels
            .entry(channel.clone())
            .or_default()
            .insert(client_id.to_string());
        inner.clients.insert(client_id.to_string(), outbound);
    }

    /// PY: `unsubscribe(client_id, channel)` — with the sticky-client rule:
    /// the `clients` entry is only dropped when the client has no channels
    /// left at all.
    pub fn unsubscribe(&self, client_id: &str, channel: &Bytes) {
        let mut inner = self.inner.write();
        if let Some(subs) = inner.channels.get_mut(channel) {
            subs.remove(client_id);
            if subs.is_empty() {
                inner.channels.remove(channel);
            }
        }
        let still_subscribed = inner
            .channels
            .values()
            .any(|subs| subs.contains(client_id));
        if !still_subscribed {
            inner.clients.remove(client_id);
        }
    }

    /// Deliver `message` to every subscriber of `channel`; returns the count
    /// delivered (PY: `publish`). Writes happen outside the registry lock.
    pub async fn publish(&self, channel: &Bytes, message: &Bytes) -> usize {
        // Frame: *3 message <channel> <message> — PY:
        //   RespEncoder().encode(["message", channel, message])
        let frame = crate::resp::encode(&crate::resp::Out::Array(vec![
            crate::resp::Out::bulk_str("message"),
            crate::resp::Out::Bulk(channel.clone()),
            crate::resp::Out::Bulk(message.clone()),
        ]));

        // Snapshot recipients under the lock …
        let recipients: Vec<tokio::sync::mpsc::Sender<Bytes>> = {
            let inner = self.inner.read();
            inner
                .channels
                .get(channel)
                .map(|subs| {
                    subs.iter()
                        .filter_map(|id| inner.clients.get(id).cloned())
                        .collect()
                })
                .unwrap_or_default()
        };
        // … then deliver without holding it.
        let mut delivered = 0;
        for outbound in recipients {
            if outbound.send(frame.clone()).await.is_ok() {
                delivered += 1;
            }
        }
        delivered
    }

    /// Remove every trace of a client (disconnect cleanup).
    pub fn remove_client(&self, client_id: &str) {
        let mut inner = self.inner.write();
        for (_, subs) in inner.channels.iter_mut() {
            subs.remove(client_id);
        }
        inner.channels.retain(|_, subs| !subs.is_empty());
        inner.clients.remove(client_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chan() -> (tokio::sync::mpsc::Sender<Bytes>, tokio::sync::mpsc::Receiver<Bytes>) {
        tokio::sync::mpsc::channel(16)
    }

    #[tokio::test]
    async fn unsubscribe_keeps_client_with_other_channels() {
        // Port of test_pubsub_unsubscribe_preserves_client_with_other_channels
        let reg = PubSubRegistry::new();
        let (tx, mut rx) = chan();
        reg.subscribe("client-1", &Bytes::from("first"), tx.clone());
        reg.subscribe("client-1", &Bytes::from("second"), tx);

        reg.unsubscribe("client-1", &Bytes::from("first"));
        let delivered = reg.publish(&Bytes::from("second"), &Bytes::from("hello")).await;

        assert_eq!(delivered, 1);
        let frame = rx.recv().await.unwrap();
        // PY: RespEncoder().encode(["message", channel, message])
        assert_eq!(
            frame,
            Bytes::from("*3\r\n$7\r\nmessage\r\n$6\r\nsecond\r\n$5\r\nhello\r\n")
        );
    }
}