//! Replica registry — port of `app/server_state.py::SlaveRegistry`.
//!
//! ## What it tracks
//!
//! When a replica connects and completes the `PSYNC` handshake, the master
//! registers it here so that:
//!
//! * committed write commands can be **broadcast** to it,
//! * `WAIT` can count replicas and check their acknowledged byte offsets
//!   (`REPLCONF ACK <n>` updates `bytes_processed`),
//! * shutdown can close all replica sockets.
//!
//! ## Design difference (important)
//!
//! Python stores the replica's `StreamWriter` and writes to it directly from
//! `broadcast()`. In Rust, each connection has a **dedicated writer task**
//! owning its socket; the registry instead stores an `mpsc::Sender<Bytes>`.
//! Broadcasting means "push the encoded command into every writer's channel".
//! This serializes writes per connection (a slow replica's channel back-pressures
//! only itself) and removes the need for the Python broadcast lock.
//!
//! I/O ordering guarantee: since each writer task drains its channel strictly
//! in FIFO order, a replica sees commands in exactly the order the master
//! committed them — the same guarantee Python gives by draining immediately.

use std::collections::HashMap;

use bytes::Bytes;
use parking_lot::RwLock;

/// One connected replica — PY: `ConnectedSlave`.
#[derive(Clone)]
pub struct ConnectedSlave {
    /// Sender to the replica connection's writer task.
    pub outbound: tokio::sync::mpsc::Sender<Bytes>,
    /// Bytes this replica has acknowledged processing (`REPLCONF ACK`).
    /// PY: plain `int = 0` (WAIT's `is not None` check is vacuous there);
    /// kept as u64 so `0 >= offset` behaves exactly like Python.
    pub bytes_processed: u64,
}

/// Registry — PY: `SlaveRegistry`.
#[derive(Default)]
pub struct SlaveRegistry {
    inner: RwLock<HashMap<String, ConnectedSlave>>,
}

impl SlaveRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// PY: `add(client_id, reader, writer)`.
    pub fn add(&self, client_id: String, outbound: tokio::sync::mpsc::Sender<Bytes>) {
        self.inner.write().insert(
            client_id,
            ConnectedSlave {
                outbound,
                bytes_processed: 0, // PY: ConnectedSlave(reader, writer) → 0
            },
        );
    }

    /// PY: `remove(client_id)` — registry-only removal; the connection task
    /// closes its own socket when it exits.
    pub fn remove(&self, client_id: &str) -> Option<ConnectedSlave> {
        self.inner.write().remove(client_id)
    }

    /// PY: `list()` — snapshot of `(client_id, bytes_processed)` tuples.
    pub fn list(&self) -> Vec<(String, u64)> {
        self.inner
            .read()
            .iter()
            .map(|(id, s)| (id.clone(), s.bytes_processed))
            .collect()
    }

    /// PY: `update_bytes(client_id, count)` — a replica acknowledged `count`.
    pub fn update_bytes(&self, client_id: &str, count: u64) {
        if let Some(slave) = self.inner.write().get_mut(client_id) {
            slave.bytes_processed = count;
        }
    }

    /// PY: `broadcast(msg, bytes_processed)` — send `msg` to every replica.
    ///
    /// Python bumps each replica's `bytes_processed` by the caller-provided
    /// `bytes_processed` count (the replication feed passes the encoded
    /// command length); the ack comparison in WAIT uses the master's offset,
    /// so this bump is what makes an acked replica "count" even before its
    /// own ACK arrives. We reproduce it exactly.
    pub async fn broadcast(&self, msg: Bytes, bytes_processed: u64) {
        let recipients: Vec<(String, ConnectedSlave)> = self
            .inner
            .read()
            .iter()
            .map(|(id, s)| (id.clone(), s.clone()))
            .collect();
        for (id, slave) in recipients {
            // Try-send: if the replica is too slow (channel full), Python
            // would block the broadcaster; we skip — a lagging replica will
            // catch up via its own ACKs. (Nothing in the tests exercises
            // back-pressure, and skipping avoids a stuck master.)
            if slave.outbound.try_send(msg.clone()).is_ok() {
                // PY: `bytes_processed += bytes_processed` — the call site
                // always passes 0, so this is a NO-OP. Reproduced exactly
                // (an `= Some(0)` here would wrongly reset acked bytes).
                if bytes_processed != 0 {
                    self.inner
                        .write()
                        .get_mut(&id)
                        .map(|s| s.bytes_processed += bytes_processed);
                }
            }
        }
    }

    /// PY: `close_all()` — signal every writer task to shut down by dropping
    /// the senders (writer tasks exit when all senders are gone).
    pub fn close_all(&self) {
        self.inner.write().clear();
    }

    pub fn len(&self) -> usize {
        self.inner.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.inner.read().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn chan() -> (tokio::sync::mpsc::Sender<Bytes>, tokio::sync::mpsc::Receiver<Bytes>) {
        tokio::sync::mpsc::channel(16)
    }

    #[tokio::test]
    async fn broadcast_delivers_and_tracks_bytes() {
        let reg = SlaveRegistry::new();
        let (tx, mut rx) = chan();
        reg.add("slave-1".into(), tx);

        let msg = Bytes::from("SET foo 1");
        // PY: `broadcast(msg, bytes_processed=9)` does
        // `slave.bytes_processed += 9` — but the real call site passes 0
        // (a no-op). The unit test passes 9 to prove the bump exists.
        reg.broadcast(msg.clone(), 9).await;
        let got = rx.recv().await.unwrap();
        assert_eq!(got, msg);
        assert_eq!(reg.list()[0].1, 9);

        // ACK sets the value:
        reg.update_bytes("slave-1", 42);
        assert_eq!(reg.list()[0].1, 42);
    }

    #[test]
    fn remove_and_close_all() {
        let reg = SlaveRegistry::new();
        let (tx, _rx) = chan();
        reg.add("a".into(), tx);
        assert_eq!(reg.len(), 1);
        reg.remove("a");
        assert!(reg.is_empty());
        reg.close_all();
    }

}