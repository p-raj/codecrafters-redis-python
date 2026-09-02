//! Per-connection session — port of `app/client_session.py`.
//!
//! ## What lives here (and why)
//!
//! Each TCP connection owns one `Session`. It holds exactly the state the
//! Python `ClientSession` holds:
//!
//! * `client_id` — UUID hex (PY: `uuid.uuid4().hex`); used as the key for
//!   ACL logins, pub/sub subscriptions, replica registration, and waiter
//!   registries.
//! * `bytes_processed` — running total of *encoded* lengths of parsed
//!   messages, incremented **after** each message is handled (Q13). This is
//!   what `REPLCONF GETACK` reports on the replication connection.
//! * `multi_wait` — `Some(queue)` while a MULTI is open; commands get queued
//!   (→ `+QUEUED`) until EXEC/DISCARD.
//! * `snapshot` + `snapshot_updates` — the EXEC isolation buffer: a deep copy
//!   of the whole store the queued commands run against; only touched keys
//!   are flushed back on success.
//! * `kv_watched` — WATCHed keys with deep-copied values for CAS checks.
//! * `channels` — subscribed channels (also drives the subscribe-mode gate:
//!   non-empty ⇒ restricted command set).
//! * `user` — ACL user for this session (always "default" here).
//!
//! ## Not ported
//!
//! The Python class also holds `reader`/`writer` socket handles and passes
//! them to the registries (slaves/pubsub) so callbacks can write directly.
//! In Rust the registries store `mpsc::Sender<Bytes>` handles instead — a
//! dedicated writer task per connection owns the socket and serializes
//! writes (broadcasts vs. command responses can never interleave mid-frame).

use std::collections::HashSet;

use bytes::Bytes;

use crate::state::acl::AclState;
use crate::store::Store;

/// Per-connection state.
pub struct Session {
    pub client_id: String,
    /// Running replication byte count (see Q13).
    pub bytes_processed: u64,
    /// `Some(queue)` while a MULTI is in progress.
    pub multi_wait: Option<Vec<crate::Msg>>,
    /// EXEC snapshot: deep copy of the store the queued commands mutate.
    /// `None` outside EXEC.
    pub snapshot: Option<Store>,
    /// Subset of snapshot keys this transaction actually modified; flushed
    /// into the live store on success (see `flush_snapshot`).
    pub snapshot_updates: Vec<Bytes>,
    /// WATCHed keys + deep-copied entry at WATCH time.
    pub kv_watched: std::collections::HashMap<Bytes, Option<crate::store::Entry>>,
    /// Subscribed channels (insertion order irrelevant; count matters).
    pub channels: HashSet<Bytes>,
    /// ACL user name for this session.
    pub user: String,
    /// Outbound sender for this connection (pub/sub + command responses are
    /// funneled through here to keep writes frame-atomic).
    pub outbound: tokio::sync::mpsc::Sender<Bytes>,
}

impl Session {
    pub fn new(outbound: tokio::sync::mpsc::Sender<Bytes>) -> Self {
        // PY: uuid.uuid4().hex — 32 lowercase hex chars.
        let client_id = uuid_hex();
        Self {
            client_id,
            bytes_processed: 0,
            multi_wait: None,
            snapshot: None,
            snapshot_updates: Vec::new(),
            kv_watched: std::collections::HashMap::new(),
            channels: HashSet::new(),
            user: "default".to_string(),
            outbound,
        }
    }

    // ───────────────────── MULTI/EXEC bookkeeping (PY: multi_* methods) ──

    /// PY: `init_multi_wait` — begin a transaction.
    pub fn init_multi(&mut self) {
        self.multi_wait = Some(Vec::new());
    }

    /// PY: `load_multi_wait` — the queue, if a MULTI is open.
    pub fn load_multi(&self) -> Option<&Vec<crate::Msg>> {
        self.multi_wait.as_ref()
    }

    /// PY: `update_multi_wait` — append a queued command.
    pub fn queue_multi(&mut self, msg: crate::Msg) {
        if let Some(q) = self.multi_wait.as_mut() {
            q.push(msg);
        }
    }

    /// PY: `discard_multi_wait` — end the transaction, dropping the queue.
    pub fn discard_multi(&mut self) {
        self.multi_wait = None;
    }

    // ───────────────────────── EXEC snapshot (PY: snapshot_* methods) ────

    /// PY: `init_snapshot` — deep copy the whole store.
    /// (`deepcopy(self.kv)` — an O(n) clone per EXEC, Python parity Q22.)
    pub fn init_snapshot(&mut self, live: &Store) {
        self.snapshot = Some(live.clone());
        self.snapshot_updates.clear();
    }

    /// PY: `update_snapshot` — record which keys a queued command touched.
    pub fn update_snapshot(&mut self, touched: &[(Bytes, crate::store::Entry)]) {
        if let Some(snap) = self.snapshot.as_mut() {
            for (k, v) in touched {
                snap.insert(k.clone(), v.clone());
                // PY dedupes via dict.update; a Vec may hold repeats — fine,
                // flush is idempotent (last write wins).
                self.snapshot_updates.push(k.clone());
            }
        }
    }

    /// PY: `compare_snapshot` — CAS check for WATCH: is the live entry still
    /// equal to what we hold (or absent on both sides)?
    pub fn compare_snapshot(&self, live: &Store, key: &Bytes) -> bool {
        match (live.get(key), self.snapshot.as_ref().and_then(|s| s.get(key))) {
            (Some(a), Some(b)) => a == b,
            (None, None) => true,
            _ => false,
        }
    }

    /// PY: `flush_snapshot` — apply touched keys to the live store.
    pub fn flush_snapshot(&mut self, live: &mut Store) {
        if let Some(snap) = self.snapshot.take() {
            for key in self.snapshot_updates.drain(..) {
                if let Some(v) = snap.get(&key) {
                    live.insert(key, v.clone());
                }
            }
        }
    }

    /// PY: `discard_snapshot`.
    pub fn discard_snapshot(&mut self) {
        self.snapshot = None;
        self.snapshot_updates.clear();
    }

    /// EXEC success path: flush touched keys into the live store.
    /// (Same as `flush_snapshot` but takes the live store explicitly.)
    pub fn flush_into(&mut self, live: &mut Store) {
        self.flush_snapshot(live);
    }

    /// EXEC abort path: drop the snapshot without touching the live store.
    pub fn flush_snapshot_aborted(&mut self) {
        self.snapshot = None;
        self.snapshot_updates.clear();
    }

    // ───────────────────────── WATCH (PY: kv_watched_* methods) ───────────

    /// PY: `update_kv_watched(key, val=None)` — deep copy the current value
    /// (or record an explicit one).
    pub fn watch_key(&mut self, live: &Store, key: &Bytes) {
        let val = live.get(key).cloned();
        self.kv_watched.insert(key.clone(), val);
    }

    /// PY: `discard_kv_watched`.
    pub fn discard_watched(&mut self) {
        self.kv_watched.clear();
    }

    // ─────────────────────────── Auth (PY: login / has_auth) ─────────────

    /// PY: `login(set_auth=False)` — auto-login when the user has no
    /// passwords; explicit login records the session in `loggedin`.
    pub fn login_on_connect(&self, acl: &mut AclState) {
        let needs_no_pass = acl
            .user(&self.user)
            .map(|u| u.passwords.is_empty())
            .unwrap_or(false);
        if needs_no_pass {
            acl.loggedin.insert(self.client_id.clone(), self.user.clone());
        }
    }

    /// PY: `needs_auth` — does the session's user have passwords configured?
    pub fn needs_auth(&self, acl: &AclState) -> bool {
        acl.user(&self.user)
            .map(|u| !u.passwords.is_empty())
            .unwrap_or(false)
    }

    /// PY: `has_auth` — is this session logged in?
    pub fn has_auth(&self, acl: &AclState) -> bool {
        acl.loggedin.contains_key(&self.client_id)
    }

    // ─────────────────────────── Channels (PY: add/rm/count) ──────────────

    pub fn channel_count(&self) -> usize {
        self.channels.len()
    }

    // ─────────────────────────── Disconnect cleanup ──────────────────────

    /// PY: the `finally:` block in `client_connected` resets `multi_wait`.
    pub fn on_disconnect(&mut self) {
        self.multi_wait = None;
    }
}

/// Generate a UUID v4 hex string (32 chars) without pulling a crate — we only
/// need statistically-unique ids, not cryptographic strength (PY used
/// `uuid.uuid4().hex`).
fn uuid_hex() -> String {
    // Use a counter + process id + time + a per-call counter. For uniqueness
    // within one process this is enough; across processes the pid differs.
    use std::time::{SystemTime, UNIX_EPOCH};
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    // Mix pid + nanos + counter into two u64s, then hex them.
    let pid = std::process::id() as u64;
    let a = nanos as u64 ^ pid.rotate_left(32) ^ n.rotate_left(17);
    let b = (nanos >> 64) as u64 ^ n ^ pid.rotate_right(13);
    format!("{:016x}{:016x}", a, b)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(v: &str) -> crate::store::Entry {
        crate::store::records::plain_string(v)
    }

    #[test]
    fn multi_lifecycle() {
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let mut s = Session::new(tx);
        assert!(s.load_multi().is_none());
        s.init_multi();
        s.queue_multi(vec![Bytes::from("PING")]);
        assert_eq!(s.load_multi().unwrap().len(), 1);
        s.discard_multi();
        assert!(s.load_multi().is_none());
    }

    #[test]
    fn snapshot_flush_only_touches_updated_keys() {
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let mut s = Session::new(tx);
        let mut live = Store::new();
        live.insert(Bytes::from("a"), entry("old-a"));
        live.insert(Bytes::from("b"), entry("old-b"));

        s.init_snapshot(&live);
        // Simulate a queued command writing only "a":
        s.update_snapshot(&[(Bytes::from("a"), entry("new-a"))]);
        // Meanwhile someone else writes "b" in the live store:
        live.insert(Bytes::from("b"), entry("concurrent-b"));

        s.flush_snapshot(&mut live);
        assert_eq!(live[&Bytes::from("a")], entry("new-a"));
        assert_eq!(live[&Bytes::from("b")], entry("concurrent-b"));
    }

    #[test]
    fn auth_auto_login_without_passwords() {
        let (tx, _rx) = tokio::sync::mpsc::channel(4);
        let s = Session::new(tx);
        let mut acl = AclState::new_default();
        s.login_on_connect(&mut acl);
        assert!(s.has_auth(&acl));
        assert!(!s.needs_auth(&acl));
    }
}