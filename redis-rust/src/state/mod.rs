//! # Shared server state.
//!
//! Ports of `app/models.py`, `app/client_session.py`, `app/security.py`,
//! and `app/server_state.py`.
//!
//! ## Educational overview: how state is laid out
//!
//! ```text
//!                        ┌────────────────────────────────────┐
//!      one per server ───▶│  Shared (Arc)                     │
//!                        │  • store: RwLock<Store>            │
//!                        │  • key_locks: KeyLocks             │
//!                        │  • meta: RwLock<ServerMeta>         │
//!                        │  • acl: RwLock<AclState>            │
//!                        │  • slaves / pubsub registries        │
//!                        │  • replication_lock                │
//!                        └───────────┬────────────────────────┘
//!                                    │ shared by every connection task
//!      one per connection ┌──────────▼────────────────────────┐
//!                        │  Session (owned by its task)        │
//!                        │  • client_id, bytes_processed        │
//!                        │  • txn queue, watch map, snapshot     │
//!                        │  • subscribed channels               │
//!                        └────────────────────────────────────┘
//! ```
//!
//! ## The Python "callbacks" pattern, removed
//!
//! The Python server injects behavior through dataclasses of async callables
//! (`HandlerCallbacks`, `ServerCallbacks`). Tests swap them with no-ops; the
//! AOF replay path swaps them wholesale. In Rust we call methods directly on
//! `Shared`/`Session` and express "no side effects" via a small mode flag
//! (replay mode) instead — fewer indirections, same behavior.
//!
//! ## Locking rules (critical for correctness)
//!
//! 1. Never hold a lock across an `.await` that can suspend for long
//!    (notably network writes). The registries snapshot what they need under
//!    a lock, then perform I/O without it — exactly like the Python code.
//! 2. Per-key command serialization goes through [`locks::KeyLocks`] with
//!    keys acquired in **sorted order** (deadlock-free, mirrors Python).
//! 3. The store's `RwLock` is only held for the duration of a map operation —
//!    commands receive a *snapshot* of the entry (clone) and write back a
//!    new one; per-key locks guarantee nobody races between the read and the
//!    write.

pub mod acl;
pub mod locks;
pub mod meta;
pub mod session;
pub mod slaves;
pub mod waits;

pub mod pubsub;

use std::sync::Arc;

use parking_lot::{Mutex, RwLock};

/// Everything shared across connections. One `Shared` per server process.
pub struct Shared {
    /// The dataset. Guarded by a RwLock; per-key command serialization is
    /// provided by `key_locks` on top (see module docs).
    pub store: RwLock<crate::store::Store>,

    /// Per-key async locks — see `locks.rs`. Uses tokio locks because we DO
    /// hold these across awaits (that is their whole purpose).
    pub key_locks: locks::KeyLocks,

    /// Config + replication metadata (role, replid, offset) — see `meta.rs`.
    pub meta: RwLock<meta::ServerMeta>,

    /// Users / logged-in clients — see `acl.rs`.
    pub acl: RwLock<acl::AclState>,

    /// Live replicas connected to this master — see `slaves.rs`.
    pub slaves: slaves::SlaveRegistry,

    /// Pub/sub channel subscriptions — see `pubsub.rs`.
    pub pubsub: pubsub::PubSubRegistry,

    /// Serializes AOF-append + replica-broadcast + offset bump, mirroring
    /// Python's `meta.replication_lock` (`async with meta.replication_lock:`).
    pub replication_lock: tokio::sync::Mutex<()>,

    /// Registry of BLPOP waiters: `list_key → (client_id → deadline)`.
    /// PY: the `blpop_wait` dict threaded through handlers.
    pub blpop_wait: Mutex<waits::WaitRegistry>,

    /// Registry of XREAD BLOCK waiters: `stream_key → (client_id → deadline_seconds)`.
    /// PY: `ctx.bl_xread_wait` (rebuilt per message in Python; here it is
    /// shared so blocking XREADs from multiple clients coexist).
    pub bl_xread_wait: Mutex<waits::WaitRegistry>,
}

impl Shared {
    pub fn new(meta: meta::ServerMeta, acl: acl::AclState) -> Arc<Self> {
        Arc::new(Self {
            store: RwLock::new(crate::store::Store::new()),
            key_locks: locks::KeyLocks::new(),
            meta: RwLock::new(meta),
            acl: RwLock::new(acl),
            slaves: slaves::SlaveRegistry::new(),
            pubsub: pubsub::PubSubRegistry::new(),
            replication_lock: tokio::sync::Mutex::new(()),
            blpop_wait: Mutex::new(waits::WaitRegistry::new()),
            bl_xread_wait: Mutex::new(waits::WaitRegistry::new()),
        })
    }

    /// `bytes_processed` for a given replica connection (helper used by WAIT).
    pub fn master_repl_offset(&self) -> u64 {
        self.meta.read().replication.master.offset
    }
}