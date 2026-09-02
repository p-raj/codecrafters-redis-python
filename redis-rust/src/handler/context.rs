//! `HandlerContext` — everything one message needs, bundled.
//!
//! PY: `handler.py::HandlerContext` dataclass + the long parameter list of
//! `_message_handler`. In Rust we pass `&mut HandlerContext` down the
//! pipeline; it borrows the `Shared` state and the per-connection `Session`
//! for exactly one message.

use crate::state::session::Session;
use crate::state::Shared;

/// Per-message context.
pub struct HandlerContext<'a> {
    pub shared: &'a Shared,
    /// The connection's session (txn queue, channels, bytes_processed…).
    pub session: &'a mut Session,
    /// The parsed command message (`[b"SET", b"k", b"v"]`).
    pub msg: crate::Msg,
    /// Parsed command — set by the pipeline after parsing `msg[0]`.
    pub command: Option<crate::commands::Command>,
    /// `time.time()` captured when the message was dequeued.
    pub now: f64,
    /// AOF replay mode: bypasses auth, never commits. PY: `is_aof=True`.
    pub is_aof_replay: bool,
    /// WRITE commands that succeeded — consumed by the connection layer
    /// for AOF append + replica broadcast (see `server.rs`).
    pub committed: Vec<crate::Msg>,
    /// Connection type — a replica connection silences most commands (Q12).
    pub connection_type: crate::state::meta::ConnectionType,
}

impl<'a> HandlerContext<'a> {
    /// A normal client/replica message.
    pub fn new(
        shared: &'a Shared,
        session: &'a mut Session,
        msg: crate::Msg,
        now: f64,
        is_replication_connection: bool,
    ) -> Self {
        Self {
            shared,
            session,
            msg,
            command: None,
            now,
            is_aof_replay: false,
            committed: Vec::new(),
            connection_type: if is_replication_connection {
                crate::state::meta::ConnectionType::Replication
            } else {
                crate::state::meta::ConnectionType::Client
            },
        }
    }

    /// The AOF replayer's context: `is_aof=True`, no real session.
    pub fn new_replay(
        shared: &'a Shared,
        session: &'a mut Session,
        msg: crate::Msg,
        now: f64,
    ) -> Self {
        Self {
            shared,
            session,
            msg,
            command: None,
            now,
            is_aof_replay: true,
            committed: Vec::new(),
            connection_type: crate::state::meta::ConnectionType::Client,
        }
    }

    /// Is this connection a replica-to-master stream? (Q12 silencing.)
    pub fn is_replication_connection(&self) -> bool {
        self.connection_type == crate::state::meta::ConnectionType::Replication
    }

    /// The server's role (master/slave) — drives INFO/REPLCONF behavior.
    pub fn role(&self) -> crate::state::meta::Role {
        self.shared.meta.read().replication.role
    }
}