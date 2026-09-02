//! Replication helpers — port of `app/replication.py` + the slave bootstrap.
//!
//! ## The replica handshake (master ← replica)
//!
//! ```text
//! replica → PING                      master → +PONG
//! replica → REPLCONF listening-port P master → +OK
//! replica → REPLCONF capa psync2      master → +OK
//! replica → PSYNC ? -1                master → +FULLRESYNC <id> <offset>
//!                                      master → $N\r\n<RDB bytes>
//! … then the master streams write commands as they commit.
//! ```
//!
//! ## Bootstrap rules (PY `is_bootstrap_sequence` / `is_broadcast_message`)
//!
//! The master must NOT broadcast the handshake replies; the check matches
//! `msg[0]` and `msg[1]` against the handshake command set
//! (`[PING], [REPLCONF listening-port …], [REPLCONF capa …], [PSYNC ? …]`).
//! Broadcast otherwise requires: command in the table, kind ∈ {WRITE,
//! INTERNAL}, `len(msg) > 1`, `msg[1] != ACK`.

pub mod bootstrap;

use crate::commands::{self, CommandKind};
use crate::Msg;

/// PY: `is_bootstrap_sequence(msg)` — is this message part of the handshake?
pub fn is_bootstrap_sequence(msg: &Msg) -> bool {
    if msg.len() < 2 {
        return false;
    }
    let name_ok = |expected: &[u8]| msg[0].eq_ignore_ascii_case(expected);
    let arg_ok = |expected: &[u8]| msg[1].eq_ignore_ascii_case(expected);
    (name_ok(b"PING") && arg_ok(b"LISTENING-PORT"))
        || (name_ok(b"REPLCONF") && (arg_ok(b"LISTENING-PORT") || arg_ok(b"CAPA")))
        || (name_ok(b"PSYNC"))
}

/// PY: `is_broadcast_message(msg)` — should a committed message be
/// forwarded to replicas?
pub fn is_broadcast_message(msg: &Msg) -> bool {
    if msg.is_empty() || msg.len() <= 1 {
        return false;
    }
    let Some(cmd) = commands::parse_command(&msg[0]) else {
        return false;
    };
    let Some(spec) = commands::spec(cmd) else {
        return false;
    };
    let kind_ok = matches!(spec.kind, CommandKind::Write | CommandKind::Internal);
    kind_ok
        && !is_bootstrap_sequence(msg)
        && msg[1] != crate::Bytes::from_static(b"ACK")
}

/// The handshake request list — PY `get_slave_bootstrap_req_res`.
/// Each entry is (request, expected-response-kind) where the kind mirrors
/// the Python `res` values: literal bytes or a predicate ("contains
/// FULLRESYNC").
pub fn slave_bootstrap_steps(serving_port: u16) -> Vec<(Msg, StepExpect)> {
    let b = crate::Bytes::from;
    let port_arg: crate::Bytes = serving_port.to_string().into();
    vec![
        (vec![b("PING")], StepExpect::Exact(b("PONG"))),
        (
            vec![b("REPLCONF"), b("listening-port"), port_arg],
            StepExpect::Exact(b("OK")),
        ),
        (
            vec![b("REPLCONF"), b("capa"), b("psync2")],
            StepExpect::Exact(b("OK")),
        ),
        (vec![b("PSYNC"), b("?"), b("-1")], StepExpect::Fullresync),
    ]
}

/// What the replica expects back for each handshake step.
pub enum StepExpect {
    /// Exact simple-string payload (`b"PONG"` / `b"OK"`).
    Exact(crate::Bytes),
    /// Any message containing `FULLRESYNC` (PY used a lambda predicate).
    Fullresync,
}

impl StepExpect {
    /// PY: `(isinstance(res, bytes) and msg != res) or (callable(res) and
    /// not res(msg))` decides "unexpected" (logged, ignored) vs expected.
    pub fn matches(&self, msg: &crate::resp::RespIn) -> bool {
        match self {
            StepExpect::Exact(expected) => {
                matches!(msg, crate::resp::RespIn::Simple(b) if b == expected)
            }
            StepExpect::Fullresync => match msg {
                crate::resp::RespIn::Simple(b) => {
                    windows_contains(b, b"FULLRESYNC")
                }
                crate::resp::RespIn::Bulk(Some(b)) => windows_contains(b, b"FULLRESYNC"),
                _ => false,
            },
        }
    }
}

/// Substring check for `Bytes` (`b.contains(b"FULLRESYNC")` reads badly).
fn windows_contains(haystack: &crate::Bytes, needle: &[u8]) -> bool {
    if haystack.len() < needle.len() {
        return false;
    }
    haystack
        .windows(needle.len())
        .any(|w| w == needle)
}