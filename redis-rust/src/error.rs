//! Error types shared across the crate.
//!
//! The Python server has no unified error channel: command functions raise
//! arbitrary Python exceptions, and the *exact message text* of those
//! exceptions is what clients see on the wire (e.g. `-ERR value is not an
//! integer or out of range` comes from a `TypeError` raised in `incr.py`).
//! Therefore this module is the single source of truth for every error string
//! we must reproduce byte-for-byte.
//!
//! Two severity classes exist, mirroring Python's actual behavior:
//!
//! * [`RedisError::Cmd`] — a command-level failure. Python catches these only
//!   for commands registered with `catch_errors=True` (INCR) or in the EXEC
//!   loop; otherwise the exception **kills the connection** (see
//!   [`RedisError::Fatal`]).
//! * [`RedisError::Fatal`] — an exception Python does not catch: the handler
//!   writes `-<message>\r\n` … actually nothing at all in most cases; the
//!   `client_connected` loop simply dies and the socket closes. To keep the
//!   same externally visible behavior (client sees connection close) the
//!   connection task returns this error and terminates the session.

use std::fmt;

/// Every error string below was copied from the Python sources / verified live.
#[derive(Debug, Clone, PartialEq)]
pub enum RedisError {
    /// `-ERR value is not an integer or out of range`
    /// (PY: `TypeError("ERR value is not an integer or out of range")` in `cmd/incr.py`)
    IncrNotInteger,
    /// `-ERR The ID specified in XADD must be greater than 0-0`
    /// (PY: `TypeError(...)` in `cmd/xadd.py::_not_zero`)
    XaddZeroId,
    /// `-ERR The ID specified in XADD is equal or smaller than the target stream top item`
    /// (PY: `TypeError(...)` in `cmd/xadd.py::_generate_half_sequence` / `_is_valid`)
    XaddTooSmall,
    /// `-ERR invalid longitude,latitude pair <lat>,<lon>`
    /// (PY: `TypeError(f"ERR invalid longitude,latitude pair {lat},{lon}")` in `cmd/geo.py`)
    GeoInvalidPair { lat: String, lon: String },
    /// `-ERR EXEC without MULTI` / `-ERR DISCARD without MULTI`
    ExecWithoutMulti,
    DiscardWithoutMulti,
    /// `-ERR WATCH inside MULTI is not allowed`
    WatchInsideMulti,
    /// `-NOAUTH Authentication required.`
    NoAuth,
    /// `-WRONGPASS invalid username-password pair or user is disabled.`
    WrongPass,
    /// The subscribe-mode rejection. PY builds it with the *lowercased command
    /// name*; we format it identically.
    SubscribeModeViolation(String),
    /// Unknown `ACL` subcommand → PY returns plain `default` (see handler);
    /// kept for completeness.
    AclUnknown,
    /// A fatal, un-classified failure. The Python server would let a Python
    /// exception escape and the connection dies; see [`RedisError`] docs.
    /// The string here is only for logs, not the wire.
    Fatal(String),
}

impl RedisError {
    /// The exact RESP error payload (without the leading `-` / trailing CRLF).
    pub fn message(&self) -> String {
        match self {
            Self::IncrNotInteger => "ERR value is not an integer or out of range".into(),
            Self::XaddZeroId => "ERR The ID specified in XADD must be greater than 0-0".into(),
            Self::XaddTooSmall => {
                "ERR The ID specified in XADD is equal or smaller than the target stream top item"
                    .into()
            }
            Self::GeoInvalidPair { lat, lon } => {
                format!("ERR invalid longitude,latitude pair {lat},{lon}")
            }
            Self::ExecWithoutMulti => "ERR EXEC without MULTI".into(),
            Self::DiscardWithoutMulti => "ERR DISCARD without MULTI".into(),
            Self::WatchInsideMulti => "ERR WATCH inside MULTI is not allowed".into(),
            Self::NoAuth => "NOAUTH Authentication required.".into(),
            Self::WrongPass => "WRONGPASS invalid username-password pair or user is disabled.".into(),
            Self::SubscribeModeViolation(cmd) => format!(
                "ERR Can't execute '{cmd}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
            ),
            Self::AclUnknown => "default".into(),
            Self::Fatal(m) => m.clone(),
        }
    }

    /// True when the Python server would have raised `TypeError` for this
    /// failure — the ONLY exception class `_message_handler` catches for
    /// registered commands (converted to a `-ERR` reply there). All the
    /// command-implementation errors above are Python TypeErrors; other
    /// exceptions (AttributeError, IndexError, KeyError, NotImplementedError)
    /// escape and kill the connection (see PLAN.md Q10).
    pub fn is_py_type_error(&self) -> bool {
        matches!(
            self,
            Self::IncrNotInteger
                | Self::XaddZeroId
                | Self::XaddTooSmall
                | Self::GeoInvalidPair { .. }
        )
    }
}

impl fmt::Display for RedisError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.message())
    }
}

impl std::error::Error for RedisError {}

/// Convenience alias used by command implementations:
/// `Result<T, RedisError>`.
pub type CmdResult<T> = Result<T, RedisError>;