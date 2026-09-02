//! # cc-redis — a Rust port of the Python Redis-compatible server
//!
//! This crate reimplements the Python server living in `../app/`. The overall
//! goal is **byte-for-byte wire parity** with the Python implementation, with
//! two classes of intentional deviations:
//!
//! 1. **Fixed bugs** (see PLAN.md §3, decisions §10):
//!    * `LPOP` on an empty/missing list now returns `$-1` instead of killing
//!      the connection.
//!    * `SET key value EX/PX ...` now parses the expiry correctly (the Python
//!      server expires such keys instantly — verified live).
//!    * The slave bootstrap now reads until a RESP message is complete instead
//!      of a single 1024-byte chunk.
//!    * The RESP decoder buffers partial frames instead of crashing.
//!    * `XADD key * ...` on a non-empty stream and `XRANGE` on a missing key no
//!      longer kill the connection (Python crashed with `AttributeError`
//!      because generated ids are stored as raw bytes, and missing keys
//!      produced bare `None` returns).
//!
//! 2. **Ergonomic internal improvements** that do not change the wire behavior
//!    (typed `Entry` enum instead of Python dicts, direct method calls instead
//!    of the callback-bundle pattern, etc.).
//!
//! ## Module map (Python → Rust)
//!
//! | Python (`app/`)            | Rust (`src/`)                        |
//! |----------------------------|--------------------------------------|
//! | `main.py` / `server.py`    | `main.rs` / `server.rs`              |
//! | `resp.py`                  | `resp/` (decoder + encoder)          |
//! | `store.py`                 | `store/`                             |
//! | `models.py` + `client_session.py` | `state/`                     |
//! | `commands.py` + `cmd/`     | `commands/`                         |
//! | `handler.py`               | `handler/`                           |
//! | `aof.py` / `rdb.py`        | `persistence/`                       |
//! | `replication.py`           | `replication/`                       |
//! | `server_state.py`          | `state/slaves.rs` + `state/pubsub.rs`|
//!
//! ## Navigation tips for a human reader
//!
//! * Start in [`main`] → [`server`] to see the process lifecycle.
//! * Every command implementation states which Python function it ports, and
//!   every subtle behavior links back to a PLAN.md quirk number (Q1…Q23).
//! * Comments prefixed with `PY:` mark places where the Rust code intentionally
//!   differs from the literal Python source, with the reason.

pub mod commands;
pub mod constants;
pub mod error;
pub mod handler;
pub mod persistence;
pub mod replication;
pub mod resp;
pub mod server;
pub mod state;
pub mod store;

/// A parsed client command: `SET key value` arrives as `[b"SET", b"key", b"value"]`.
///
/// The Python server passes raw parsed lists around; commands then index
/// `msg[1]`, `msg[2]`, … and assume those elements are `bytes`. Integer RESP
/// arguments (`:5\r\n`) would crash Python (`.decode()` on an int). Here we
/// normalize every argument to `Bytes` at parse time — a safe superset.
pub type Msg = Vec<Bytes>;

pub use bytes::Bytes;