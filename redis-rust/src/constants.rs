//! Server-wide constants.
//!
//! Port of `app/constants.py`. Defaults must match Python exactly because
//! `CONFIG GET` (and the tests) read them back.

use std::path::PathBuf;

/// Directory used for `--dir` when the flag is omitted.
///
/// PY: `BASE_DIR = Path(__file__).resolve().parent` — i.e. the `app/` package
/// directory. Here we use the crate root's parent-of-parent so relative RDB
/// lookups behave like "the repo checkout"; see `cli.rs` for how `--dir`
/// interacts with it.
pub fn base_dir() -> PathBuf {
    // current working directory, matching how the Python server is launched
    // (`uv run -m app.main` from the repo root).
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}

pub const DEFAULT_HOST: &str = "localhost";
pub const DEFAULT_PORT: u16 = 6379;
pub const DEFAULT_DB_FILENAME: &str = "rdb.hex";

pub const DEFAULT_APPENDONLY: &str = "no";
pub const DEFAULT_APPEND_DIRNAME: &str = "appendonlydir";
pub const DEFAULT_APPEND_FILENAME: &str = "appendonly.aof";
pub const DEFAULT_APPEND_FSYNC: &str = "everysec";

/// PY: fixed replid constant (never regenerated in this implementation).
pub const DEFAULT_MASTER_REPL_ID: &str = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
pub const INITIAL_REPLICATION_OFFSET: u64 = 0;

pub const READ_CHUNK_SIZE: usize = 1024;

/// Sentinel "no expiry" value stored in scalar records.
/// PY: `NO_EXPIRY = -1` (compared with `ttl >= now`, so any negative works).
pub const NO_EXPIRY: f64 = -1.0;

/// BLPOP polls the list every 10 ms (PY: `BLPOP_POLL_INTERVAL_SECONDS = 0.01`).
pub const BLPOP_POLL_INTERVAL_MS: u64 = 10;

/// XREAD BLOCK polls every 1 ms (PY: `XREAD_POLL_INTERVAL_SECONDS = 0.001`).
pub const XREAD_POLL_INTERVAL_MS: u64 = 1;

/// WAIT polls replica ACKs every 100 ms (PY: 0.1 s sleep / 100 ms step).
pub const WAIT_POLL_INTERVAL_MS: u64 = 100;