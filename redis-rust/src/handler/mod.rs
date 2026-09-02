//! # Command dispatch pipeline.
//!
//! Port of `app/handler.py` — the heart of the server. This module owns the
//! *order* in which every concern is checked; the individual command
//! implementations live in `crate::commands`.
//!
//! ## The pipeline (must match Python exactly — tests depend on it)
//!
//! ```text
//! message_handler(msg):
//!   0. if msg is not an array → ignore (no response, connection lives)
//!   1. parse command name (unknown → ignore, no response)          [Q18]
//!   2. if NOT AOF-replay:
//!        a. AUTH is handled FIRST (before everything else)       [Q14]
//!        b. auth gate: needs_auth && !has_auth → -NOAUTH ...
//!   3. subscribe-mode gate: if any channels subscribed and command
//!      not in SUBSCRIBE_MODE_COMMANDS → -ERR Can't execute '...'
//!      (PING in this mode → *2 pong "")
//!   4. transaction branch: in-txn OR MULTI/EXEC/DISCARD
//!   5. WATCH / UNWATCH
//!   6. registered dispatch commands (17) — per-key lock, catch_errors
//!   7. PING / ECHO / TYPE
//!   8. LLEN / BLPOP
//!   9. XADD / XRANGE / XREAD
//!  10. INFO / REPLCONF / PSYNC / WAIT
//!  11. CONFIG GET
//!  12. SUBSCRIBE / UNSUBSCRIBE
//!  13. PUBLISH
//!  14. GEOPOS
//!  15. ACL
//!      (unknown/QUIT/RESET/PSUBSCRIBE/... → no response)          [Q18]
//! ```
//!
//! ## What "committed messages" means
//!
//! Write commands append themselves to `ctx.committed` so the connection
//! layer can — *after* the response is computed — (a) append to the AOF and
//! (b) broadcast to replicas (see `server.rs::persist_and_replicate`).
//! Transaction EXECs commit their queued writes the same way, and a watch
//! abort clears the list (nothing gets replicated) — the Python tests assert
//! both behaviors.
//!
//! ## HandlerContext
//!
//! Python threads 8+ positional parameters through every handler function
//! (`_message_handler(msg, kv, meta, blpop_wait, client_id, now, callbacks,
//! bytes_processed, committed_messages)`); we bundle them into one struct
//! (see `context.rs`).

pub mod acl_cmds;
pub mod basic;
pub mod config_cmd;
pub mod context;
pub mod list_gate;
pub mod pubsub_cmds;
pub mod replication_cmds;
pub mod stream_gate;
pub mod txn;

use bytes::Bytes;

use crate::commands::{self, Command};
use crate::error::RedisError;
use crate::resp::{encode, Hint, Out};
use crate::state::Shared;

use context::HandlerContext;

/// Result of handling one message.
///
/// * `Out` — the encoded response to write back (already encoded to bytes
///   because the response may be an `Out` with hints — encoding once here
///   keeps the connection layer simple).
/// * `None` — no response (unknown command, replica-silenced command, etc).
/// * `Err(Fatal)` — the Python server would have died here; the connection
///   closes (with no bytes written in most cases — see `server.rs`).
pub type HandlerResult = Result<Option<Bytes>, RedisError>;

/// The full pipeline — port of `handler.py::_message_handler`.
pub async fn message_handler(ctx: &mut HandlerContext<'_>) -> HandlerResult {
    // ── 0. Only arrays are commands ──────────────────────────────────────
    let command = match commands::parse_command(&ctx.msg[0]) {
        Some(c) => c,
        // PY: `if command is None: return` — unknown command: no response.
        None => return Ok(None),
    };
    ctx.command = Some(command);

    // ── 2. Auth (skipped entirely for AOF replay) — Q14 ──────────────────
    if !ctx.is_aof_replay {
        if command == Command::Auth {
            return acl_cmds::handle_auth(ctx).await;
        }
        let (needs_auth, has_auth) = {
            let acl = ctx.shared.acl.read();
            (
                ctx.session.needs_auth(&acl),
                ctx.session.has_auth(&acl),
            )
        };
        if needs_auth && !has_auth {
            return Ok(Some(encode(&Out::from_redis_error(&RedisError::NoAuth))));
        }
    }

    // ── 3. Subscribe-mode gate ───────────────────────────────────────────
    if ctx.session.channel_count() > 0 && !commands::subscribe_mode_command(command) {
        return Ok(Some(encode(&Out::from_redis_error(
            &RedisError::SubscribeModeViolation(command.lower()),
        ))));
    }
    // PY handles the PING special case inside the same gate:
    if ctx.session.channel_count() > 0 && command == Command::Ping {
        return Ok(Some(encode(&Out::Array(vec![
            Out::bulk_str("pong"),
            Out::bulk_str(""),
        ]))));
    }

    // ── 4. Transaction branch ────────────────────────────────────────────
    let in_txn = ctx.session.load_multi().is_some();
    let is_txn_command = matches!(command, Command::Multi | Command::Exec | Command::Discard);
    if in_txn || is_txn_command {
        if let Some(resp) = txn::handle_transaction_command(ctx, command).await? {
            return Ok(Some(resp));
        }
        // PY: `if resp: return resp` — a falsy response (None) falls through.
    }

    // ── 5. WATCH / UNWATCH ───────────────────────────────────────────────
    if matches!(command, Command::Watch | Command::Unwatch) {
        return txn::handle_watch_command(ctx, command).await;
    }

    // ── 6. Registered dispatch commands ──────────────────────────────────
    // PY (handler.py::_message_handler) wraps this whole branch in
    // `try: ... except TypeError as e: encode(Error(e))` — so ANY
    // TypeError-class failure from a registered command becomes a
    // `-ERR ...` reply instead of killing the connection. Our RedisError
    // variants carry exactly those Python TypeError texts (error.rs);
    // `is_py_type_error()` identifies them.
    if commands::is_registered(command) {
        return match handle_registered_command(ctx, command).await {
            Err(e) if e.is_py_type_error() => Ok(Some(crate::resp::encode(
                &crate::resp::Out::from_redis_error(&e),
            ))),
            other => other,
        };
    }

    // ── 7. PING / ECHO / TYPE ────────────────────────────────────────────
    if matches!(command, Command::Ping | Command::Echo | Command::Type) {
        return basic::handle_basic(ctx, command).await;
    }

    // ── 8. LLEN / BLPOP ─────────────────────────────────────────────────
    if matches!(command, Command::Llen | Command::Blpop) {
        return list_gate::handle_list_command(ctx, command).await;
    }

    // ── 9. XADD / XRANGE / XREAD ────────────────────────────────────────
    if matches!(command, Command::Xadd | Command::Xrange | Command::Xread) {
        return stream_gate::handle_stream_command(ctx, command).await;
    }

    // ── 10. INFO / REPLCONF / PSYNC / WAIT ───────────────────────────────
    if matches!(
        command,
        Command::Info | Command::Replconf | Command::Psync | Command::Wait
    ) {
        return replication_cmds::handle_replication_command(ctx, command).await;
    }

    // ── 11. CONFIG ──────────────────────────────────────────────────────
    if command == Command::Config {
        return config_cmd::handle_config_command(ctx).await;
    }

    // ── 12. SUBSCRIBE / UNSUBSCRIBE ─────────────────────────────────────
    if matches!(command, Command::Subscribe | Command::Unsubscribe) {
        return pubsub_cmds::handle_subscribe_command(ctx, command).await;
    }

    // ── 13. PUBLISH ─────────────────────────────────────────────────────
    if command == Command::Publish {
        return pubsub_cmds::handle_publish(ctx).await;
    }

    // ── 14. GEOPOS ───────────────────────────────────────────────────────
    if command == Command::Geopos {
        return stream_gate::handle_geopos(ctx).await;
    }

    // ── 15. ACL ──────────────────────────────────────────────────────────
    if command == Command::Acl {
        return acl_cmds::handle_acl(ctx).await;
    }

    // PSUBSCRIBE / PUNSUBSCRIBE / QUIT / RESET / anything else → no
    // response, connection lives on (Q18).
    Ok(None)
}

/// The "registered" path — port of `_handle_registered_command`.
///
/// Acquires the per-key lock for the command's key, runs the implementation,
/// applies `response_value` + `hint`, and records the message in
/// `ctx.committed` for WRITE commands (AOF + replication).
async fn handle_registered_command(ctx: &mut HandlerContext<'_>, command: Command) -> HandlerResult {
    let spec = commands::spec(command)
        .expect("registered commands always have a spec");
    let keys = spec.keys_for(&ctx.msg);
    let _lock = ctx.shared.key_locks.hold(keys).await;

    let now = ctx.now;
    let result: Result<(crate::commands::strings::Touched, Out), RedisError> = {
        // Take the write lock only for the store operations (short critical
        // section; the key lock provides the command-level serialization).
        let mut store = ctx.shared.store.write();
        match command {
            Command::Set => crate::commands::strings::setk(&ctx.msg, &mut store, now),
            Command::Get => crate::commands::strings::getk(&ctx.msg, &store, now),
            Command::Incr => crate::commands::strings::incr(&ctx.msg, &mut store, now),
            Command::Keys => crate::commands::strings::keys(&ctx.msg, &store, now),
            Command::Rpush | Command::Lpush => crate::commands::lists::push(&ctx.msg, &mut store),
            Command::Lpop => crate::commands::lists::pop(&ctx.msg, &mut store),
            Command::Lrange => crate::commands::lists::lrange(&ctx.msg, &store),
            Command::Zadd => crate::commands::zsets::zadd(&ctx.msg, &mut store),
            Command::Zrank => crate::commands::zsets::zrank(&ctx.msg, &store),
            Command::Zrange => crate::commands::zsets::zrange(&ctx.msg, &store),
            Command::Zcard => crate::commands::zsets::zcard(&ctx.msg, &store),
            Command::Zscore => crate::commands::zsets::zscore(&ctx.msg, &store),
            Command::Zrem => crate::commands::zsets::zrem(&ctx.msg, &mut store),
            Command::Geoadd => crate::commands::geo::geoadd(&ctx.msg, &mut store),
            Command::Geodist => crate::commands::geo::geodist(&ctx.msg, &store),
            Command::Geosearch => crate::commands::geo::geosearch(&ctx.msg, &store),
            other => {
                return Err(RedisError::Fatal(format!(
                    "command {other:?} routed to registered dispatch without an impl"
                )))
            }
        }
    };

    let (touched, value) = match result {
        Ok(v) => v,
        Err(e) => {
            // PY: `if not spec.catch_errors: raise` — only INCR maps command
            // errors to -ERR; everything else kills the connection.
            if spec.catch_errors {
                return Ok(Some(encode(&Out::from_redis_error(&e))));
            }
            return Err(e);
        }
    };
    let _ = touched; // registered path applies changes directly to the live store

    if spec.kind == commands::CommandKind::Write {
        ctx.committed.push(ctx.msg.clone());
    }
    let shaped = commands::shape_response(&spec, &value);
    // The table hints: SET → simple ("+OK"), ZRANK nil list handling, etc.
    let hint = spec.hint;
    let encoded = match (&shaped, hint) {
        // PY encodes `(result, hint)` from the table for every command:
        // encode(result, hint=spec.hint)
        (out, h) => encode_hinted(out, h),
    };
    Ok(Some(encoded))
}

/// Encode with the table hint, reproducing Python's hint application.
fn encode_hinted(out: &Out, hint: Hint) -> Bytes {
    crate::resp::encode_with_hint(out, hint)
}

/// Entry point used by the AOF replayer — port of `replay_aof` +
/// `noop_handler_callbacks` + `is_aof=True`.
///
/// Runs the full pipeline but: no auth gate, nothing committed (no AOF
/// re-write, no replication), and no session state touched.
pub async fn replay_message(shared: &Shared, msg: crate::Msg, now: f64) -> Option<Bytes> {
    let (tx, _rx) = tokio::sync::mpsc::channel(1);
    let mut session = crate::state::session::Session::new(tx);
    let mut ctx = HandlerContext::new_replay(shared, &mut session, msg, now);
    message_handler(&mut ctx).await.ok().flatten()
}