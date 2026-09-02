//! Stream orchestration: `XADD`, `XRANGE`, `XREAD` (+ the GEOPOS wrapper).
//!
//! Port of `handler.py::_handle_stream_command` + `_handle_geo_command`.
//!
//! ## XREAD BLOCK (the interesting part)
//!
//! PY polls every **1 ms** with the key lock released between attempts,
//! using a per-(stream, client) wait registry (`bl_xread_wait`) exactly like
//! BLPOP. `$`-mode (only-new-entries) compares the entry's stored
//! `inserted_at` against the command's `now`.
//!
//! Response shapes (live-verified):
//! ```text
//! XADD k 1-1 f v          → $3\r\n1-1\r\n
//! XRANGE k - +           → nested arrays
//! XREAD STREAMS k 1-1     → per-stream rows (or *-1 when nothing qualifies)
//! XREAD BLOCK 100 STREAMS k $ → *-1 on timeout (after ~100 ms)
//! ```

use crate::commands::Command;
use crate::handler::{context::HandlerContext, HandlerResult};
use crate::resp::{encode, Hint, Out};

pub async fn handle_stream_command(ctx: &mut HandlerContext<'_>, command: Command) -> HandlerResult {
    match command {
        // ── XADD ─────────────────────────────────────────────────────────
        Command::Xadd => {
            let key = ctx
                .msg
                .get(1)
                .cloned()
                .ok_or_else(|| fatal("XADD: missing key"))?;
            let result = {
                let _lock = ctx.shared.key_locks.hold(vec![key]).await;
                let mut store = ctx.shared.store.write();
                crate::commands::streams::xadd(&ctx.msg, &mut store, ctx.now)
            };
            match result {
                Ok((_, resp)) => {
                    ctx.committed.push(ctx.msg.clone());
                    Ok(Some(encode(&resp)))
                }
                // PY: XADD failures encode the exception message as -ERR.
                Err(e) => Ok(Some(encode(&Out::from_redis_error(&e)))),
            }
        }

        // ── XRANGE ────────────────────────────────────────────────────────
        Command::Xrange => {
            let key = ctx
                .msg
                .get(1)
                .cloned()
                .ok_or_else(|| fatal("XRANGE: missing key"))?;
            let _lock = ctx.shared.key_locks.hold(vec![key]).await;
            let (_, resp) =
                crate::commands::streams::xrange(&ctx.msg, &ctx.shared.store.read())?;
            Ok(Some(encode(&resp)))
        }

        // ── XREAD (non-blocking + BLOCK) ──────────────────────────────────
        Command::Xread => {
            handle_xread(ctx).await
        }

        other => Err(fatal(format!("{other:?} routed to handle_stream_command"))),
    }
}

/// XREAD with optional BLOCK — port of the XREAD branch in
/// `_handle_stream_command` (poll loop + `bl_xread_wait` registry).
async fn handle_xread(ctx: &mut HandlerContext<'_>) -> HandlerResult {
    let is_blocking = ctx
        .msg
        .get(1)
        .map(|b| b.eq_ignore_ascii_case(b"BLOCK"))
        .unwrap_or(false);

    // PY: `stream_name = msg[4]` when blocking; the registry key.
    let stream_key = if is_blocking {
        ctx.msg
            .get(4)
            .cloned()
            .ok_or_else(|| fatal("XREAD BLOCK: missing stream"))?
    } else {
        // Non-blocking uses the first stream after STREAMS for registry
        // purposes — actually PY never registers for non-blocking reads.
        crate::Bytes::new()
    };

    // Blocking timeout: msg[2] in ms; "0" = block forever (inf).
    let timeout_secs: f64 = if is_blocking {
        let ms = ctx
            .msg
            .get(2)
            .and_then(|b| std::str::from_utf8(b).ok())
            .and_then(|s| s.parse::<f64>().ok())
            .unwrap_or(0.0);
        if ms == 0.0 {
            f64::INFINITY
        } else {
            ms / 1000.0
        }
    } else {
        0.0
    };

    // PY strips BLOCK <ms> from the message before the attempt:
    let attempt_msg: crate::Msg = if is_blocking {
        let mut m = vec![ctx.msg[0].clone()];
        m.extend_from_slice(&ctx.msg[3..]);
        m
    } else {
        ctx.msg.clone()
    };

    // Register the waiter after the first attempt (mirrors PY ordering);
    // for the first attempt we just run it directly.
    let first = {
        // Lock the involved stream keys (PY: `_xread_keys` → STREAMS section).
        let keys = xread_keys(&ctx.msg);
        let _lock = ctx.shared.key_locks.hold(keys).await;
        crate::commands::streams::xread(&attempt_msg, &ctx.shared.store.read(), ctx.now, is_blocking)?
    };

    if !is_blocking {
        return Ok(Some(match first {
            None => encode(&Out::NilArray), // PY: hint="nil" when no resp
            Some(rows) => encode(&Out::Array(rows)),
        }));
    }

    // ── blocking path ─────────────────────────────────────────────────────
    let client_id = ctx.session.client_id.clone();
    let deadline = ctx.now + timeout_secs;
    {
        let mut reg = ctx.shared.bl_xread_wait.lock();
        reg.register(&stream_key, &client_id, deadline);
    }

    let mut waited_for = 0.0f64;
    loop {
        let resp = {
            let keys = xread_keys(&ctx.msg);
            let _lock = ctx.shared.key_locks.hold(keys).await;
            crate::commands::streams::xread(&attempt_msg, &ctx.shared.store.read(), ctx.now + waited_for, is_blocking)?
        };

        let registered = {
            let reg = ctx.shared.bl_xread_wait.lock();
            reg.deadline(&stream_key, &client_id)
        };
        match registered {
            None => return Ok(Some(encode(&Out::NilArray))),
            Some(d) => {
                let satisfied = match &resp {
                    Some(_) => waited_for <= d,
                    None => waited_for > d,
                };
                if satisfied {
                    let mut reg = ctx.shared.bl_xread_wait.lock();
                    reg.remove(&stream_key, &client_id);
                    return Ok(Some(match resp {
                        Some(rows) => encode(&Out::Array(rows)),
                        None => encode(&Out::NilArray),
                    }));
                }
            }
        }

        waited_for += crate::constants::XREAD_POLL_INTERVAL_MS as f64 / 1000.0;
        tokio::time::sleep(std::time::Duration::from_millis(
            crate::constants::XREAD_POLL_INTERVAL_MS,
        ))
        .await;
    }
}

/// PY `_xread_keys`: the stream keys between `STREAMS` and the first `-`
/// containing element. Handles the optional `BLOCK <ms>` prefix.
fn xread_keys(msg: &[crate::Bytes]) -> Vec<crate::Bytes> {
    if msg.len() < 3 {
        return vec![];
    }
    let start_index = if msg[1].eq_ignore_ascii_case(b"BLOCK") { 4 } else { 2 };
    let mut time_index = start_index;
    while time_index < msg.len()
        && !msg[time_index].contains(&b'-')
        && msg[time_index] != crate::Bytes::from_static(b"$")
    {
        time_index += 1;
    }
    msg[start_index..time_index.min(msg.len())].to_vec()
}

/// GEOPOS wrapper — port of `handler.py::_handle_geo_command` (GEOPOS arm):
/// runs `commands::geo::geopos` under the key lock and returns its
/// ArrayHints encoding directly.
pub async fn handle_geopos(ctx: &mut HandlerContext<'_>) -> HandlerResult {
    let key = ctx
        .msg
        .get(1)
        .cloned()
        .ok_or_else(|| fatal("GEOPOS: missing key"))?;
    let _lock = ctx.shared.key_locks.hold(vec![key]).await;
    let (_, resp) = crate::commands::geo::geopos(&ctx.msg, &ctx.shared.store.read())?;
    Ok(Some(encode(&resp)))
}

/// Helper: build a Fatal error tersely.
fn fatal(msg: impl Into<String>) -> crate::error::RedisError {
    crate::error::RedisError::Fatal(msg.into())
}

/// Keep the Hint import referenced (used by future per-command hints).
#[allow(dead_code)]
fn _hint_check(_h: Hint) {}