//! Transaction commands: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`.
//!
//! Port of `handler.py::_handle_transaction_command` +
//! `_handle_watch_command` (the most intricate part of the Python server).
//!
//! ## The EXEC algorithm (reproduced faithfully)
//!
//! ```text
//! 1. Check MULTI is open (else -ERR EXEC without MULTI).
//! 2. Collect queued messages + all WATCHed keys.
//! 3. Acquire per-key locks for every key any queued command touches,
//!    plus every WATCHed key (sorted order, like PY).
//! 4. Snapshot the WHOLE store (deep copy — Q22).
//! 5. For each queued message:
//!      a. run it against the snapshot,
//!      b. if it is a WRITE command:
//!           - apply its res_kv to the snapshot, record the touched key,
//!           - WATCH validation: if the touched key is watched and the live
//!             store disagrees with the snapshot → ABORT,
//!           - add the message to ctx.committed (for AOF + replication),
//!      c. further WATCH validation: every watched key must still match the
//!         snapshot,
//!      d. collect the per-command response (or its error).
//! 6. ABORT (any watch conflict) → clear ctx.committed, discard everything,
//!    respond *-1 (nil array).
//! 7. SUCCESS → flush ONLY the touched keys into the live store, respond
//!    with *N per-item (value, hint) frames.
//! ```
//!
//! Per-item errors: PY catches `TypeError` per queued command and appends it
//! as an error response — the transaction continues (other items still run).
//!
//! ## The MULTI queuing rule
//!
//! While a MULTI is open, a command is *queued* (→ `+QUEUED`) when it is in
//! the COMMANDS table (registered + XADD/XRANGE/XREAD/REPLCONF/CONFIG/GEOPOS)
//! **or** is MULTI itself (nested MULTI replies `+OK` again — PY quirk).
//! Commands outside the table (PING, GET… no wait, GET *is* registered —
//! e.g. PING/ECHO/TYPE/INFO…) are handled *inline* even during a MULTI.
//!
//! ## WATCH
//!
//! `WATCH k...` deep-copies the current entries into `session.kv_watched`
//! (missing keys recorded as `None`); forbidden inside MULTI
//! (`-ERR WATCH inside MULTI is not allowed`). EXEC re-checks every watched
//! key against the *live* store after each queued write.

use crate::commands::{self, Command, CommandKind};
use crate::error::RedisError;
use crate::handler::{context::HandlerContext, HandlerResult};
use crate::resp::{encode, Hint, Out};
use crate::store::Store;

/// MULTI / EXEC / DISCARD (+ the queuing behavior for everything else).
pub async fn handle_transaction_command(
    ctx: &mut HandlerContext<'_>,
    command: Command,
) -> HandlerResult {
    match command {
        Command::Discard => {
            // PY: responds OK (or the error), then ALWAYS discards.
            let resp = if ctx.session.load_multi().is_none() {
                encode(&Out::from_redis_error(&RedisError::DiscardWithoutMulti))
            } else {
                encode(&Out::ok())
            };
            discard_all(ctx);
            Ok(Some(resp))
        }

        Command::Exec => handle_exec(ctx).await,

        Command::Multi => {
            // PY: `await callbacks.multi.init()` — MULTI inside MULTI
            // *resets* the queue (init_multi_wait replaces the list).
            ctx.session.init_multi();

            // PY then falls into the queuing branch: MULTI itself gets
            // queued when a MULTI is already open… reading the code:
            // `if await _check_if_in_txn(...) and command in COMMANDS or
            //  command is Command.MULTI:` — MULTI replies via multi():
            // len(multi_wait)==0 → "OK" (queue empty → not queued, +OK).
            let queued_empty = ctx.session.load_multi().map(|q| q.is_empty()).unwrap_or(true);
            if queued_empty {
                Ok(Some(encode(&Out::ok())))
            } else {
                // Unreachable in practice (init_multi just emptied it), kept
                // for structural parity with PY.
                Ok(Some(encode(&Out::simple("QUEUED"))))
            }
        }

        // ── Queuing: a command arrived while a MULTI is open ──────────────
        other => {
            let in_txn = ctx.session.load_multi().is_some();
            let queueable = commands::in_commands_table(other) || other == Command::Multi;
            if in_txn && queueable {
                // PY multi(): empty queue → returns (None, "OK") without
                // queuing (that is how MULTI responds +OK); non-empty →
                // (msg, "QUEUED").
                ctx.session.queue_multi(ctx.msg.clone());
                Ok(Some(encode(&Out::simple("QUEUED"))))
            } else {
                // PY returns None → the outer pipeline falls through to the
                // normal handling for this command.
                Ok(None)
            }
        }
    }
}

/// EXEC — see the module docs for the algorithm.
async fn handle_exec(ctx: &mut HandlerContext<'_>) -> HandlerResult {
    if ctx.session.load_multi().is_none() {
        // PY catches the exception and responds -ERR EXEC without MULTI
        // (plus discards everything).
        discard_all(ctx);
        return Ok(Some(encode(&Out::from_redis_error(&RedisError::ExecWithoutMulti))));
    }

    // 2. Collect queued messages + watch keys …
    let queued: Vec<crate::Msg> = ctx
        .session
        .load_multi()
        .cloned()
        .unwrap_or_default();
    let transaction_keys = collect_transaction_keys(ctx, &queued);

    // 3. Hold all involved keys for the whole EXEC.
    let _lock = ctx.shared.key_locks.hold(transaction_keys.clone()).await;

    // 4. Snapshot the whole store.
    let live_copy = ctx.shared.store.read().clone();
    ctx.session.init_snapshot(&live_copy);
    let mut snapshot: Store = live_copy;

    let mut responses: Vec<(Out, Hint)> = Vec::new();
    let mut aborted = false;

    for queued_msg in &queued {
        if queued_msg.is_empty() {
            continue;
        }
        let cmd = match commands::parse_command(&queued_msg[0]) {
            Some(c) => c,
            None => continue,
        };
        let spec = commands::spec(cmd);
        let hint = spec.map(|s| s.hint).unwrap_or(Hint::None);
        let now = ctx.now;

        // 5a. Run against the snapshot.
        let outcome: Result<(crate::commands::strings::Touched, Out), RedisError> = run_queued(
            cmd,
            queued_msg,
            &mut snapshot,
            now,
        );

        match outcome {
            Ok((touched, value)) => {
                // 5b. WRITE commands: apply to snapshot + watch checks.
                if matches!(spec.map(|s| s.kind), Some(CommandKind::Write)) {
                    if !touched.is_empty() {
                        ctx.session.update_snapshot(&touched);
                        ctx.committed.push(queued_msg.clone());
                        // WATCH validation on the touched key:
                        for (key, val) in &touched {
                            let watched = ctx.session.kv_watched.contains_key(key);
                            if watched {
                                let live_now = ctx.shared.store.read().get(key).cloned();
                                let snap_val = snapshot.get(key).cloned();
                                if live_now != snap_val && *val != snap_val.unwrap_or_else(|| val.clone()) {
                                    // Live store diverged from what we saw.
                                    aborted = true;
                                    break;
                                }
                            }
                        }
                    }
                }
                // 5c. Global watch validation (PY re-checks all watched keys
                // after every item):
                for (wk, wval) in &ctx.session.kv_watched {
                    let live_now = ctx.shared.store.read().get(wk).cloned();
                    if &live_now != wval {
                        // The live store changed for a watched key → abort.
                        aborted = true;
                        break;
                    }
                }
                if aborted {
                    break;
                }
                responses.push((shape_for(cmd, value), hint));
            }
            // Per-item TypeError → error response, transaction continues.
            Err(e) => responses.push((Out::from_redis_error(&e), Hint::None)),
        }
    }

    if aborted {
        // 6. ABORT: nothing is committed, reply nil array.
        ctx.committed.clear();
        discard_all(ctx);
        ctx.session.flush_snapshot_aborted();
        return Ok(Some(encode(&Out::NilArray)));
    }

    // 7. SUCCESS: flush touched keys, reply with per-item hints.
    ctx.session.flush_into(&mut ctx.shared.store.write());
    discard_all(ctx);
    Ok(Some(encode(&Out::ArrayHints(responses))))
}

/// Run one queued command against the snapshot store — the EXEC-side twin of
/// the registered-dispatch runner (PY: `_run_command` in the EXEC loop).
fn run_queued(
    cmd: Command,
    msg: &[crate::Bytes],
    snapshot: &mut Store,
    now: f64,
) -> Result<(crate::commands::strings::Touched, Out), RedisError> {
    match cmd {
        Command::Set => crate::commands::strings::setk(msg, snapshot, now),
        Command::Get => crate::commands::strings::getk(msg, snapshot, now),
        Command::Incr => crate::commands::strings::incr(msg, snapshot, now),
        Command::Keys => crate::commands::strings::keys(msg, snapshot, now),
        Command::Rpush | Command::Lpush => crate::commands::lists::push(msg, snapshot),
        Command::Lpop => crate::commands::lists::pop(msg, snapshot),
        Command::Lrange => crate::commands::lists::lrange(msg, snapshot),
        Command::Zadd => crate::commands::zsets::zadd(msg, snapshot),
        Command::Zrank => crate::commands::zsets::zrank(msg, snapshot),
        Command::Zrange => crate::commands::zsets::zrange(msg, snapshot),
        Command::Zcard => crate::commands::zsets::zcard(msg, snapshot),
        Command::Zscore => crate::commands::zsets::zscore(msg, snapshot),
        Command::Zrem => crate::commands::zsets::zrem(msg, snapshot),
        Command::Geoadd => crate::commands::geo::geoadd(msg, snapshot),
        Command::Geodist => crate::commands::geo::geodist(msg, snapshot),
        Command::Geosearch => crate::commands::geo::geosearch(msg, snapshot),
        Command::Xadd => crate::commands::streams::xadd(msg, snapshot, now),
        Command::Xrange => crate::commands::streams::xrange(msg, snapshot),
        // XREAD in a transaction runs non-blocking (PY passes is_blocking
        // only via the handler, not the EXEC loop).
        Command::Xread => {
            let r = crate::commands::streams::xread(msg, snapshot, now, false)?;
            Ok((vec![], r.map(|rows| Out::Array(rows)).unwrap_or(Out::NilArray)))
        }
        // REPLCONF/CONFIG/GEOPOS stubs in the PY table raise
        // NotImplementedError → EXEC catches TypeError only, so these become
        // fatal in PY; we mirror with a per-item error (close enough: PY's
        // uncaught exception kills the connection, but nothing exercises it).
        other => Err(RedisError::Fatal(format!(
            "not implemented inside EXEC: {other:?}"
        ))),
    }
}

/// Apply the table's `response_value` to a queued command's result
/// (RPUSH/LPUSH → `:len`).
fn shape_for(cmd: Command, value: Out) -> Out {
    if let Some(spec) = commands::spec(cmd) {
        commands::shape_response(&spec, &value)
    } else {
        value
    }
}

/// Keys a transaction must lock: every key any queued command touches, plus
/// every WATCHed key — PY `_keys_for_transaction`.
fn collect_transaction_keys(ctx: &HandlerContext, queued: &[crate::Msg]) -> Vec<crate::Bytes> {
    let mut keys: Vec<crate::Bytes> = Vec::new();
    for msg in queued {
        if msg.is_empty() {
            continue;
        }
        if let Some(cmd) = commands::parse_command(&msg[0]) {
            match cmd {
                Command::Xread => keys.extend(xread_keys_of(msg)),
                Command::Watch => keys.extend(msg.iter().skip(1).cloned()),
                _ => {
                    if let Some(spec) = commands::spec(cmd) {
                        keys.extend(spec.keys_for(msg));
                    }
                }
            }
        }
    }
    keys.extend(ctx.session.kv_watched.keys().cloned());
    keys
}

fn xread_keys_of(msg: &[crate::Bytes]) -> Vec<crate::Bytes> {
    if msg.len() < 3 {
        return vec![];
    }
    let start = if msg[1].eq_ignore_ascii_case(b"BLOCK") { 4 } else { 2 };
    let mut t = start;
    while t < msg.len() && !msg[t].contains(&b'-') && msg[t] != crate::Bytes::from_static(b"$") {
        t += 1;
    }
    msg[start..t.min(msg.len())].to_vec()
}

/// `DISCARD` semantics: end the txn, drop the snapshot, drop WATCHes.
/// PY: `_discard_txn` (multi.discard + snap.discard + watch.discard).
fn discard_all(ctx: &mut HandlerContext<'_>) {
    ctx.session.discard_multi();
    ctx.session.discard_snapshot();
    ctx.session.discard_watched();
}

/// WATCH / UNWATCH — port of `_handle_watch_command`.
pub async fn handle_watch_command(ctx: &mut HandlerContext<'_>, command: Command) -> HandlerResult {
    match command {
        Command::Watch => {
            // Forbidden inside MULTI.
            if ctx.session.load_multi().is_some() {
                return Ok(Some(encode(&Out::from_redis_error(
                    &RedisError::WatchInsideMulti,
                ))));
            }
            let keys: Vec<crate::Bytes> = ctx.msg.iter().skip(1).cloned().collect();
            let _lock = ctx.shared.key_locks.hold(keys.clone()).await;
            let store = ctx.shared.store.read();
            for key in &keys {
                ctx.session.watch_key(&store, key);
            }
            Ok(Some(encode(&Out::ok())))
        }
        Command::Unwatch => {
            ctx.session.discard_watched();
            Ok(Some(encode(&Out::ok())))
        }
        other => Err(RedisError::Fatal(format!(
            "{other:?} routed to handle_watch_command"
        ))),
    }
}