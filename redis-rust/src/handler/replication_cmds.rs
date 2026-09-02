//! Replication commands: `INFO`, `REPLCONF`, `PSYNC`, `WAIT`.
//!
//! Port of `handler.py::_handle_replication_command` + the broadcast rules
//! from `app/replication.py`.
//!
//! ## Command-by-command (all live-verified where possible)
//!
//! ### INFO
//! ```text
//! master → $N role:master\r\nmaster_replid:<id>\r\nmaster_repl_offset:<n>
//! slave  → $N role:slave\r\nreplica_of:<host port>
//! ```
//!
//! ### REPLCONF (master side)
//! * `LISTENING-PORT <p>` / `CAPA <c>` → `+OK`; **slaves stay silent**.
//! * `ACK <n>` → no response; updates this replica's acknowledged bytes.
//! * `GETACK *` → master: silent; **slave replies** `*3 REPLCONF ACK <n>`
//!   where n = the connection's `bytes_processed` (Q13: incremented *after*
//!   each handled message, so GETACK before any writes acks `0`).
//!
//! ### PSYNC (master side)
//! 1. respond `+FULLRESYNC <replid> <offset>`
//! 2. then send the RDB snapshot as a bulk string: `$N\r\n<binary>`
//! 3. then register the connection as a live replica.
//!
//! ### WAIT numreplicas timeout_ms (master only)
//! Broadcasts `REPLCONF GETACK *`, then polls every 100 ms until
//! `numreplicas` replicas have acked `bytes_processed >= master_repl_offset`
//! or the timeout passes; responds `:count`. No replicas → `:0` immediately.
//!
//! ## Broadcast rules (see also `server.rs::persist_and_replicate`)
//!
//! PY `is_broadcast_message`: kind ∈ {WRITE, INTERNAL}, not part of the
//! replica handshake sequence, `len(msg) > 1`, and `msg[1] != ACK`. Only
//! WRITE commands bump `master_repl_offset` (Q11).

use crate::commands::Command;
use crate::error::RedisError;
use crate::handler::{context::HandlerContext, HandlerResult};
use crate::resp::{encode, Out};
use crate::state::meta::Role;

pub async fn handle_replication_command(
    ctx: &mut HandlerContext<'_>,
    command: Command,
) -> HandlerResult {
    match command {
        // ── INFO ─────────────────────────────────────────────────────────
        Command::Info => {
            let meta = ctx.shared.meta.read();
            let mut lines = vec![format!("role:{}", meta.replication.role.as_str())];
            for (k, v) in meta.replication.info_items() {
                lines.push(format!("{}:{}", k, v));
            }
            Ok(Some(encode(&Out::bulk_str(&lines.join("\r\n")))))
        }

        // ── REPLCONF ──────────────────────────────────────────────────────
        Command::Replconf => {
            let sub = ctx
                .msg
                .get(1)
                .map(|b| b.to_ascii_uppercase())
                .unwrap_or_default();
            match sub.as_slice() {
                b"LISTENING-PORT" | b"CAPA" => {
                    // Slaves stay silent on their replication connection.
                    if ctx.role() == Role::Slave && ctx.is_replication_connection() {
                        return Ok(None);
                    }
                    Ok(Some(encode(&Out::ok())))
                }
                b"ACK" => {
                    // Master receives an ack from a replica: update registry.
                    let processed: u64 = ctx
                        .msg
                        .get(2)
                        .and_then(|b| std::str::from_utf8(b).ok())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    ctx.shared
                        .slaves
                        .update_bytes(&ctx.session.client_id, processed);
                    Ok(None)
                }
                b"GETACK" => {
                    // Master: silent. Slave: reply with bytes_processed.
                    if ctx.role() == Role::Master {
                        return Ok(None);
                    }
                    let res = vec![
                        crate::Bytes::from_static(b"REPLCONF"),
                        crate::Bytes::from_static(b"ACK"),
                        crate::Bytes::from(ctx.session.bytes_processed.to_string()),
                    ];
                    Ok(Some(encode(&Out::Array(
                        res.into_iter().map(Out::Bulk).collect(),
                    ))))
                }
                // PY raises NotImplementedError → connection dies.
                _ => Err(RedisError::Fatal("NotImplementedError".into())),
            }
        }

        // ── PSYNC (master) ────────────────────────────────────────────────
        Command::Psync => {
            if ctx.role() == Role::Slave {
                return Ok(None);
            }
            let (replid, offset) = {
                let meta = ctx.shared.meta.read();
                (
                    meta.replication.master.replid.clone(),
                    meta.replication.master.offset,
                )
            };
            // 1. FULLRESYNC line (simple string — PY: hint="simple").
            let fullresync = encode(&Out::simple(&format!(
                "FULLRESYNC {} {}",
                replid, offset
            )));
            // 2. RDB payload as a bulk string. The connection writer must
            //    send these back-to-back; we return a single frame:
            let rdb = rdb_bytes(ctx);
            let mut payload = fullresync.to_vec();
            payload.extend_from_slice(&rdb);
            // 3. Register the connection as a live replica.
            ctx.shared
                .slaves
                .add(ctx.session.client_id.clone(), ctx.session.outbound.clone());
            Ok(Some(crate::Bytes::from(payload)))
        }

        // ── WAIT ──────────────────────────────────────────────────────────
        Command::Wait => {
            if ctx.role() == Role::Slave {
                return Ok(None);
            }
            let numreplicas: usize = ctx
                .msg
                .get(1)
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let timeout_ms: u64 = ctx
                .msg
                .get(2)
                .and_then(|b| std::str::from_utf8(b).ok())
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);

            let target_offset = ctx.shared.master_repl_offset();
            let current = ctx.shared.slaves.list();
            if current.is_empty() {
                return Ok(Some(encode(&Out::Int(0))));
            }

            // Broadcast GETACK to every replica (PY: slave.broadcast).
            let getack = encode(&Out::Array(vec![
                Out::bulk_str("REPLCONF"),
                Out::bulk_str("GETACK"),
                Out::bulk_str("*"),
            ]));
            ctx.shared.slaves.broadcast(getack, 0).await;

            // Poll every 100 ms until numreplicas acked or the timeout ends.
            let mut responded: Vec<String> = Vec::new();
            let mut waited_ms = 0u64;
            loop {
                for (id, acked) in ctx.shared.slaves.list() {
                    if responded.contains(&id) {
                        continue;
                    }
                    // PY: `bytes_processed is not None and bytes_processed
                    // >= master_repl_offset` — with a plain int this is
                    // just the >= comparison (0 >= 0 counts an idle replica,
                    // matching Python exactly).
                    if acked >= target_offset {
                        responded.push(id);
                    }
                }
                if responded.len() >= numreplicas || waited_ms >= timeout_ms {
                    return Ok(Some(encode(&Out::Int(responded.len() as i64))));
                }
                tokio::time::sleep(std::time::Duration::from_millis(
                    crate::constants::WAIT_POLL_INTERVAL_MS,
                ))
                .await;
                waited_ms += crate::constants::WAIT_POLL_INTERVAL_MS;
            }
        }

        other => Err(RedisError::Fatal(format!(
            "{other:?} routed to handle_replication_command"
        ))),
    }
}

/// Read the configured RDB file and frame it as a bulk string
/// (`$N\r\n<binary>`) — PY: `ClientSession.send_rdb`.
fn rdb_bytes(ctx: &HandlerContext<'_>) -> crate::Bytes {
    let meta = ctx.shared.meta.read();
    let path = meta
        .config
        .db_directory
        .join(&meta.config.db_filename);
    let contents = std::fs::read(path).unwrap_or_default();
    // hex files → binary (PY: hex_to_bin); binary files pass through.
    let binary = crate::persistence::rdb::hex_or_binary(&contents);
    let mut frame = format!("${}\r\n", binary.len()).into_bytes();
    frame.extend_from_slice(&binary);
    crate::Bytes::from(frame)
}