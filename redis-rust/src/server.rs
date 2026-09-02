//! # Server runtime: accept loop, connection lifecycle, replication feed.
//!
//! Port of `app/server.py` (the orchestration half).
//!
//! ## Connection lifecycle (one task per connection)
//!
//! ```text
//! listen → accept ─┬─ spawn connection task ────────────────────────────┐
//!                   │  1. auto-login (ACL)                              │
//!                   │  2. loop: read → decode messages                  │
//!                   │     for each message:                             │
//!                   │       handler::message_handler(ctx)               │
//!                   │       bytes_processed += len(encoded msg) (Q13)   │
//!                   │       persist + replicate committed (see below)   │
//!                   │       write response                              │
//!                   │  3. cleanup: discard txn, waiters, channels       │
//!                   └─ replica mode: also spawn the bootstrap task ─────┘
//! ```
//!
//! ## Persist-and-replicate (after each message)
//!
//! PY `persist_and_replicate_committed_messages` under `replication_lock`:
//!
//! ```text
//! for message in committed:
//!     write_to_aof(message)                      # WRITE kind + fsync gate (Q5)
//!     if master and is_broadcast_message(msg):
//!         if kind == WRITE: master_repl_offset += len(encoded)   (Q11)
//!         broadcast(encoded) to all replicas
//! ```
//!
//! **Ordering guarantee** (tested in Python:
//! `test_master_orders_replication_before_client_response_drain`): the
//! broadcast happens *before* the client's response is written/drawn —
//! i.e. a replica receives the command before the client sees its reply.
//! We preserve that by running persist_and_replicate before writing the
//! response.

use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::commands::{self, CommandKind};
use crate::handler::{context::HandlerContext, message_handler};
use crate::replication;
use crate::state::meta::Role;
use crate::state::Shared;

/// Epoch seconds — PY: `time.time()`.
pub fn now_epoch() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// Start the server — PY: `run_server(args)`.
///
/// Startup order (matters): load RDB → setup AOF → replay AOF → listen →
/// (replica: bootstrap task).
pub async fn run_server(shared: Arc<Shared>) -> std::io::Result<()> {
    // 1. Load RDB into the store (PY: load_initial_store).
    {
        let (dir, filename) = {
            let meta = shared.meta.read();
            (
                meta.config.db_directory.clone(),
                meta.config.db_filename.clone(),
            )
        };
        if let Ok(load) = crate::persistence::rdb::parse_rdb_file(&dir, &filename) {
            let mut store = shared.store.write();
            for (key, entry) in load.entries {
                store.insert(key, entry);
            }
        }
        // 2. AOF setup (idempotent manifest) + replay.
        let config = { shared.meta.read().config.clone() };
        crate::persistence::aof::setup_aof(&config);
        let pending = crate::persistence::aof::read_from_aof(&config);
        for msg in pending {
            // PY: replay uses the full handler with is_aof=True (no auth
            // gate, no commits — see handler::replay_message).
            let now = now_epoch();
            let _ = crate::handler::replay_message(&shared, msg, now).await;
        }
    }

    let port = shared.meta.read().replication.port;
    let listener = TcpListener::bind((crate::constants::DEFAULT_HOST, port)).await?;

    // Replica: bootstrap in parallel with accepting local clients.
    if shared.meta.read().replication.role == Role::Slave {
        let shared2 = shared.clone();
        tokio::spawn(async move {
            if let Err(e) = replication::bootstrap::run(shared2).await {
                eprintln!("[SLAVE][BOOTSTRAP] failed: {e}");
            }
        });
    }

    loop {
        let (stream, _addr) = listener.accept().await?;
        let shared = shared.clone();
        // One task per connection — the asyncio per-connection task twin.
        tokio::spawn(async move {
            if let Err(e) = handle_connection(shared, stream, false).await {
                eprintln!("[CONN] error: {e}");
            }
        });
    }
}

/// One client connection — PY: `client_connected(...)`.
///
/// `is_replication` marks the master→replica stream socket (a replica
/// connecting to us); those connections get Q12 command silencing and are
/// registered as replication targets on PSYNC.
async fn handle_connection(
    shared: Arc<Shared>,
    stream: TcpStream,
    is_replication: bool,
) -> Result<(), String> {
    let (mut reader, mut writer) = stream.into_split();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::Bytes>(256);

    // Dedicated writer task: drains the outbound channel to the socket so
    // that pub/sub deliveries, replica broadcasts, and command responses
    // can never interleave mid-frame (see state/slaves.rs design note).
    let writer_task = tokio::spawn(async move {
        while let Some(bytes) = rx.recv().await {
            if writer.write_all(&bytes).await.is_err() {
                break;
            }
            if writer.flush().await.is_err() {
                break;
            }
        }
        let _ = writer.shutdown().await;
    });

    // Session auto-login: PY calls auth.login() at connection start — a user
    // with no passwords is logged in immediately.
    let session = {
        let mut acl = shared.acl.write();
        let session = crate::state::session::Session::new(tx.clone());
        session.login_on_connect(&mut acl);
        session
    };
    connection_loop(shared, &mut reader, tx, session, is_replication).await?;
    let _ = writer_task.await;
    Ok(())
}

/// The read/decode/dispatch loop shared by client and replica connections.
async fn connection_loop<R: tokio::io::AsyncRead + Unpin>(
    shared: Arc<Shared>,
    reader: &mut R,
    outbound: tokio::sync::mpsc::Sender<crate::Bytes>,
    session: crate::state::session::Session,
    is_replication: bool,
) -> Result<(), String> {
    connection_loop_with_decoder(
        shared,
        reader,
        outbound,
        session,
        crate::resp::Decoder::new(),
        is_replication,
    )
    .await
}

/// The real loop. `decoder` may arrive pre-seeded with buffered bytes (see
/// `serve_replication_stream` — the replica bootstrap hands over whatever
/// it read beyond the RDB frame so no broadcast is dropped).
async fn connection_loop_with_decoder<R: tokio::io::AsyncRead + Unpin>(
    shared: Arc<Shared>,
    reader: &mut R,
    outbound: tokio::sync::mpsc::Sender<crate::Bytes>,
    mut session: crate::state::session::Session,
    mut decoder: crate::resp::Decoder,
    is_replication: bool,
) -> Result<(), String> {
    let mut buffer = [0u8; crate::constants::READ_CHUNK_SIZE];

    loop {
        // 1. Read a chunk (PY: `data = await reader.read(READ_CHUNK_SIZE)`).
        let n = reader.read(&mut buffer).await.map_err(|e| e.to_string())?;
        if n == 0 {
            // Client disconnected → PY's `break` + cleanup.
            session.on_disconnect();
            shared.blpop_wait.lock().remove_client(&session.client_id);
            shared.bl_xread_wait.lock().remove_client(&session.client_id);
            shared.pubsub.remove_client(&session.client_id);
            return Ok(());
        }
        decoder.feed(&buffer[..n]);

        // 2. Handle every complete message in the chunk.
        while let Some(msg_in) = decoder
            .next_message()
            .map_err(|e| format!("resp decode: {e}"))?
        {
            // Only arrays are commands (PY: `if not isinstance(msg, list)`).
            let msg: crate::Msg = match msg_in {
                crate::resp::RespIn::Array(items) => items
                    .iter()
                    .filter_map(|i| i.as_bytes())
                    .collect(),
                _ => continue,
            };
            if msg.is_empty() {
                continue;
            }

            // PY computes the encoded length for bytes_processed BEFORE the
            // handler runs, but adds it AFTER — net effect: Q13.
            let encoded_len =
                crate::resp::encode(&crate::resp::Out::Array(
                    msg.iter().map(|b| crate::resp::Out::Bulk(b.clone())).collect(),
                ))
                .len() as u64;

            let now = now_epoch();
            let mut ctx = HandlerContext::new(&shared, &mut session, msg, now, is_replication);
            let response = message_handler(&mut ctx).await;
            // The pipeline sets ctx.command while parsing msg[0]; capture it
            // AFTER the handler ran (Q12 silencing needs the actual command).
            let command = ctx.command;
            persist_and_replicate(&shared, &mut ctx).await;
            drop(ctx);
            // Q13: count the message AFTER the handler ran (so GETACK before
            // any writes acks 0 — tested in Python). The ctx borrow ends
            // here; `bytes_processed` lives on the session itself.
            session.bytes_processed += encoded_len;

            match response {
                Err(e) => {
                    // Fatal: PY's uncaught exceptions close the connection
                    // (mostly without a reply — Q10 parity).
                    let _ = e;
                    session.on_disconnect();
                    return Ok(());
                }
                Ok(None) => {
                    // No response (unknown command / silenced on a replica
                    // connection — Q12).
                }
                Ok(Some(bytes)) => {
                    // Q12: a replica's replication connection responds only
                    // to {REPLCONF, GET, INFO}.
                    if shared.meta.read().replication.role == Role::Slave
                        && is_replication
                    {
                        let respond = command
                            .map(commands::slave_responds_to)
                            .unwrap_or(false);
                        if !respond {
                            continue;
                        }
                    }

                    if outbound.send(bytes).await.is_err() {
                        return Ok(()); // writer gone → connection dead
                    }
                }
            }
        }
    }
}

/// PY: `persist_and_replicate_committed_messages` — under
/// `replication_lock`, append to the AOF then broadcast to replicas.
async fn persist_and_replicate(shared: &Arc<Shared>, ctx: &mut HandlerContext<'_>) {
    if ctx.committed.is_empty() {
        return;
    }
    let _guard = shared.replication_lock.lock().await;
    let is_master = shared.meta.read().replication.role == Role::Master;

    for msg in ctx.committed.drain(..) {
        let encoded = crate::resp::encode(&crate::resp::Out::Array(
            msg.iter().map(|b| crate::resp::Out::Bulk(b.clone())).collect(),
        ));

        // AOF (Q5 gate inside write_to_aof):
        let config = { shared.meta.read().config.clone() };
        crate::persistence::aof::write_to_aof(&config, &msg, &encoded);

        if !is_master || !replication::is_broadcast_message(&msg) {
            continue;
        }

        // Q11: only WRITE commands bump the offset.
        let cmd = commands::parse_command(&msg[0]);
        let is_write = cmd
            .and_then(commands::spec)
            .map(|s| s.kind == CommandKind::Write)
            .unwrap_or(false);
        if is_write {
            shared.meta.write().replication.master.offset += encoded.len() as u64;
        }
        shared.slaves.broadcast(encoded, 0).await;
    }
}

/// Steady-state replication stream loop used by the slave bootstrap
/// (the master→replica socket, from the replica's side).
///
/// PY: `client_connected(..., ConnectionType.REPLICATION, ...)` after the
/// handshake — same loop, different connection type.
pub async fn serve_replication_stream<R, W>(
    shared: Arc<Shared>,
    reader: R,
    mut writer: W,
    decoder: crate::resp::Decoder,
) -> Result<(), String>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (tx, mut rx) = tokio::sync::mpsc::channel::<crate::Bytes>(256);
    let writer_task = tokio::spawn(async move {
        while let Some(bytes) = rx.recv().await {
            if writer.write_all(&bytes).await.is_err() {
                break;
            }
            let _ = writer.flush().await;
        }
        let _ = writer.shutdown().await;
    });

    let session = crate::state::session::Session::new(tx.clone());
    {
        let mut acl = shared.acl.write();
        session.login_on_connect(&mut acl);
    }

    let mut reader = reader;
    // The bootstrap hands over its decoder *including any bytes already
    // buffered beyond the RDB frame* (a broadcast that raced the handshake
    // would otherwise be lost). connection_loop continues feeding it.
    connection_loop_with_decoder(shared, &mut reader, tx, session, decoder, true).await?;
    // `tx` moved into connection_loop; the writer task exits when the last
    // sender (held by the session, moved into the loop) is dropped.
    let _ = writer_task.await;
    Ok(())
}