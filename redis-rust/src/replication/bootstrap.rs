//! Slave-side bootstrap — port of `app/server.py::slave_bootstrap`.
//!
//! When started with `--replicaof host port`, the server connects to the
//! master, runs the handshake (PING → REPLCONF listening-port → REPLCONF
//! capa → PSYNC), receives the FULLRESYNC line + the RDB payload, then
//! treats the same socket as a long-lived command stream.
//!
//! ## BUG #4 FIX (user-approved)
//!
//! PY read exactly **one 1024-byte chunk per handshake step**
//! (`payload = await reader.read(READ_CHUNK_SIZE)`), which breaks whenever
//! a reply is fragmented or the RDB is larger than one chunk. Here every
//! step reads **until its expected RESP message is complete** — a strict
//! behavioral superset that fixes large-RDB bootstraps.
//!
//! ## bytes_processed accounting (Q13)
//!
//! Every *message the replica handles* (not the RDB bytes) adds its
//! encoded length to `session.bytes_processed`, but only after the handler
//! returns — so a `GETACK` arriving before any writes replies `ACK 0`
//! even though the GETACK itself was parsed (live-verified Python behavior
//! and an explicit test: `test_getack_counts_only_messages_processed_before_it`).

use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::replication::slave_bootstrap_steps;
use crate::state::meta::Role;
use crate::state::Shared;

/// Run the handshake + start the replication feed loop.
/// PY: `slave_bootstrap(kv, meta, blpop_wait, server_callbacks)`.
pub async fn run(shared: Arc<Shared>) -> Result<(), String> {
    let (master_host, master_port, serving_port) = {
        let meta = shared.meta.read();
        if meta.replication.role != Role::Slave {
            return Ok(()); // not a replica — nothing to do
        }
        let replica_of = meta
            .replication
            .replica_of
            .clone()
            .ok_or("replica_of not set for a slave")?;
        let (host, port) = replica_of
            .split_once(' ')
            .ok_or("replica_of must be '<host> <port>'")?;
        (host.to_owned(), port.to_owned(), meta.replication.port)
    };

    // Connect to the master. `into_split()` yields owned halves; the writer
    // half is handed to the steady-state loop at the end (see below).
    let port: u16 = master_port
        .parse()
        .map_err(|_| format!("invalid master port: {master_port}"))?;
    let stream = tokio::net::TcpStream::connect((master_host.as_str(), port))
        .await
        .map_err(|e| format!("connect to master {master_host}:{port}: {e}"))?;
    let (mut reader, mut writer) = stream.into_split();

    let mut decoder = crate::resp::Decoder::new();

    // ── Handshake ─────────────────────────────────────────────────────────
    // BUG #4 FIX: read until each expected message completes (not one chunk).
    for (req, expect) in slave_bootstrap_steps(serving_port) {
        let encoded = crate::resp::encode(&crate::resp::Out::Array(
            req.iter().map(|b| crate::resp::Out::Bulk(b.clone())).collect(),
        ));
        writer
            .write_all(&encoded)
            .await
            .map_err(|e| format!("handshake write: {e}"))?;

        // Read until a complete message arrives (with an overall timeout so
        // a dead master doesn't hang the replica forever).
        let msg = loop {
            if let Some(msg) = decoder
                .next_message()
                .map_err(|e| format!("handshake parse: {e}"))?
            {
                break msg;
            }
            let mut chunk = [0u8; 1024];
            let n = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                reader.read(&mut chunk),
            )
            .await
            .map_err(|_| "handshake read timeout".to_string())?
            .map_err(|e| format!("handshake read: {e}"))?;
            if n == 0 {
                return Err("master closed during handshake".into());
            }
            decoder.feed(&chunk[..n]);
        };

        if !expect.matches(&msg) {
            // PY logs unexpected messages and (for the PSYNC step) buffers
            // them as pending commands. Only the FULLRESYNC step matters for
            // progression; anything unexpected here means a protocol
            // mismatch — keep going like PY does (log via stderr).
            eprintln!("[SLAVE][NOP] unexpected handshake reply: {msg:?}");
        }
    }

    // The PSYNC reply is followed by the RDB raw bulk frame — `$N\r\n` +
    // exactly N bytes with NO CRLF terminator. The generic bulk parser can't
    // be used here: it waits for 2 peek bytes to pick RESP-vs-RDB mode, which
    // DEADLOCKS on an empty RDB (`$0\r\n` with nothing following) until
    // the master's next broadcast arrives — and then misparses that
    // broadcast as RDB bytes, silently discarding the first write (found by
    // the live replication test: k0 lost, WAIT=0). Python never hit this
    // because its whole-chunk `BytesIO.read(2)` returns short instead of
    // blocking. The dedicated raw-bulk reader knows the frame shape.
    let rdb = read_rdb_payload(&mut reader, &mut decoder)
        .await
        .map_err(|e| format!("rdb receive: {e}"))?;

    if !rdb.is_empty() {
        // Apply the snapshot (PY replaces the whole store; the RDB from the
        // master is parsed the same way as the on-disk fixture).
        let parsed = crate::persistence::rdb::parse_rdb_bytes(&rdb)
            .map_err(|e| format!("rdb parse: {e}"))?;
        let mut store = shared.store.write();
        store.clear();
        for (key, entry) in parsed.entries {
            store.insert(key, entry);
        }
    }

    // ── Steady state: process the command stream ────────────────────────────
    // Hand the decoder (and any bytes it already buffered beyond the RDB —
    // e.g. a broadcast that raced the bootstrap) to the steady-state loop so
    // nothing is dropped. Only {REPLCONF, GET, INFO} get responses (Q12).
    crate::server::serve_replication_stream(shared, reader, writer, decoder).await
}

/// After the FULLRESYNC simple string, read the raw `$N\r\n<binary>` RDB
/// frame — via [`crate::resp::Decoder::next_raw_bulk`], which knows the
/// frame has no terminator and therefore never waits for peek bytes.
/// Bytes after the payload stay in the decoder for the steady-state loop.
async fn read_rdb_payload<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
    decoder: &mut crate::resp::Decoder,
) -> Result<Vec<u8>, String> {
    loop {
        match decoder
            .next_raw_bulk()
            .map_err(|e| format!("raw bulk: {e}"))?
        {
            Some(data) => return Ok(data.to_vec()),
            None => {
                let mut chunk = [0u8; 1024];
                let n = reader
                    .read(&mut chunk)
                    .await
                    .map_err(|e| format!("read: {e}"))?;
                if n == 0 {
                    return Err("master closed before the RDB frame".into());
                }
                decoder.feed(&chunk[..n]);
            }
        }
    }
}