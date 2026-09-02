# cc-redis (Rust)

A Rust port of the Python Redis-compatible server in `../app/`, built for
**byte-for-byte wire parity** with the Python implementation.

- Full plan & feature inventory: [`PLAN.md`](./PLAN.md)
- Parity harness (diffs Rust vs Python live): `../parity/harness.py`

## Build & run

```sh
cargo build --release
./target/release/cc-redis --port 6379

# as a replica:
./target/release/cc-redis --port 6380 --replicaof localhost 6379

# with persistence:
./target/release/cc-redis --dir /tmp --dbfilename rdb.hex \
    --appendonly yes --appendfsync always
```

All CLI flags match the Python server (`--port/-p`, `--replicaof`,
`--dir`, `--dbfilename`, `--appendonly`, `--appenddirname`,
`--appendfilename`, `--appendfsync`).

## Test

```sh
cargo test                 # 59 unit tests (RESP codec, commands, registries,
                           # RDB parser, AOF, key locks, parity fixtures)

# live byte-diff against the Python server (starts both):
cd .. && uv run --quiet python parity/harness.py
```

The harness replays ~120 commands across 12 scenario scripts and reports
byte-level response diffs. Current status: **114 identical, 7 expected
diffs** — every diff is one of the intentionally fixed Python bugs (below).

## Supported commands

| Family | Commands |
|---|---|
| Strings | `SET` (EX/PX), `GET`, `INCR`, `KEYS`, `TYPE`, `PING`, `ECHO` |
| Lists | `RPUSH`, `LPUSH`, `LRANGE`, `LPOP [n]`, `LLEN`, `BLPOP` |
| Streams | `XADD`, `XRANGE`, `XREAD` (+`BLOCK`, `$`) |
| Sorted sets | `ZADD`, `ZRANK`, `ZRANGE`, `ZCARD`, `ZSCORE`, `ZREM` |
| Geo | `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH` (26-bit geohash interleave) |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` (whole-store snapshot isolation) |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` + subscribe-mode gate |
| Auth | `AUTH` (SHA-256), `ACL WHOAMI/GETUSER/SETUSER`, `NOAUTH` gate |
| Replication | `INFO`, `REPLCONF`, `PSYNC`, `WAIT`; master broadcast + slave bootstrap |
| Config | `CONFIG GET <param>` |
| Persistence | RDB snapshot loading (hex or binary), AOF manifest + replay |

## Intentional deviations from Python (the 4 confirmed bug fixes)

1. **`LPOP` on an empty/missing list** returns `$-1` (Python replied an
   internal unpack error and killed the connection).
2. **`SET key value EX s` / `PX ms`** parses the expiry correctly (Python's
   off-by-one made `EX 100` expire instantly and `PX 5000` last 99 ms).
3. **Slave bootstrap** reads until each RESP message is complete (Python
   read one fixed 1024-byte chunk per handshake step — broken for large
   RDBs or fragmented TCP).
4. **RESP decoding** buffers partial frames instead of crashing on split
   commands. Two Python crash-bugs are also fixed gracefully:
   `XADD key *` on a non-empty stream (Python: `AttributeError`, dead
   connection → Rust: next strictly-greater id) and `XRANGE` on a missing
   key (Python: dead connection → Rust: `*0`).

Everything else preserves the Python behavior exactly — including the
quirks catalogued in `PLAN.md` §3 (Q1–Q23): `TYPE` returning `sorted_sets`,
`XREAD` inclusive-of-id semantics, `bytes_processed` accounting after the
handler runs, replication ordered before client response drain, AOF writes
gated on `appendfsync == always`, etc.

## Module map (for navigation)

```
src/
├── main.rs              CLI entry (flag parsing mirrors Python's ArgumentParser)
├── constants.rs         defaults: ports, filenames, poll intervals, replid
├── error.rs             every RESP error string + Python-TypeError classification
├── resp/
│   ├── decoder.rs       incremental RESP parser (incl. RDB no-CRLF bulk quirk)
│   └── encoder.rs       Out → wire bytes (the Python "hint" system, typed)
├── store/               Entry enum (Scalar/List/Stream/ZSet/Geo) + kind
│   │                    classification mirroring Python's literal_eval rules
├── state/               Shared server state:
│   ├── locks.rs           per-key locks, sorted acquisition, cancel-safe
│   ├── session.rs         per-connection state (txn queue, snapshot, watch)
│   ├── acl.rs             users/passwords (SHA-256), logged-in sessions
│   ├── slaves.rs          replica registry (mpsc writer handles)
│   ├── pubsub.rs          channel registry
│   ├── waits.rs           BLPOP/XREAD-BLOCK waiter deadlines
│   └── meta.rs            config + replication metadata, INFO builder
├── commands/            pure command implementations (1:1 with app/cmd/*)
├── handler/             the 15-step dispatch pipeline (1:1 with handler.py)
├── persistence/         RDB parser + AOF manifest/replay/append
├── replication/         broadcast rules, handshake steps, slave bootstrap
└── server.rs            accept loop, connection lifecycle, persist+replicate
```

Every module's doc comment states which Python file it ports and links
quirks back to `PLAN.md` Q-numbers. Comments prefixed `PY:` mark deliberate
deviations from the literal Python source.