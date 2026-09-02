# Rust Port Plan: `cc-redis` (Python → Rust)

Port of the Python Redis-compatible server in `app/` to Rust, living in `redis-rust/`.
This document is the authoritative plan: full feature inventory extracted from the
Python code, exact-behavior notes (quirks), the target Rust architecture, a
module-by-module mapping, and a phased implementation order with acceptance criteria.

**Confirmed decisions:**
- The 4 flagged bugs (Q1, Q4, Q17 + the RESP-partial-message fragility) **are fixed**
  in the Rust port. Everything else preserves byte-for-byte behavior.
- **No CodeCrafters wiring** — this repo stays runnable as-is locally; no changes to
  `codecrafters.yml`, `.codecrafters/`, or `your_program.sh`.

---

## 1. Feature inventory (what the Python server supports today)

Source of truth: `app/` (≈4.6k lines incl. tests). Entry: `app/main.py` → `app/server.py`.

### 1.1 Protocol (RESP) — `app/resp.py`
- **Parser** (`RespParser`): byte-at-a-time dispatch on first byte.
  - `+` simple string → bytes; `-` error → `Error(msg)`; `:` integer; `_` null → None;
    `#` bool (returns raw bytes); `,` double → f64; `(` big number → int;
    `*` array of N; `%` map of 2N elements → dict; `$` bulk string.
  - Bulk-string quirk ("RDB vs READ string"): reads `size` bytes, peeks next 2; if they
    are `\r\n` → consumes as normal RESP bulk, otherwise reads exactly `size` bytes with
    **no trailing CRLF** (this is how the master's inline RDB payload is consumed).
  - `parse_all()` loops until EOF; `bsize` exposes total fed bytes (used for repl offset).
  - **Fragility**: partial messages / bad ints raise and kill the connection (Python only
    catches `EOFError`). Rust port must instead buffer and wait for more bytes
    (improvement, no behavioral downside).
- **Encoder** (`RespEncoder.encode(payload, hint, multi_hints)`):
  | input | hint | output |
  |---|---|---|
  | str/bytes | `"simple"` | `+data\r\n` |
  | str/bytes | other/None | `$len\r\ndata\r\n` |
  | int | — | `:N\r\n` |
  | float | `"bulk"` | `$len\r\nstr\r\n` |
  | float | other/None | `,N\r\n` (RESP3 double) |
  | `Error` | — | `-msg\r\n` |
  | list | `"nil"` | `*-1\r\n` (nil array) |
  | list | `multi_hints=True` | `*N` + per-item (value, hint) encoding |
  | dict | — | `%N` + pairs |
  | None | — | `$-1\r\n` |

### 1.2 Strings / basic — `app/cmd/{set,get,incr,keys}.py`, `handler._handle_basic_command`
- `SET k v [EX s | PX ms]` → `+OK`. Stores scalar record `{_kind, value, ttl, _ex}`.
  - `GET k` → bulk value or `$-1`. Expiry: `ttl == -1 (NO_EXPIRY)` or `ttl >= now` → valid;
    expired entries are **never deleted**, just reported missing.
  - `INCR k` → `:n` (new key starts at 1). Non-numeric → `-ERR value is not an integer
    or out of range` (only registered command with `catch_errors=True`).
  - `KEYS pattern` → all keys (special-case `*`), otherwise Python `re.match` semantics
    (anchored at start, **not** full match: `KEYS a` matches `apple`).
- `PING` → `+PONG`; `ECHO` → each arg encoded as separate bulk; `TYPE k` → simple string
  of record kind (`string|number|float|list|stream|sorted_sets|geo`), `none` if missing.
  Raw lists (legacy) report `list`. NOTE: sorted sets report `sorted_sets`, **not** `zset`.

### 1.3 Lists — `app/cmd/{push,pop,range,blpop}.py`, `handler._handle_list_command`
- Values stored as raw Python lists (legacy shape, no record dict).
- `RPUSH/LPUSH k v...` → `:count` (LPUSH reverses new values). Response uses
  `response_value=len`.
- `LPOP k [count]` → single bulk, or `*N` array when count given (count clamped to list
  length, 0-clamped). Empty list → see quirks (§3 Q1).
- `LRANGE k start end` → slice with inclusive end; negative indices normalized
  (start<0 → `len+start` floored at 0; end likewise; end beyond length clamped).
  Missing key or `start >= len` → empty array.
- `LLEN k` → `:len` (missing → 0).
- `BLPOP k timeout` → polls the list every **10ms** (`BLPOP_POLL_INTERVAL_SECONDS`):
  - immediate pop if non-empty → `*2 key elem`
  - timeout elapsed (timeout in **seconds**, last arg; `0` = block forever) → `*-1`
  - key lock is released while sleeping; per-(list, client) wait registry in
    `blpop_wait` tracks deadlines (equivalent to a plain deadline check).

### 1.4 Streams — `app/cmd/{xadd,xrange,xread}.py`, `handler._handle_stream_command`
- `XADD key id field value [field value...]` → bulk id. Entry stored as record
  `{_kind: stream, value: [(id, {field:value}, inserted_at), ...]}`.
  - ID rules: `*` → generated (see quirks Q2); `ms-*` → half-sequence (seq = last seq + 1,
    `0-*` → `0-1`); explicit id must be `> 0-0` and strictly greater than last entry id,
    else `-ERR The ID specified in XADD must be greater than 0-0` /
    `-ERR The ID specified in XADD is equal or smaller than the target stream top item`.
  - Odd-length field pairs: Python `msg[i+1]` IndexError → connection dies (quirk Q10).
- `XRANGE key start end` → `*N` of `[id, [[f,v],...]]`. `-`/`0-0` → first entry; `+` →
  last entry; both bounds inclusive; bounds matched by exact id; if start id absent →
  empty result (no interpolation).
- `XREAD STREAMS key [key...] id [id...]` and `XREAD BLOCK ms STREAMS key id`:
  - Non-blocking: entries from the index of the requested id **inclusive** (quirk Q3),
    and only for keys that exist with a stream record and non-empty value.
  - `BLOCK ms`: poll every **1ms** (`XREAD_POLL_INTERVAL_SECONDS`); `$` = only new
    entries (entry insertion time > command `now`); timeout → nil (empty resp → `*-1`).
  - Response shape: `[[key, [[id, [f,v,f,v,...]], ...]], ...]` (flat field pairs).

### 1.5 Sorted sets — `app/cmd/sorted_sets.py`
- Record `{_kind: sorted_sets, value: set(members), _value: [(score_bytes, member)], _sorted: bool}`.
- `ZADD k score member` (single pair) → `:(0|1)` new member count. Score kept as
  original bytes string.
- Ordering: sorted lazily by `(float(score), member)`; sort result cached in `_value`
  with `_sorted` flag (invalidated on ZADD/ZREM).
- `ZRANK k m` → `:rank` 0-based (post-sort), `$-1` if member absent (hint `nil`).
- `ZRANGE k start end` → bulk members, negative ranks normalized, end clamped to
  member count (inclusive).
- `ZCARD k` → `:count` (0 if missing). `ZSCORE k m` → bulk **original score bytes** or nil.
- `ZREM k m` → `:1` if removed else `:0` (removes from set + scored list, unsorts).

### 1.6 Geo — `app/cmd/geo.py` (built on sorted sets)
- `GEOADD key lon lat member` → validates lat ∈ [-85.05112878, 85.05112878],
  lon ∈ [-180, 180] (else `-ERR invalid longitude,latitude pair ...`); encodes as
  26-bit geohash: normalize lat/lon to 26-bit grid numbers, bit-interleave
  (lat in even bits, lon in odd bits) → integer stored as sorted-set score.
- `GEOPOS key member [member...]` → `*N` per member: `[lon, lat]` (lon first) as bulk
  strings or nil (via multi_hints encoding); missing key → all nil.
- `GEODIST key m1 m2` → haversine distance, earth radius `6372797.560856`,
  rounded to 4 decimals, returned as bulk string of the Python float repr.
- `GEOSEARCH key FROMLONLAT lon lat BYRADIUS dist <unit>` — reads `msg[3]=lon`,
  `msg[4]=lat`, `msg[6]=dist`; unit ignored; returns members within haversine dist.

### 1.7 Transactions — `handler._handle_{transaction,watch,registered}_command`, `app/cmd/multi.py`, `client_session`
- `MULTI` → `+OK`; while in txn, dispatchable commands → `+QUEUED` (stored in
  `session.multi_wait`).
- `EXEC`:
  - collects queued msgs + all WATCH keys; acquires **all** those key locks;
  - deep-copies the **whole store** into a snapshot; runs each queued command against
    the snapshot;
  - write commands update snapshot + `committed_messages`; WATCH validation after each
    write (snapshot vs watched value);
  - any watch conflict → clears committed messages, returns `*-1` (nil array);
  - command-level errors (TypeError) → per-item error response, txn continues;
  - success → flushes only touched keys into live store, responds `*N` with per-item
    hints; committed msgs then go to AOF/replication like normal writes.
- `DISCARD` → `+OK` (or `-ERR DISCARD without MULTI`); `WATCH k...` → `+OK` (deep-copies
  current values into `session.kv_watched`; forbidden inside MULTI);
  `UNWATCH` → `+OK`.
- `EXEC`/`DISCARD` without MULTI → `-ERR EXEC without MULTI` / `-ERR DISCARD without MULTI`.
- Queuing rule: a command is queued if in txn and `command in COMMANDS` (registered
  table incl. XADD/REPLCONF/CONFIG) or is MULTI itself. Non-registered commands while in
  txn (e.g. `PING`) fall through to normal handling.

### 1.8 Pub/Sub — `app/server_state.PubSubRegistry`, `handler._handle_{subscribe,publish}_command`
- `SUBSCRIBE ch` → `*3 subscribe ch count`; `UNSUBSCRIBE ch` → same shape with
  `unsubscribe` and post-unsub count.
- `PUBLISH ch msg` → `:delivered`; delivers `*3 message ch msg` to each subscriber.
- **Subscribe-mode gate**: once a session has ≥1 channel, only
  {SUBSCRIBE, UNSUBSCRIBE, PSUBSCRIBE, PUNSUBSCRIBE, PING, QUIT, RESET} are allowed —
  anything else → `-ERR Can't execute '<cmd>': only (P|S)SUBSCRIBE ... are allowed in
  this context`; PING in this mode → `*2 pong ""`.
- Registries snapshot state under a lock, perform socket writes **outside** the lock.
- PSUBSCRIBE/PUNSUBSCRIBE/QUIT/RESET are parsed but have no handler (no response).

### 1.9 Auth / ACL — `app/security.py`, `handler._handle_{auth,acl}_command`, `client_session.login`
- Passwords stored as SHA-256 hex digests (`get_hash`).
- `AUTH user pass` → `+OK` on match, else `-WRONGPASS invalid username-password pair or
  user is disabled.`. AUTH is checked **before** all other gates (except AOF replay,
  which bypasses auth entirely).
- Any user with ≥1 password configured → every command (except AUTH) is gated with
  `-NOAUTH Authentication required.` until logged in. Session auto-logs-in on connect
  when the user has no passwords.
- `ACL WHOAMI` → bulk `default`; `ACL GETUSER [user]` → flags/passwords arrays
  (`nopass` flag dropped from output when passwords exist); `ACL SETUSER user pass` →
  strips first char of the password arg, appends SHA-256 hex, `+OK`.
- Default state: user `default` with flags `["nopass"]`, empty passwords, `loggedin` map
  keyed by client id.

### 1.10 Replication — `app/replication.py`, `handler._handle_replication_command`, `app/server_state.SlaveRegistry`, `server.slave_bootstrap`
- `INFO [section]` → bulk: `role:master\r\nmaster_replid:<id>\r\nmaster_repl_offset:<n>`
  (master) or `role:slave\r\nreplica_of:<host port>` (slave).
  - `master_replid` default constant `8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb`; offset 0.
- `REPLCONF LISTENING-PORT p` / `REPLCONF CAPA psync2` → `+OK` (master only; slave silent).
- `REPLCONF ACK <n>` (master side) → no response; updates that slave's `bytes_processed`.
- `REPLCONF GETACK *` → master: silent; slave: `*3 REPLCONF ACK <bytes_processed>`.
- `PSYNC ? -1` → `+FULLRESYNC <replid> <offset>` followed by the RDB file as a bulk
  string (`$N\r\n<binary>`), then registers the connection as a live slave.
- **Broadcast**: after a client command commits, master writes AOF (if enabled) **then**
  broadcasts the encoded command to all slaves (response to client is drained **after**
  replication — ordering tested by `test_master_orders_replication_before_client_response_drain`).
  Broadcast rules (`is_broadcast_message`): kind ∈ {WRITE, INTERNAL}, not part of the
  bootstrap sequence, `len(msg) > 1`, `msg[1] != ACK`. `master_repl_offset` += encoded
  length for WRITE commands only (under `replication_lock`).
- `WAIT numreplicas timeout_ms` → master only; broadcasts `REPLCONF GETACK *`, polls the
  slave registry every **100ms**, counts slaves with `bytes_processed >=
  master_repl_offset`; returns count when satisfied or on timeout; `:0` if no slaves.
- **Slave mode** (`--replicaof host port`): connects out to master, handshake
  (PING → REPLCONF listening-port → REPLCONF capa psync2 → PSYNC ? -1), consumes
  FULLRESYNC + RDB payload, then processes the streamed command feed. On the
  replication connection a slave responds **only** to {REPLCONF, GET, INFO}
  (`SLAVE_RESPONDS_TO`). Each connection counts `bytes_processed` = sum of encoded
  lengths of messages parsed (incremented after the handler returns).
- `SlaveRegistry`: add/remove/list/update-bytes/broadcast/close-all; broadcast sends
  happen outside the registry lock.

### 1.11 Persistence
- **RDB** (`app/rdb.py`): reads `<dir>/<dbfilename>`; file may be hex text or binary
  (tries `bytes.fromhex`, falls back to raw). Parses: 9-byte `REDIS00xx` header, AUX
  metadata, SELECTDB (length-encoded db index), RESIZEDB (2 lengths), EXPIRETIME (u32
  seconds) / EXPIRETIMEMS (u64 ms) prefixes, EOF op; length encoding 00/01/10 prefixes +
  special 11xxxxxx encodings (int8/int16/int32 LE; LZF unsupported); value type 0
  (string) only — other types raise. Produces initial store: scalar records with
  `ttl` = absolute epoch seconds (or ms/1000.0), `_ex` = EX/PX, kind via literal_eval.
  Special-encoded ints become Python ints in `value` (returned by GET as `:N`).
- **AOF** (`app/aof.py`): `<dir>/<appenddirname>/<appendfilename>.manifest` listing
  `file <name> seq <n> type i` lines + `<appendfilename>.1.incr.aof` file.
  - Setup (when `--appendonly yes`): create dir, touch manifest + incr file, append
    manifest entry once.
  - Write: only for WRITE-kind commands, and **only when `appendfsync == "always"`**
    (with `everysec` this implementation writes nothing — quirk Q5).
  - Replay at startup: parse manifest order, feed each file through RESP parser, run
    each message through the handler with `is_aof=True` (bypasses auth, no
    re-persistence/replication).
- Config flags: `--port`, `--replicaof`, `--dir`, `--dbfilename`, `--appendonly`,
  `--appenddirname`, `--appendfilename`, `--appendfsync` (defaults: 6379, none, `app/`,
  `rdb.hex`, no, `appendonlydir`, `appendonly.aof`, `everysec`).

### 1.12 Concurrency model (to replicate)
- One asyncio task per connection; shared `kv` dict guarded by **per-key locks**
  (`KeyLocks`): locks acquired in **sorted key order** (deadlock-free), released in
  reverse. Different keys → commands interleave; same key → fully serialized.
- Key extraction per command (`_key_for_command`): registered cmds via spec `get_key`
  (mostly `msg[1]`); TYPE/LLEN/BLPOP/XADD/XRANGE/GEOPOS → `msg[1]`; WATCH → all args;
  XREAD → keys parsed between `STREAMS` and the ids.
- Blocking commands (BLPOP/XREAD BLOCK) release locks while polling.
- EXEC holds all transaction+watched keys during the whole snapshot run.
- `replication_lock` serializes AOF write + broadcast + offset bump.

### 1.13 Dispatch pipeline order (`_message_handler`) — must be replicated exactly
1. Parse command (unknown → no response, connection lives on).
2. If not AOF replay: AUTH handled first; auth gate (`NOAUTH`).
3. Subscribe-mode gate (see §1.8).
4. Transaction branch: in-txn or MULTI/EXEC/DISCARD.
5. WATCH/UNWATCH.
6. Registered dispatch commands (SET/GET/RPUSH/LPUSH/LRANGE/LPOP/INCR/KEYS/Z*/GEOADD/
   GEODIST/GEOSEARCH) with per-key lock; WRITE → committed messages.
7. PING/ECHO/TYPE. 8. LLEN/BLPOP. 9. XADD/XRANGE/XREAD. 10. INFO/REPLCONF/PSYNC/WAIT.
11. CONFIG GET. 12. SUBSCRIBE/UNSUBSCRIBE. 13. PUBLISH. 14. GEOPOS. 15. ACL.

### 1.14 Command tables — `app/commands.py`
- `CommandSpec { kind: READ|WRITE|INTERNAL|REPLICATION, fn, get_key, hint,
  response_value, catch_errors }`; `REGISTERED_DISPATCH_COMMANDS` (17 cmds);
  `SLAVE_RESPONDS_TO` = {REPLCONF, GET, INFO}; `SUBSCRIBE_MODE_COMMANDS`;
  `MAP_CALL_FN`/`MAP_CALL_RESPONSE` (kind/fn/hint lookups used by EXEC + replication).

---

## 2. Target Rust architecture

### 2.1 Runtime & crates
```toml
[dependencies]
tokio   = { version = "1", features = ["rt-multi-thread", "net", "io-util", "sync", "time", "macros"] }
bytes   = "1"
sha2    = "0.10"   # AUTH/ACL password hashing (parity with hashlib.sha256)
regex   = "1"      # KEYS patterns (re.match semantics)
# optional: tracing + tracing-subscriber for debug logs (loguru equivalent)
```
- No async framework beyond tokio; no clap (hand-rolled arg parsing to mirror Python
  flags exactly); RESP is hand-rolled (no external RESP crate — parity matters).

### 2.2 Concurrency (mirrors asyncio model)
- One tokio task per connection (client or replication), plus one task per connection
  that owns socket **writes** (fed by an `mpsc::channel<Bytes>`). This serializes
  broadcast/pubsub writes with command responses — the Rust-safe replacement for
  Python's shared `StreamWriter`.
- `Shared` (one `Arc` per server):
  - `store: Store` — see §2.3
  - `key_locks: KeyLocks` — `DashMap<Bytes, Arc<tokio::sync::Mutex<()>>>`, `hold(keys)`
    acquires in sorted order (parity with Python, incl. cancel-safety via RAII guards)
  - `meta: RwLock<ServerMeta>` — config + replication (role, replid, offset atomics)
  - `acl: RwLock<AclState>`
  - `replication_lock: tokio::sync::Mutex<()>`
  - `slaves: SlaveRegistry`, `pubsub: PubSubRegistry` (lock inside, writes outside)
- `ClientSession` (per connection, `&mut` in the connection task): client_id,
  bytes_processed, channels, user, txn queue (`Option<Vec<Msg>>`), watch map, txn
  snapshot (+ snapshot_updates), outbound sender.
- The Python `HandlerCallbacks`/`ServerCallbacks` callback-bundle pattern collapses into
  direct method calls on `Shared`/`ClientSession` — no trait-object indirection needed.
  (The `noop_handler_callbacks` used by AOF replay becomes a `HandlerMode::Replay` flag.)

### 2.3 Store representation
Python uses dicts-of-dicts with named string fields (`app/store.py`). Rust uses a proper
enum (same information, typed):
```rust
pub enum Entry {
    Scalar  { kind: ScalarKind /* String|Number|Float */, value: Bytes,
              ttl: f64 /* NO_EXPIRY = -1.0 */, expiry_unit: Option<Bytes> },
    List    (Vec<Bytes>),                                   // legacy raw list
    Stream  (Vec<StreamItem>),                             // StreamItem { id: Bytes, fields: Vec<(Bytes,Bytes)>, inserted_at: f64 }
    ZSet    { members: HashSet<Bytes>, scored: Vec<(Bytes /*score*/, Bytes /*member*/)>, sorted: bool },
    Geo     (ZSet),                                        // same shape, kind = geo
}
```
- `Store` = `tokio::sync::RwLock<HashMap<Bytes, Entry>>` (simple, parity-friendly).
  Commands take `&mut Store` (as `kv`) and return `Touched = Option<(Bytes, Entry)>`
  (the Python `{key: value}` res_kv) for txn/EXEC bookkeeping. Optimization path
  (DashMap / per-key actors) noted in §9 but not needed for parity.

### 2.4 RESP types
```rust
enum RespIn  { Simple(Bytes), Error(Bytes), Int(i64), Bulk(Bytes), Null, Double(f64),
               Bool(bool), BigInt(i128), Array(Vec<RespIn>), Map(Vec<(RespIn, RespIn)>) }
enum Out { Simple(Bytes), Bulk(Bytes), Int(i64), Double(f64), BulkDouble(f64),
           Nil, /* $-1 */ NilArray, /* *-1 */ Err(Bytes), Array(Vec<Out>),
           ArrayHints(Vec<(Out, Hint)>), Map(Vec<(Out, Out)>) }
```
- `RespDecoder` feeds bytes into an internal buffer and yields complete messages
  (fixes Python's partial-message fragility); keeps a `bytes_seen` counter for
  `bytes_processed` parity.
- `encode(out: &Out) -> Bytes` mirrors §1.1's table exactly (incl. `,` doubles, `$-1`,
  `*-1`, multi-hints arrays).
- Command messages arrive as `Msg = Vec<Bytes>` (top-level array elements coerced to
  Bytes; integer elements stringified — Python passes them through and later
  `.decode()` calls would fail, so coercion is a safe superset).

### 2.5 Errors
`RedisError` enum with a `Display` producing the exact RESP error strings
(`-ERR ...`, `-WRONGPASS ...`, `-NOAUTH ...`, subscribe-mode error, XADD id errors,
geohash validation, INCR type error). Command fns return `Result<CommandOut, RedisError>`;
`catch_errors` commands map to `Out::Err` instead of killing the connection.

---

## 3. Behavior quirks & parity decisions (the critical list)

Replicating these exactly is what makes the port pass the existing tests. Items marked
**FIX** are confirmed bugs (demonstrated live against the Python server) that the Rust
port will deliberately fix; everything else is byte-for-byte parity.

| # | Quirk (Python behavior) | Decision |
|---|---|---|
| Q1 | `LPOP` on empty/missing list returns `None` from the command fn → unpack `TypeError` → exception escapes → connection is closed with no response (real Redis: `$-1`) | **FIX** — return `$-1` (confirmed live) |
| Q2 | `XADD key * ...` when the stream already has entries returns the **last existing id again** (no new timestamp) | **PRESERVE** (CodeCrafters XADD stages were passed with this) |
| Q3 | `XREAD ... <id>` includes the entry **at** the given id (Redis: strictly greater); unknown start id → empty result | **PRESERVE** |
| Q4 | `SET k v EX 10` is broken: timeout only read when `len(msg) > 5`, so `EX 10` sets `ttl = now - 0.9` → key instantly expired; `PX ms` accidentally works but expires in **99 ms** regardless of ms | **FIX** — parse `EX s`/`PX ms` correctly (confirmed live) |
| Q5 | AOF writes happen **only** when `appendfsync == always`; `everysec` writes nothing (and never fsyncs) | **PRESERVE** (mirrors `write_to_aof` gate) |
| Q6 | `TYPE` of sorted set returns `sorted_sets` (real Redis: `zset`) | **PRESERVE** |
| Q7 | RDB special-encoded ints become Python ints in `value`; `GET` returns them as RESP `:N` | **PRESERVE** (store as `Scalar{kind:Number, value: Bytes}` and return int encoding for number kind when value parses as int) |
| Q8 | GET never deletes expired keys; expiry is lazy read-side only | **PRESERVE** |
| Q9 | `KEYS a*` uses Python `re.match` = anchored prefix, not full match; `re` regex syntax | **PRESERVE** via `^(?:pattern)` + `regex::Regex::is_match` |
| Q10 | Odd XADD field pairs (`msg[i+1]` IndexError), `REPLCONF` unknown subcommand (`NotImplementedError`), non-string value types → exceptions that kill the connection | **PRESERVE** (return a transport error that closes the connection; keep parity) |
| Q11 | `master_repl_offset` counts only WRITE broadcasts (not INTERNAL/REPLCONF) | **PRESERVE** |
| Q12 | Slave responds on the replication connection only to {REPLCONF, GET, INFO}; other streamed commands are applied silently | **PRESERVE** |
| Q13 | `bytes_processed` is incremented **after** the handler returns (so `GETACK` before any writes replies `ACK 0` even though the GETACK itself was parsed) | **PRESERVE** |
| Q14 | AUTH is evaluated before the subscribe-mode gate and txn gate; AOF replay bypasses auth only | **PRESERVE** |
| Q15 | `ACL GETUSER` mutates flags (removes `nopass`) when passwords exist | **PRESERVE** |
| Q16 | PING inside subscribe mode → `*2 pong ""` | **PRESERVE** |
| Q17 | Slave bootstrap reads a single 1024-byte chunk per handshake step (breaks on large RDB) | **FIX** — read until the RESP message completes (safe superset) |
| Q18 | Unknown commands / QUIT / RESET / PSUBSCRIBE / PUNSUBSCRIBE → no response, connection stays open | **PRESERVE** |
| Q19 | `CONFIG GET dir` returns `"/" + dir.name` when the dir is a `Path`, else raw string | **PRESERVE** (mirror: emit `/<basename>` for `--dir` values) |
| Q20 | Sorted-set ties break by member bytes; sort is lazy/cached (`_sorted` flag) | **PRESERVE** (cache optional; ordering must match) |
| Q21 | `GEODIST` distance = haversine with R=6372797.560856, `round(d, 4)`, stringified Python-float-style | **PRESERVE** (format: shortest repr that round-trips, e.g. `5550.9416`; integer-valued → `5550.0`) |
| Q22 | EXEC holds locks on all txn+watched keys and runs against a whole-store deep copy; watch-abort returns `*-1` and drops committed msgs | **PRESERVE** (snapshot = full store clone) |
| Q23 | BLPOP/XREAD BLOCK use poll loops (10ms / 1ms); WAIT polls 100ms with `timeout` in **ms** but compared against an accumulator incremented by 100 per 100ms sleep | **PRESERVE** timings as deadline arithmetic (equivalent) |

---

## 4. Rust module map (Python → Rust)

```
redis-rust/
├── Cargo.toml
├── PLAN.md                       (this file)
├── src/
│   ├── main.rs                   entry: parse args, tokio::main, run_server   ← app/main.py + server.run_server
│   ├── cli.rs                    arg parsing (7 flags)                        ← server.parse_args
│   ├── constants.rs              defaults, poll intervals, replid, NO_EXPIRY   ← app/constants.py
│   ├── error.rs                  RedisError                                   ← resp.Error + command error strings
│   ├── resp/
│   │   ├── mod.rs                RespIn/Out types
│   │   ├── decoder.rs            buffered RESP parser (+bulk-CRLF RDB quirk)   ← resp.RespParser
│   │   └── encoder.rs            Out → Bytes (hints, multi_hints)              ← resp.RespEncoder
│   ├── store/
│   │   ├── mod.rs                Store (RwLock<HashMap>), Entry, entry_kind     ← app/store.py
│   │   └── records.rs            scalar/stream/zset/geo constructors, kinds
│   ├── state/
│   │   ├── mod.rs                Shared (store, meta, acl, registries, locks)
│   │   ├── meta.rs               Config + ReplicationMeta (role/replid/offset)  ← app/models.py
│   │   ├── acl.rs                AclState (users, loggedin) + sha256            ← security.py + handler ACL
│   │   ├── locks.rs              KeyLocks (sorted acquire, cancel-safe)         ← models.KeyLocks
│   │   ├── slaves.rs             SlaveRegistry                                 ← server_state.SlaveRegistry
│   │   ├── pubsub.rs             PubSubRegistry                                ← server_state.PubSubRegistry
│   │   ├── waits.rs              blpop_wait / bl_xread_wait registries (deadline form)
│   │   └── session.rs            ClientSession (txn/watch/snapshot/channels/bytes_processed) ← client_session.py
│   ├── commands/
│   │   ├── mod.rs                Command enum, CommandSpec, kind/hint/response_value tables,
│   │   │                         REGISTERED_DISPATCH/SLAVE_RESPONDS_TO/SUBSCRIBE_MODE sets ← app/commands.py
│   │   ├── strings.rs            setk/getk/incr                               ← cmd/{set,get,incr}.py
│   │   ├── keys.rs               keys (regex)                                 ← cmd/keys.py
│   │   ├── lists.rs              push/pop/lrange/blpop/lpop-count             ← cmd/{push,pop,range,blpop}.py
│   │   ├── streams.rs            xadd/xrange/xread (id gen, blocking)         ← cmd/{xadd,xrange,xread}.py
│   │   ├── zsets.rs              zadd/zrank/zrange/zcard/zscore/zrem           ← cmd/sorted_sets.py
│   │   └── geo.rs                geoadd/geopos/geodist/geosearch + geohash    ← cmd/geo.py
│   ├── handler/
│   │   ├── mod.rs                _message_handler pipeline (exact §1.13 order)  ← handler.py
│   │   ├── context.rs            HandlerContext {shared, session, now, mode…}
│   │   ├── txn.rs                MULTI/EXEC/DISCARD + WATCH/UNWATCH            ← handler txn/watch fns
│   │   ├── basic.rs              PING/ECHO/TYPE                                ← handler basic fns
│   │   ├── list_gate.rs          LLEN/BLPOP orchestration (poll loop)          ← handler list fns
│   │   ├── stream_gate.rs        XADD/XRANGE/XREAD orchestration (BLOCK)       ← handler stream fns
│   │   ├── replication_cmds.rs   INFO/REPLCONF/PSYNC/WAIT                      ← handler replication fns
│   │   ├── config_cmd.rs         CONFIG GET                                   ← handler config fns
│   │   ├── pubsub_cmds.rs        SUBSCRIBE/UNSUBSCRIBE/PUBLISH                 ← handler pubsub fns
│   │   └── acl_cmds.rs           ACL/AUTH                                     ← handler acl/auth fns
│   ├── persistence/
│   │   ├── rdb.rs                hex/binary reader + opcode parser              ← app/rdb.py
│   │   └── aof.rs                manifest setup, replay, append (fsync gate)   ← app/aof.py
│   ├── replication/
│   │   ├── mod.rs                is_broadcast_message, bootstrap seq tables     ← app/replication.py
│   │   └── bootstrap.rs          slave handshake task                          ← server.slave_bootstrap
│   └── server.rs                 accept loop, client_connected (read→dispatch→persist/replicate→write),
│                                 response ordering, disconnect cleanup          ← app/server.py
└── tests/                        integration tests (see §6)
```
Notes:
- `app/handler.py` splits into `handler/` (pipeline + orchestration) and `commands/`
  (pure command logic), exactly like the Python split between `handler.py` and `app/cmd/`.
- `app/models.py` is spread across `state/` (it is mostly callback dataclasses that Rust
  replaces with direct struct access).
- `app/utils/ll.py` (linked list) is dead code — **not ported**.
- `app/utils/literal_eval.py` becomes small helpers in `store/records.rs`
  (`primitive_kind(bytes)`, `primitive_val(bytes)` using Rust int/float parsing).

---

## 5. Phased implementation plan

Each phase ends with `cargo test` green + manual `redis-cli` parity spot-checks.
Recommended order front-loads the protocol + pipeline skeleton so later phases are
mostly additive command implementations.

### Phase 0 — Scaffold & protocol (foundation)
- `Cargo.toml`, `main.rs`, `cli.rs`, `constants.rs`, `error.rs`, `resp/` (decoder+encoder).
- TCP server: accept loop, per-connection task, read→decode→encode→write echo.
- **Accept**: RESP round-trip unit tests (simple/bulk/int/double/array/map/nil/error,
  RDB-style bulk without CRLF, multi-message frames, partial frames, decoder byte counter).

### Phase 1 — Core store, dispatch pipeline, strings
- `store/`, `state/{meta,locks,session}`, `commands/mod.rs` (Command enum + tables),
  `handler/` pipeline skeleton with §1.13 ordering, `commands/{strings,keys}.rs`,
  `handler/basic.rs`, `handler/config_cmd.rs` (CONFIG GET dir/dbfilename/append*).
- SET/GET (with Q4 fix), INCR (catch_errors), KEYS, PING, ECHO, TYPE, CONFIG GET.
- **Accept**: Python `test_store_and_state.py` store-record cases + `test_aof_and_auth.py`
  auth-gate case ported; live: `redis-cli PING/SET/GET/INCR/KEYS/TYPE` match Python server.

### Phase 2 — Lists
- `commands/lists.rs`, `handler/list_gate.rs`, `state/waits.rs` (BLPOP deadlines).
- RPUSH/LPUSH/LRANGE/LPOP (Q1 fix)/LLEN/BLPOP with 10ms poll + key-lock release while
  sleeping.
- **Accept**: `test_key_locks.py::blpop_does_not_hold_key_lock_while_waiting` ported;
  BLPOP immediate/timeout/zero-timeout behaviors match Python.

### Phase 3 — Streams
- `commands/streams.rs`, `handler/stream_gate.rs` (XREAD BLOCK 1ms poll).
- XADD id rules (Q2), XRANGE bounds, XREAD non-blocking (Q3) + BLOCK + `$`.
- **Accept**: XADD `*`/`ms-*`/explicit/invalid-id error strings byte-identical; XREAD
  blocking unblocks on XADD from another connection.

### Phase 4 — Sorted sets & geo
- `commands/{zsets,geo}.rs`, `handler/` registered-dispatch integration, GEOPOS wrapper
  (multi_hints encoding).
- ZADD/ZRANK/ZRANGE/ZCARD/ZSCORE/ZREM ordering (Q20); GEOADD validation, geohash
  encode/decode (26-bit interleave), GEODIST (Q21), GEOSEARCH.
- **Accept**: `test_sorted_sets.py` cases ported (score ordering, member tie-break,
  zrank parity); geohash encode/decode round-trips known values.

### Phase 5 — Transactions
- `state/session.rs` txn/watch/snapshot state, `handler/txn.rs`.
- MULTI/QUEUED/EXEC (whole-store snapshot, per-item errors, watch-abort `*-1`, flush
  touched keys, committed messages), DISCARD, WATCH/UNWATCH (deep-copies, lock rules).
- **Accept**: port `test_key_locks.py` txn cases (flush doesn't overwrite unrelated
  keys; aborted txn doesn't mutate lists) + `test_replication_ack.py` discard/exec
  broadcast cases (committed-message semantics).

### Phase 6 — Persistence (RDB + AOF)
- `persistence/` modules; startup order: parse RDB → setup AOF → replay AOF (bypasses
  auth, no re-persist).
- **Accept**: parse `app/rdb.hex` into expected entries (unit test fixture); AOF setup
  idempotence (manifest written once); replay of a crafted AOF reproduces
  `test_aof_replay_bypasses_client_auth_gate`.

### Phase 7 — Pub/Sub
- `state/pubsub.rs` + `handler/pubsub_cmds.rs`; subscribe-mode gate; writer-task
  fan-out with counts.
- **Accept**: port `test_store_and_state.py` pubsub cases (unsubscribe keeps client with
  other channels); PING-in-subscribe-mode `*2 pong ""`.

### Phase 8 — Replication (master + slave)
- `state/slaves.rs`, `handler/replication_cmds.rs`, `replication/`, server broadcast in
  the persist path (`replication_lock`, Q11), WAIT polling, slave bootstrap task (Q17
  fix), `SLAVE_RESPONDS_TO` silencing, `bytes_processed` accounting (Q13).
- **Accept**: port `test_replication_ack.py` (GETACK counting, bootstrap raw-RDB skip,
  replication-before-response ordering); two-process smoke test: rust master + rust
  slave handshake, SET replicates, WAIT acks; then rust master + **python** slave and
  python master + rust slave (cross-implementation compatibility).

### Phase 9 — Auth & ACL
- `state/acl.rs` (sha256), `handler/acl_cmds.rs`; login-on-connect, NOAUTH gate, AUTH,
  ACL WHOAMI/GETUSER/SETUSER (Q15).
- **Accept**: auth-gate tests (Phase 1 port) extended with real sha256 flows; WRONGPASS
  string parity.

### Phase 10 — Parity hardening & polish
- Cross-check every Q-item in §3 against the Python server (golden response diffing:
  script that replays identical command scripts against both servers on scratch ports
  and diffs raw bytes).
- Logging (`tracing`) at Python's debug points ([REQ]/[RES]/[SLAVE] lines) behind a
  flag.
- README for `redis-rust/`.

> CodeCrafters wiring is intentionally out of scope (decision §0).

---

## 6. Testing strategy
1. **Unit tests** per module: RESP codec, store records, xadd id math, zset ordering,
   geohash, rdb parser (fixture `app/rdb.hex` copied into `redis-rust/tests/fixtures/`),
   aof manifest, key-lock ordering/cancel-safety.
2. **Integration tests** (`tests/`): spawn the server on port 0 via a test helper
   (mirroring `tests/helpers.py`), speak raw RESP, assert exact wire bytes. Port the
   Python `unittest` suite case-by-case:
   - `test_key_locks.py` → `tests/concurrency.rs`
   - `test_sorted_sets.py` → `tests/zsets.rs`
   - `test_store_and_state.py` → `tests/store.rs` (+ registries)
   - `test_aof_and_auth.py` → `tests/persistence_auth.rs`
   - `test_replication_ack.py` → `tests/replication.rs`
3. **Parity harness** (Phase 10): a small script (can live in `redis-rust/parity/`)
   running the same command sequences against `uv run -m app.main` and the rust binary,
   diffing responses byte-for-byte on random/edge inputs.

---

## 7. Running the Rust server

- Build: `cargo build --release` (from `redis-rust/`).
- Run: `./target/release/cc-redis --port 6379 [--replicaof host port] [--dir DIR]
  [--dbfilename FILE] [--appendonly yes|no] [--appenddirname DIR]
  [--appendfilename FILE] [--appendfsync everysec|always]`.
- The binary accepts the same flags as the Python server (§1.11).

> No CodeCrafters wiring (decision §0).

---

## 8. Deliverable sizing (rough)
| Phase | Scope | Est. modules | Est. effort |
|---|---|---|---|
| 0 | RESP + scaffold | 5 | S |
| 1 | pipeline + strings | 8 | M |
| 2 | lists + BLPOP | 2 | S |
| 3 | streams | 2 | M |
| 4 | zsets + geo | 2 | M |
| 5 | transactions | 2 | M |
| 6 | RDB + AOF | 2 | M |
| 7 | pub/sub | 2 | S |
| 8 | replication | 3 | L |
| 9 | auth/ACL | 2 | S |
| 10 | parity + polish | — | M |

## 9. Future optimizations (explicitly out of scope for parity)
- DashMap / sharded store instead of one RwLock'd HashMap.
- Notify-based blocking (BLPOP/XREAD) instead of polling (keeps wire behavior, removes latency floors).
- Real AOF `everysec` background fsync (today: never writes, Q5).
- Incremental/compact snapshotting for EXEC instead of whole-store clone.
- RESP3 passthrough types (verbatim, attribute) — not used by the Python server today.

## 10. Closed decisions
1. **Q1 (LPOP empty)**, **Q4 (SET EX/PX)**, **Q17 (bootstrap chunking)**, and the
   RESP partial-message fragility: **FIXED** in the Rust port (user-confirmed).
2. Binary/package name: `cc-redis`.
3. Logging: `tracing` behind `RUST_LOG`, default info; debug lines mirror Python's
   loguru debug points.