//! # Command registry: names, kinds, and dispatch metadata.
//!
//! Port of `app/commands.py`.
//!
//! ## Educational overview
//!
//! The Python server defines a `CommandSpec` per command and stores them in
//! the `COMMANDS` table:
//!
//! ```python
//! @dataclass(frozen=True)
//! class CommandSpec:
//!     kind: CommandKind        # READ | WRITE | INTERNAL | REPLICATION
//!     fn: Callable             # the implementation
//!     get_key: Callable        # msg -> key(s) for locking
//!     hint: str | None         # response encoding hint
//!     response_value: Callable # post-process the result (e.g. len)
//!     catch_errors: bool       # return -ERR instead of dying
//! ```
//!
//! The table drives **six** different behaviors, all reproduced here:
//!
//! 1. **Dispatch** - which commands go through the "registered" path in the
//!    handler (`REGISTERED_DISPATCH_COMMANDS`).
//! 2. **Locking** - `get_key` decides which key(s) the per-key locks cover.
//! 3. **Replication** - only `WRITE` commands bump the master offset and are
//!    broadcast (Q11); `INTERNAL` is broadcast but doesn't bump the offset.
//! 4. **AOF** - only `WRITE` commands are appended to the AOF (Q5).
//! 5. **Queuing** - `command in COMMANDS` decides whether an in-txn command
//!    gets queued (`+QUEUED`) vs. handled inline.
//! 6. **Response encoding** - `hint` + `response_value` shape the reply.
//!
//! ## Rust representation

pub mod geo;
pub mod lists;
pub mod streams;
pub mod strings;
pub mod zsets;

use bytes::Bytes;

use crate::resp::{Hint, Out};

/// Command names — PY: `class Command(bytes, Enum)`.
///
/// Rust enums can't carry the raw wire bytes as easily as Python's `bytes`
/// enum, so we keep a `name()` → `Bytes` mapping and parse by
/// case-insensitive comparison (PY: `Command(value.upper())`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Command {
    Set,
    Get,
    Rpush,
    Lpush,
    Lrange,
    Lpop,
    Incr,
    Xadd,
    Xrange,
    Xread,
    Keys,
    Type,
    Zadd,
    Zrank,
    Zrange,
    Zcard,
    Zscore,
    Zrem,
    Geoadd,
    Geopos,
    Geodist,
    Geosearch,
    // hand-written handlers (not "registered dispatch"):
    Blpop,
    Discard,
    Echo,
    Exec,
    Info,
    Llen,
    Multi,
    Ping,
    Psync,
    Replconf,
    Watch,
    Unwatch,
    Wait,
    Config,
    Subscribe,
    Unsubscribe,
    Psubscribe,
    Punsubscribe,
    Quit,
    Reset,
    Publish,
    Acl,
    Auth,
}

impl Command {
    /// Wire name (uppercase, like the Python enum values).
    pub fn name(&self) -> &'static [u8] {
        use Command::*;
        match self {
            Set => b"SET",
            Get => b"GET",
            Rpush => b"RPUSH",
            Lpush => b"LPUSH",
            Lrange => b"LRANGE",
            Lpop => b"LPOP",
            Incr => b"INCR",
            Xadd => b"XADD",
            Xrange => b"XRANGE",
            Xread => b"XREAD",
            Keys => b"KEYS",
            Type => b"TYPE",
            Zadd => b"ZADD",
            Zrank => b"ZRANK",
            Zrange => b"ZRANGE",
            Zcard => b"ZCARD",
            Zscore => b"ZSCORE",
            Zrem => b"ZREM",
            Geoadd => b"GEOADD",
            Geopos => b"GEOPOS",
            Geodist => b"GEODIST",
            Geosearch => b"GEOSEARCH",
            Blpop => b"BLPOP",
            Discard => b"DISCARD",
            Echo => b"ECHO",
            Exec => b"EXEC",
            Info => b"INFO",
            Llen => b"LLEN",
            Multi => b"MULTI",
            Ping => b"PING",
            Psync => b"PSYNC",
            Replconf => b"REPLCONF",
            Watch => b"WATCH",
            Unwatch => b"UNWATCH",
            Wait => b"WAIT",
            Config => b"CONFIG",
            Subscribe => b"SUBSCRIBE",
            Unsubscribe => b"UNSUBSCRIBE",
            Psubscribe => b"PSUBSCRIBE",
            Punsubscribe => b"PUNSUBSCRIBE",
            Quit => b"QUIT",
            Reset => b"RESET",
            Publish => b"PUBLISH",
            Acl => b"ACL",
            Auth => b"AUTH",
        }
    }

    /// Lowercase name — used in the subscribe-mode error message
    /// (`'get'`, `'set'`, …).
    pub fn lower(&self) -> String {
        String::from_utf8_lossy(self.name()).to_lowercase()
    }
}

/// Command kind — PY: `CommandKind` enum. Drives replication + AOF behavior.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandKind {
    Read,
    Write,
    /// PY `INTERNAL`: broadcast to replicas but does NOT bump the offset
    /// (used for REPLCONF/CONFIG stubs registered in the table).
    Internal,
}

/// The `COMMANDS` table entry — PY: `CommandSpec`. The `fn`/`response_value`
/// fields become an enum + method since Rust can't store arbitrary callables
/// in a static table ergonomically.
#[derive(Debug, Clone, Copy)]
pub struct CommandSpec {
    pub kind: CommandKind,
    /// Key extraction for locking (PY: `get_key`) — all registered commands
    /// use `msg[1]`, so we hard-code that here; WATCH/XREAD have custom rules
    /// handled in the handler.
    pub key_at: Option<usize>,
    pub hint: Hint,
    /// PY: `response_value` — how to turn the command's raw result into the
    /// wire value (e.g. `len` for RPUSH/LPUSH).
    pub response: ResponseShape,
    /// PY: `catch_errors` — true for INCR only.
    pub catch_errors: bool,
}

/// PY: `response_value=...` callables, materialized as a small enum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResponseShape {
    /// PY `_identity` — return the value as-is.
    Identity,
    /// PY `len` — RPUSH/LPUSH return the list length.
    Len,
}

impl CommandSpec {
    /// PY: `spec.get_key(msg)` for the registered commands. Returns the keys
    /// the per-key locks must cover. (A Vec because XREAD can lock many
    /// keys; here registered commands lock exactly one.)
    pub fn keys_for(&self, msg: &[Bytes]) -> Vec<Bytes> {
        match self.key_at {
            Some(i) => msg.get(i).cloned().into_iter().collect(),
            None => Vec::new(),
        }
    }
}

/// Registered command table — PY: `COMMANDS` dict. Order is irrelevant; the
/// `Set` membership tests below mirror the Python sets.
///
/// NOTE: PY also registers REPLCONF/CONFIG/GEOPOS with `NotImplementedError`
/// stubs — those exist so in-txn versions get *queued*. We register them too
/// with `key_at = Some(1)` and kind Read/Write accordingly, but the handler
/// routes them to their real implementations (never to the stub).
pub fn spec(command: Command) -> Option<CommandSpec> {
    use Command::*;
    use CommandKind::*;
    let s = CommandSpec {
        kind: Read,
        key_at: Some(1),
        hint: Hint::None,
        response: ResponseShape::Identity,
        catch_errors: false,
    };
    Some(match command {
        // PY: SET — WRITE, get_key=msg[1], hint="simple"
        Set => CommandSpec { kind: Write, hint: Hint::Simple, ..s },
        Get => s,
        // PY: RPUSH/LPUSH — WRITE, response_value=len
        Rpush | Lpush => CommandSpec { kind: Write, response: ResponseShape::Len, ..s },
        Lrange => s,
        // PY: LPOP — WRITE (no response_value; returns the popped value)
        Lpop => CommandSpec { kind: Write, ..s },
        // PY: INCR — WRITE, catch_errors=True
        Incr => CommandSpec { kind: Write, catch_errors: true, ..s },
        Xadd => CommandSpec { kind: Write, ..s },
        Xrange => s,
        // XREAD has a *custom* key rule in the handler (STREAMS … list).
        Xread => CommandSpec { key_at: None, ..s },
        Keys => CommandSpec { key_at: Some(1), ..s },
        // TYPE has a hand-written handler (PY: `Command.TYPE` is only used for
        // its `get_key` rule → msg[1]; it is NOT in the COMMANDS dispatch table).
        Type => CommandSpec { key_at: Some(1), ..s },
        Zadd => CommandSpec { kind: Write, hint: Hint::Simple, ..s },
        Zrank => CommandSpec { hint: Hint::Nil, ..s },
        Zrange => s,
        Zcard => s,
        Zscore => s,
        Zrem => CommandSpec { kind: Write, ..s },
        Geoadd => CommandSpec { kind: Write, ..s },
        Geopos => s, // stub in the table (handler implements it)
        Geodist => s,
        Geosearch => s,
        // Stubs Python registers so in-txn copies get queued:
        Replconf => CommandSpec { kind: Internal, ..s },
        Config => CommandSpec { kind: Read, ..s },
        // Not in the COMMANDS table at all:
        _ => return None,
    })
}

/// PY: `REGISTERED_DISPATCH_COMMANDS` — the 17 commands the handler runs
/// through `_handle_registered_command` (spec table + per-key lock).
pub fn is_registered(command: Command) -> bool {
    use Command::*;
    matches!(
        command,
        Set | Get
            | Rpush
            | Lpush
            | Lrange
            | Lpop
            | Incr
            | Keys
            | Zadd
            | Zrank
            | Zrange
            | Zcard
            | Zscore
            | Zrem
            | Geoadd
            | Geodist
            | Geosearch
    )
}

/// Commands whose spec exists (used by the MULTI queuing rule:
/// `command in COMMANDS`). PY table members: the 17 registered + XADD +
/// XRANGE + XREAD + REPLCONF + CONFIG + GEOPOS.
pub fn in_commands_table(command: Command) -> bool {
    use Command::*;
    matches!(
        command,
        Set | Get
            | Rpush
            | Lpush
            | Lrange
            | Lpop
            | Incr
            | Keys
            | Zadd
            | Zrank
            | Zrange
            | Zcard
            | Zscore
            | Zrem
            | Geoadd
            | Geodist
            | Geosearch
            | Xadd
            | Xrange
            | Xread
            | Replconf
            | Config
            | Geopos
    )
}

/// PY: `SLAVE_RESPONDS_TO = {REPLCONF, GET, INFO}` — the only commands a
/// replica answers on its replication connection (Q12).
pub fn slave_responds_to(command: Command) -> bool {
    matches!(command, Command::Replconf | Command::Get | Command::Info)
}

/// PY: `SUBSCRIBE_MODE_COMMANDS` — allowed while any subscription is active.
pub fn subscribe_mode_command(command: Command) -> bool {
    use Command::*;
    matches!(
        command,
        Subscribe | Unsubscribe | Psubscribe | Punsubscribe | Ping | Quit | Reset
    )
}

/// PY: `parse_command` — case-insensitive name → Command.
pub fn parse_command(name: &Bytes) -> Option<Command> {
    let upper: Vec<u8> = name.iter().map(|b| b.to_ascii_uppercase()).collect();
    // Linear scan is fine: ~45 entries, called once per message.
    let all = [
        Command::Set, Command::Get, Command::Rpush, Command::Lpush,
        Command::Lrange, Command::Lpop, Command::Incr, Command::Xadd,
        Command::Xrange, Command::Xread, Command::Keys, Command::Type,
        Command::Zadd,
        Command::Zrank, Command::Zrange, Command::Zcard, Command::Zscore,
        Command::Zrem, Command::Geoadd, Command::Geopos, Command::Geodist,
        Command::Geosearch, Command::Blpop, Command::Discard, Command::Echo,
        Command::Exec, Command::Info, Command::Llen, Command::Multi,
        Command::Ping, Command::Psync, Command::Replconf, Command::Watch,
        Command::Unwatch, Command::Wait, Command::Config, Command::Subscribe,
        Command::Unsubscribe, Command::Psubscribe, Command::Punsubscribe,
        Command::Quit, Command::Reset, Command::Publish, Command::Acl,
        Command::Auth,
    ];
    all.into_iter().find(|c| c.name() == upper.as_slice())
}

/// Shape the wire value for a registered command result — PY:
/// `spec.response_value(result)` + `spec.hint`.
pub fn shape_response(spec: &CommandSpec, value: &Out) -> Out {
    match spec.response {
        ResponseShape::Identity => value.clone(),
        // `len` turns an array/list result into `:N`.
        ResponseShape::Len => match value {
            Out::Array(items) => Out::Int(items.len() as i64),
            other => other.clone(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_case_insensitively() {
        assert_eq!(parse_command(&Bytes::from("set")), Some(Command::Set));
        assert_eq!(parse_command(&Bytes::from("SET")), Some(Command::Set));
        assert_eq!(parse_command(&Bytes::from("Geopos")), Some(Command::Geopos));
        assert_eq!(parse_command(&Bytes::from("NOPE")), None);
    }

    #[test]
    fn kinds_match_python() {
        assert_eq!(spec(Command::Set).unwrap().kind, CommandKind::Write);
        assert_eq!(spec(Command::Get).unwrap().kind, CommandKind::Read);
        assert_eq!(spec(Command::Incr).unwrap().catch_errors, true);
        assert_eq!(spec(Command::Set).unwrap().hint, Hint::Simple);
        assert_eq!(spec(Command::Zrank).unwrap().hint, Hint::Nil);
        assert_eq!(spec(Command::Rpush).unwrap().response, ResponseShape::Len);
        assert!(is_registered(Command::Set));
        assert!(!is_registered(Command::Xadd)); // XADD has its own path
        assert!(in_commands_table(Command::Xadd));
        assert!(!in_commands_table(Command::Ping));
        assert!(slave_responds_to(Command::Replconf));
        assert!(!slave_responds_to(Command::Set));
        assert!(subscribe_mode_command(Command::Ping));
    }
}