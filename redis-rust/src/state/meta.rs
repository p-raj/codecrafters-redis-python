//! Server metadata: config + replication state.
//!
//! Port of `app/models.py` (`ConfigMeta`, `ReplicationMeta`, `MasterReplication`,
//! `SlaveReplication`, `ReplicationInfo`, `Role`) and the `INFO` output builder
//! from `handler._handle_replication_command`.

use std::path::PathBuf;

/// Connection kind — PY: `class ConnectionType(Enum): CLIENT = "client"; REPLICATION = "replication"`.
///
/// The replication connection is the socket a replica uses to stream commands
/// from its master; on it, only {REPLCONF, GET, INFO} get responses (Q12).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionType {
    Client,
    Replication,
}

/// Role — PY: `class Role(Enum): MASTER = "master"; SLAVE = "slave"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Master,
    Slave,
}

impl Role {
    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Master => "master",
            Role::Slave => "slave",
        }
    }
}

/// Persistence/CLI configuration — PY: `ConfigMeta`.
#[derive(Debug, Clone)]
pub struct Config {
    pub db_directory: PathBuf,
    pub db_filename: String,
    pub appendonly: String,   // "yes" | "no"
    pub appenddirname: String,
    pub appendfilename: String,
    pub appendfsync: String, // "everysec" | "always"
}

impl Config {
    /// Directory containing the AOF manifest/files — PY: `_aof_directory`.
    pub fn aof_directory(&self) -> PathBuf {
        self.db_directory.join(&self.appenddirname)
    }

    pub fn aof_manifest_path(&self) -> PathBuf {
        self.aof_directory()
            .join(format!("{}.manifest", self.appendfilename))
    }

    /// PY: `_incremental_aof_path` — `<appendfilename>.1.incr.aof`.
    pub fn incremental_aof_path(&self) -> PathBuf {
        self.aof_directory()
            .join(format!("{}.1.incr.aof", self.appendfilename))
    }
}

/// Replication state — PY: `ReplicationMeta` + `MasterReplication`.
#[derive(Debug, Clone)]
pub struct ReplicationMeta {
    /// This server's UUID (PY: `server_id = uuid.uuid4().hex`). Unused on the
    /// wire but kept for parity.
    pub id: String,
    pub role: Role,
    /// Host/port we listen on (PY: `ReplicationInfo`). Host is always
    /// "localhost" (DEFAULT_HOST).
    pub host: String,
    pub port: u16,
    /// Master-side state (replid + byte offset of the replication stream).
    pub master: MasterState,
    /// Slave-side state: `"host port"` of the master we replicate, if any.
    pub replica_of: Option<String>,
}

/// PY: `MasterReplication { master_replid, master_repl_offset }`.
#[derive(Debug, Clone)]
pub struct MasterState {
    pub replid: String,
    /// Bytes of *write commands* broadcast to replicas (Q11: only WRITE-kind
    /// commands bump the offset — REPLCONF/etc. don't).
    pub offset: u64,
}

impl ReplicationMeta {
    /// Build the `INFO` body lines (without the leading `role:` line).
    /// PY: `current_role_items()`.
    pub fn info_items(&self) -> Vec<(String, String)> {
        match self.role {
            Role::Master => vec![
                ("master_replid".into(), self.master.replid.clone()),
                (
                    "master_repl_offset".into(),
                    self.master.offset.to_string(),
                ),
            ],
            Role::Slave => vec![(
                "replica_of".into(),
                self.replica_of.clone().unwrap_or_default(),
            )],
        }
    }
}

/// Everything the handler needs to know about this server — PY: `ServerMeta`
/// (minus the acl + locks which live in their own `state` modules here).
#[derive(Debug, Clone)]
pub struct ServerMeta {
    pub config: Config,
    pub replication: ReplicationMeta,
}