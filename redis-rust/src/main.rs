//! CLI entry point — port of `app/main.py` + `server.parse_args`.
//!
//! Flags (identical to the Python server):
//! ```text
//! --port N | -p N         listen port                       (default 6379)
//! --replicaof HOST PORT   run as a replica of that master
//! --dir DIR               RDB/AOF directory                  (default .)
//! --dbfilename FILE       RDB file name                      (default rdb.hex)
//! --appendonly yes|no     enable AOF                        (default no)
//! --appenddirname DIR     AOF directory name   (default appendonlydir)
//! --appendfilename FILE   AOF base file name   (default appendonly.aof)
//! --appendfsync everysec|always  AOF fsync policy (default everysec)
//! ```

use std::path::PathBuf;

fn main() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    if let Err(e) = rt.block_on(async_main()) {
        eprintln!("fatal: {e}");
        std::process::exit(1);
    }
}

async fn async_main() -> Result<(), String> {
    let args = parse_args(std::env::args().skip(1))?;

    // Build the server metadata — PY: build_server_meta(args, server_id).
    let server_id = uuid_like();
    let replication = if let Some((host, port)) = &args.replica_of {
        cc_redis::state::meta::ReplicationMeta {
            id: server_id,
            role: cc_redis::state::meta::Role::Slave,
            host: cc_redis::constants::DEFAULT_HOST.to_string(),
            port: args.port,
            master: cc_redis::state::meta::MasterState {
                replid: cc_redis::constants::DEFAULT_MASTER_REPL_ID.to_string(),
                offset: cc_redis::constants::INITIAL_REPLICATION_OFFSET,
            },
            replica_of: Some(format!("{} {}", host, port)),
        }
    } else {
        cc_redis::state::meta::ReplicationMeta {
            id: server_id,
            role: cc_redis::state::meta::Role::Master,
            host: cc_redis::constants::DEFAULT_HOST.to_string(),
            port: args.port,
            master: cc_redis::state::meta::MasterState {
                replid: cc_redis::constants::DEFAULT_MASTER_REPL_ID.to_string(),
                offset: cc_redis::constants::INITIAL_REPLICATION_OFFSET,
            },
            replica_of: None,
        }
    };
    let config = cc_redis::state::meta::Config {
        db_directory: args.dir.clone(),
        db_filename: args.db_filename.clone(),
        appendonly: args.appendonly.clone(),
        appenddirname: args.appenddirname.clone(),
        appendfilename: args.appendfilename.clone(),
        appendfsync: args.appendfsync.clone(),
    };
    let meta = cc_redis::state::meta::ServerMeta {
        config,
        replication,
    };

    let shared = cc_redis::state::Shared::new(meta, cc_redis::state::acl::AclState::new_default());

    cc_redis::server::run_server(shared)
        .await
        .map_err(|e| e.to_string())
}

/// Parsed CLI flags.
#[derive(Debug, Clone)]
struct Args {
    port: u16,
    replica_of: Option<(String, u16)>,
    dir: PathBuf,
    db_filename: String,
    appendonly: String,
    appenddirname: String,
    appendfilename: String,
    appendfsync: String,
}

/// Hand-rolled flag parsing — mirrors Python's ArgumentParser options
/// (including `-p` as the short form of `--port`).
fn parse_args<I: Iterator<Item = String>>(mut argv: I) -> Result<Args, String> {
    let mut args = Args {
        port: cc_redis::constants::DEFAULT_PORT,
        replica_of: None,
        dir: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
        db_filename: cc_redis::constants::DEFAULT_DB_FILENAME.to_string(),
        appendonly: cc_redis::constants::DEFAULT_APPENDONLY.to_string(),
        appenddirname: cc_redis::constants::DEFAULT_APPEND_DIRNAME.to_string(),
        appendfilename: cc_redis::constants::DEFAULT_APPEND_FILENAME.to_string(),
        appendfsync: cc_redis::constants::DEFAULT_APPEND_FSYNC.to_string(),
    };

    while let Some(flag) = argv.next() {
        let mut take = |name: &str| -> Result<String, String> {
            argv.next().ok_or_else(|| format!("missing value for {name}"))
        };
        match flag.as_str() {
            "-p" | "--port" => {
                args.port = take("--port")?
                    .parse()
                    .map_err(|_| "invalid port".to_string())?;
            }
            "--replicaof" => {
                // Python's argparse consumes ONE argv token ("localhost 6379")
                // — that is how CodeCrafters passes it. We also accept the
                // two-token form ("--replicaof localhost 6379") as a safe
                // superset: if the next token is a port number, use it;
                // otherwise the value was the single-token form.
                let first = take("--replicaof")?;
                args.replica_of = Some(match first.split_once(' ') {
                    // Single token "host port" (Python style).
                    Some((host, port)) => {
                        let port: u16 = port
                            .trim()
                            .parse()
                            .map_err(|_| "invalid replica port".to_string())?;
                        (host.to_owned(), port)
                    }
                    // Two-token form: "host" then "port".
                    None => {
                        let port: u16 = take("--replicaof")?
                            .parse()
                            .map_err(|_| "invalid replica port".to_string())?;
                        (first, port)
                    }
                });
            }
            "--dir" => args.dir = PathBuf::from(take("--dir")?),
            "--dbfilename" => args.db_filename = take("--dbfilename")?,
            "--appendonly" => args.appendonly = take("--appendonly")?,
            "--appenddirname" => args.appenddirname = take("--appenddirname")?,
            "--appendfilename" => args.appendfilename = take("--appendfilename")?,
            "--appendfsync" => args.appendfsync = take("--appendfsync")?,
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    Ok(args)
}

/// PY: `uuid.uuid4().hex` — 32 hex chars. We don't need cryptographic
/// uniqueness; a pid+time mix is fine (see state/session.rs for the same
/// trick per-connection).
fn uuid_like() -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id() as u128;
    let mixed = (nanos ^ pid.rotate_left(64)) as u64;
    let mixed2 = (nanos >> 64) as u64 ^ (pid as u64);
    format!("{:016x}{:016x}", mixed, mixed2)
}