//! Append-only-file persistence — port of `app/aof.py`.
//!
//! ## File layout (Redis 7 multi-part AOF, subset)
//!
//! ```text
//! <dir>/<appenddirname>/<appendfilename>.manifest     "file <name> seq <n> type i"
//! <dir>/<appenddirname>/<appendfilename>.1.incr.aof   RESP-encoded write commands
//! ```
//!
//! ## Behavior reproduced
//!
//! * `setup_aof` creates the directory, touches the manifest + the `.1.incr`
//!   file, and appends exactly one manifest line (idempotent — tested).
//! * `write_to_aof` appends **only WRITE-kind commands** and **only when
//!   `appendfsync == "always"`** (Q5: `everysec` writes nothing at all in
//!   this implementation — faithful to the Python gate).
//! * `read_from_aof` reads the manifest, then parses each listed file with
//!   the RESP decoder into a list of messages for replay.

use std::io::Write;
use std::path::PathBuf;

use crate::commands::{self, CommandKind};
use crate::state::meta::Config;

/// PY: `setup_aof(config)` — create files, ensure the manifest entry exists.
pub fn setup_aof(config: &Config) {
    if config.appendonly != "yes" {
        return;
    }
    let dir = config.aof_directory();
    std::fs::create_dir_all(&dir).ok();

    let manifest = config.aof_manifest_path();
    let aof_file = config.incremental_aof_path();

    // PY: manifest.touch(exist_ok=True) + file.touch(exist_ok=True)
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&manifest)
        .ok();
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&aof_file)
        .ok();

    // PY: `_ensure_manifest_entry` — append `file <name> seq <n> type i`
    // exactly once.
    let existing: Vec<String> = std::fs::read_to_string(&manifest)
        .map(|t| t.lines().map(|l| l.to_owned()).collect())
        .unwrap_or_default();
    let file_name = aof_file
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    if existing.iter().any(|l| l.contains(&file_name)) {
        return;
    }
    let seq = existing.len() + 1;
    let entry = format!("file {file_name} seq {seq} type i");
    if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&manifest) {
        if !existing.is_empty() {
            let _ = f.write_all(b"\n");
        }
        let _ = f.write_all(entry.as_bytes());
    }
}

/// PY: `write_to_aof(meta, msg, data)` — append one encoded command.
///
/// The gate: command must be in the table, be WRITE kind, appendonly on,
/// and `appendfsync == "always"` (Q5).
pub fn write_to_aof(config: &Config, msg: &[bytes::Bytes], encoded: &[u8]) {
    if config.appendonly != "yes" || config.appendfsync != "always" {
        return;
    }
    if msg.is_empty() {
        return;
    }
    let Some(cmd) = commands::parse_command(&msg[0]) else {
        return;
    };
    let Some(spec) = commands::spec(cmd) else {
        return;
    };
    if spec.kind != CommandKind::Write {
        return;
    }
    let path = config.incremental_aof_path();
    if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(path) {
        let _ = f.write_all(encoded);
        let _ = f.sync_data(); // "always" fsync policy
    }
}

/// PY: `read_from_aof(meta)` — parse every manifest-listed file into
/// messages (in order) for replay.
pub fn read_from_aof(config: &Config) -> Vec<crate::Msg> {
    let mut pending: Vec<crate::Msg> = Vec::new();
    if config.appendonly != "yes" {
        return pending;
    }
    let manifest = config.aof_manifest_path();
    let text = match std::fs::read_to_string(&manifest) {
        Ok(t) => t,
        Err(_) => return pending,
    };
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        // PY: line.split(" ")[1] — the file name.
        let file_name = match line.split(' ').nth(1) {
            Some(n) => n.to_owned(),
            None => continue,
        };
        let path: PathBuf = config.aof_directory().join(file_name);
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        // Feed through the RESP decoder (mirrors RespParser().feed(...) +
        // parse_all()).
        let mut dec = crate::resp::Decoder::new();
        dec.feed(&bytes);
        let Ok(msgs) = dec.drain_messages() else {
            continue;
        };
        for m in msgs {
            // Flatten array payloads into Vec<Bytes> command messages.
            if let crate::resp::RespIn::Array(items) = m {
                let msg: crate::Msg = items
                    .iter()
                    .filter_map(|i| i.as_bytes())
                    .collect();
                pending.push(msg);
            }
        }
    }
    pending
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config_in(dir: &std::path::Path) -> Config {
        Config {
            db_directory: dir.to_path_buf(),
            db_filename: "rdb.hex".into(),
            appendonly: "yes".into(),
            appenddirname: "appendonlydir".into(),
            appendfilename: "appendonly.aof".into(),
            appendfsync: "always".into(),
        }
    }

    /// Port of test_setup_aof_creates_files_and_manifest_once.
    #[test]
    fn setup_creates_files_and_manifest_once() {
        let tmp = tempfile_dir();
        let cfg = config_in(&tmp);
        setup_aof(&cfg);
        setup_aof(&cfg); // idempotent

        let manifest = tmp.join("appendonlydir/appendonly.aof.manifest");
        let aof = tmp.join("appendonlydir/appendonly.aof.1.incr.aof");
        assert!(aof.exists());
        assert_eq!(
            std::fs::read_to_string(&manifest).unwrap().lines().collect::<Vec<_>>(),
            vec!["file appendonly.aof.1.incr.aof seq 1 type i"]
        );
    }

    /// Port of test_aof_replay_bypasses_client_auth_gate (file side):
    /// the manifest is honored and messages come back in order.
    #[test]
    fn reads_manifest_listed_files_in_order() {
        let tmp = tempfile_dir();
        let dir = tmp.join("pineapple");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("orange.aof.manifest"),
            "file apple.aof.1.incr.aof seq 1 type i\n",
        )
        .unwrap();
        std::fs::write(
            dir.join("apple.aof.1.incr.aof"),
            b"*3\r\n$3\r\nSET\r\n$5\r\ngrape\r\n$3\r\n266\r\n\
              *3\r\n$3\r\nSET\r\n$9\r\nraspberry\r\n$3\r\n185\r\n",
        )
        .unwrap();
        let cfg = Config {
            db_directory: tmp.clone(),
            db_filename: "rdb.hex".into(),
            appendonly: "yes".into(),
            appenddirname: "pineapple".into(),
            appendfilename: "orange.aof".into(),
            appendfsync: "always".into(),
        };
        let msgs = read_from_aof(&cfg);
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0][1], bytes::Bytes::from("grape"));
        assert_eq!(msgs[1][2], bytes::Bytes::from("185"));
    }

    #[test]
    fn write_gate_respects_fsync_policy() {
        let tmp = tempfile_dir();
        // everysec → nothing written (Q5 parity):
        let mut cfg = config_in(&tmp);
        cfg.appendfsync = "everysec".into();
        setup_aof(&cfg);
        let msg = vec![bytes::Bytes::from("SET"), bytes::Bytes::from("k")];
        write_to_aof(&cfg, &msg, b"*2\r\n$3\r\nSET\r\n$1\r\nk\r\n");
        assert_eq!(
            std::fs::read(cfg.incremental_aof_path()).unwrap().len(),
            0
        );
        // always → written:
        cfg.appendfsync = "always".into();
        write_to_aof(&cfg, &msg, b"*2\r\n$3\r\nSET\r\n$1\r\nk\r\n");
        assert!(std::fs::read(cfg.incremental_aof_path()).unwrap().len() > 0);
    }

    fn tempfile_dir() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "cc-redis-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }
}