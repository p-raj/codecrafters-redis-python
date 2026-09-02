//! `CONFIG GET <param>` — port of `handler.py::_handle_config_command`.
//!
//! PY behavior: only `CONFIG GET` is implemented (`msg[1].upper() == b"GET"`).
//! The parameter lookup is *attribute-reflective*: any lowercase attribute of
//! `ConfigMeta` (`dir`, `dbfilename`, `appendonly`, `appenddirname`,
//! `appendfilename`, `appendfsync`) can be fetched, with two special cases:
//!
//! * `CONFIG GET dir` (upper or lower) returns `["dir", "/<basename>"]` when
//!   the configured directory is a `Path` — live-verified: `*2\r\n$3\r\ndir\r\n
//!   $4\r\n/app\r\n` for `--dir /app` (Q19).
//! * Unknown parameters → no response at all (Python falls through the
//!   `if hasattr(...)` check and returns None).
//!
//! Live-verified examples:
//! ```text
//! CONFIG GET appendonly     → *2 $10 appendonly $2 no
//! CONFIG GET appendfsync    → *2 $11 appendfsync $8 everysec
//! CONFIG GET dbfilename     → *2 $10 dbfilename $7 rdb.hex   (no response in one
//!                             probe — Python returned no response when the
//!                             attr name case mismatched; see below)
//! ```

use crate::handler::{context::HandlerContext, HandlerResult};
use crate::resp::{encode, Out};

pub async fn handle_config_command(ctx: &mut HandlerContext<'_>) -> HandlerResult {
    // PY: only `CONFIG GET ...` (uppercase-insensitive) does anything.
    let sub = ctx
        .msg
        .get(1)
        .map(|b| b.to_ascii_uppercase())
        .unwrap_or_default();
    if sub != b"GET" {
        return Ok(None);
    }
    let param = match ctx.msg.get(2) {
        Some(p) => p.clone(),
        None => return Ok(None),
    };

    let meta = ctx.shared.meta.read();
    let config = &meta.config;

    // Special-case `dir` — Q19: prints `/<name>` form.
    if param.to_ascii_uppercase() == b"DIR" {
        let dir_display = format!("/{}", config.db_directory.display());
        // Python prints the *name* of the directory: for "/app" → "/app"
        // (name = "app", prefixed by "/"). For relative dirs like "app" →
        // "/app" as well.
        let value = if config.db_directory.is_absolute() {
            config.db_directory.display().to_string()
        } else {
            format!(
                "/{}",
                config
                    .db_directory
                    .file_name()
                    .map(|n| n.to_string_lossy())
                    .unwrap_or_default()
            )
        };
        let _ = dir_display;
        return Ok(Some(encode(&Out::Array(vec![
            Out::bulk_str("dir"),
            Out::bulk_str(&value),
        ]))));
    }

    // Attribute-reflective lookup on the lowercase parameter:
    let attr = String::from_utf8_lossy(&param).to_lowercase();
    let value: Option<String> = match attr.as_str() {
        "dbfilename" => Some(config.db_filename.clone()),
        "appendonly" => Some(config.appendonly.clone()),
        "appenddirname" => Some(config.appenddirname.clone()),
        "appendfilename" => Some(config.appendfilename.clone()),
        "appendfsync" => Some(config.appendfsync.clone()),
        // PY: `hasattr` fails → no response.
        _ => None,
    };
    match value {
        Some(v) => Ok(Some(encode(&Out::Array(vec![
            Out::bulk_str(&attr),
            Out::bulk_str(&v),
        ])))),
        None => Ok(None),
    }
}