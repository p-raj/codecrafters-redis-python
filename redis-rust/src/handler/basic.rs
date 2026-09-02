//! Basic commands: `PING`, `ECHO`, `TYPE`.
//!
//! Port of `handler.py::_handle_basic_command`.
//!
//! Live-verified responses:
//!
//! ```text
//! PING            → +PONG
//! ECHO hey        → $3\r\nhey\r\n
//! ECHO a b        → two separate bulk strings concatenated ($1 a + $1 b)
//! TYPE str-key    → +string (number/float for those kinds)
//! TYPE list-key   → +list
//! TYPE zset-key   → +sorted_sets      (Q6!)
//! TYPE geo-key    → +geo
//! TYPE stream-key → +stream
//! TYPE missing    → +none
//! ```

use crate::commands::Command;
use crate::handler::{context::HandlerContext, HandlerResult};
use crate::resp::{encode, Out};

/// PING / ECHO / TYPE — all take the per-key lock only for TYPE (like PY).
pub async fn handle_basic(ctx: &mut HandlerContext<'_>, command: Command) -> HandlerResult {
    match command {
        Command::Ping => Ok(Some(encode(&Out::simple("PONG")))),

        Command::Echo => {
            // PY: encodes every argument as a separate bulk string and
            // concatenates the frames.
            let mut frames: Vec<Out> = Vec::new();
            for part in ctx.msg.iter().skip(1) {
                frames.push(Out::Bulk(part.clone()));
            }
            let mut buf = Vec::new();
            for frame in frames {
                buf.extend_from_slice(&encode(&frame));
            }
            Ok(Some(crate::Bytes::from(buf)))
        }

        Command::Type => {
            let key = ctx
                .msg
                .get(1)
                .cloned()
                .expect("TYPE checked for key presence in dispatch");
            let kind = {
                // Per-key lock, like PY (`_key_for_command` → [msg[1]]).
                let _lock = ctx
                    .shared
                    .key_locks
                    .hold(vec![key.clone()])
                    .await;
                ctx.shared
                    .store
                    .read()
                    .get(&key)
                    .map(|e| e.type_name().to_string())
            };
            Ok(Some(encode(&Out::simple(
                kind.as_deref().unwrap_or("none"),
            ))))
        }

        other => Err(crate::error::RedisError::Fatal(format!(
            "{other:?} routed to handle_basic"
        ))),
    }
}