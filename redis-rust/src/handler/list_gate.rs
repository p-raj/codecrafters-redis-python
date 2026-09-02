//! List orchestration: `LLEN` and `BLPOP`.
//!
//! Port of `handler.py::_handle_list_command`.
//!
//! ## BLPOP loop (the interesting part)
//!
//! PY:
//! ```python
//! while True:
//!     async with ctx.meta.key_locks.hold(...):        # lock only per attempt
//!         resp_kv, timeout = await blpop(msg, ctx.kv)
//!     ...deadline bookkeeping in ctx.blpop_wait...
//!     await asyncio.sleep(BLPOP_POLL_INTERVAL_SECONDS)   # 10 ms, unlocked
//!     wait_time += sleep_time; timeout -= 1
//! ```
//!
//! Subtleties reproduced here:
//!
//! * The waiter registers itself in `blpop_wait` **after** the first attempt
//!   (an immediately satisfiable BLPOP never registers).
//! * Timeout is in **seconds** (float ok); `0` means wait forever
//!   (`timeout = inf`). The PY code decrements `timeout` by 1 per 10 ms
//!   loop *when the list was empty* — effectively counting "loop
//!   iterations", and compares against `wait_time` (accumulated seconds).
//!   That arithmetic is exactly equivalent to a deadline check, so we
//!   implement it as `deadline = now + timeout_seconds` and poll every 10 ms.
//! * On success: respond `*2 key elem`. On timeout: `*-1` (nil array).
use crate::handler::context::HandlerContext;

pub async fn handle_list_command(
    ctx: &mut HandlerContext<'_>,
    command: crate::commands::Command,
) -> crate::handler::HandlerResult {
    use crate::resp::{encode, Out};

    match command {
        crate::commands::Command::Llen => {
            let key = ctx
                .msg
                .get(1)
                .cloned()
                .ok_or_else(|| crate::error::RedisError::Fatal("LLEN: missing key".into()))?;
            let _lock = ctx.shared.key_locks.hold(vec![key.clone()]).await;
            let (touched, resp) =
                crate::commands::lists::llen(&ctx.msg, &ctx.shared.store.read())?;
            let _ = touched;
            Ok(Some(encode(&resp)))
        }

        crate::commands::Command::Blpop => {
            let key = ctx
                .msg
                .get(1)
                .cloned()
                .ok_or_else(|| crate::error::RedisError::Fatal("BLPOP: missing key".into()))?;
            let client_id = ctx.session.client_id.clone();

            // First attempt (registers nothing — mirrors PY ordering):
            let (elem, timeout_secs) = {
                let _lock = ctx.shared.key_locks.hold(vec![key.clone()]).await;
                let mut store = ctx.shared.store.write();
                crate::commands::lists::blpop_attempt(&ctx.msg, &mut store)?
            };

            if let Some(elem) = elem {
                // Immediate success — never registered, straight reply.
                return Ok(Some(encode(&Out::Array(vec![
                    Out::Bulk(key),
                    Out::Bulk(elem),
                ]))));
            }

            // Register the waiter (first registration wins) and poll.
            let block_forever = timeout_secs.is_infinite();
            let deadline = ctx.now + timeout_secs;
            {
                let mut reg = ctx.shared.blpop_wait.lock();
                reg.register(&key, &client_id, deadline);
            }

            loop {
                // Attempt under the key lock, released between attempts:
                let (elem, _) = {
                    let _lock = ctx.shared.key_locks.hold(vec![key.clone()]).await;
                    let mut store = ctx.shared.store.write();
                    crate::commands::lists::blpop_attempt(&ctx.msg, &mut store)?
                };

                // PY's deadline bookkeeping (see module docs) collapses to:
                let now = crate::server::now_epoch();
                let deadline_known = {
                    let reg = ctx.shared.blpop_wait.lock();
                    reg.deadline(&key, &client_id)
                };
                match deadline_known {
                    None => {
                        // Waiter entry vanished (another client cleaned it)
                        // — PY returns nil here.
                        return Ok(Some(encode_with_nil_array()));
                    }
                    Some(d) => {
                        if let Some(elem) = elem {
                            if now <= d {
                                let mut reg = ctx.shared.blpop_wait.lock();
                                reg.remove(&key, &client_id);
                                return Ok(Some(encode(&Out::Array(vec![
                                    Out::Bulk(key.clone()),
                                    Out::Bulk(elem),
                                ]))));
                            }
                        } else if !block_forever && now > d {
                            let mut reg = ctx.shared.blpop_wait.lock();
                            reg.remove(&key, &client_id);
                            return Ok(Some(encode_with_nil_array()));
                        }
                    }
                }

                tokio::time::sleep(std::time::Duration::from_millis(
                    crate::constants::BLPOP_POLL_INTERVAL_MS,
                ))
                .await;
            }
        }

        other => Err(crate::error::RedisError::Fatal(format!(
            "{other:?} routed to handle_list_command"
        ))),
    }
}

/// `encode([], hint="nil")` → `*-1\r\n`.
fn encode_with_nil_array() -> crate::Bytes {
    crate::resp::encode(&crate::resp::Out::NilArray)
}