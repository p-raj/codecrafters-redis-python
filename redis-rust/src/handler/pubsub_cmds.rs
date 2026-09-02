//! Pub/sub commands: `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`.
//!
//! Port of `handler.py::_handle_{subscribe,publish}_command`.
//!
//! Live-verified responses:
//! ```text
//! SUBSCRIBE ch      → *3 $9 subscribe $<len> ch :1      (count = session's total)
//! UNSUBSCRIBE ch    → *3 $11 unsubscribe $<len> ch :0   (count after removal)
//! PUBLISH ch msg    → :delivered
//! ```
//!
//! Note the count is the **session's** channel count (`len(self.channels)`),
//! not the registry's subscriber count.

use crate::commands::Command;
use crate::error::RedisError;
use crate::handler::{context::HandlerContext, HandlerResult};
use crate::resp::{encode, Out};

pub async fn handle_subscribe_command(
    ctx: &mut HandlerContext<'_>,
    command: Command,
) -> HandlerResult {
    let channel = ctx
        .msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("subscribe: missing channel".into()))?;

    match command {
        Command::Subscribe => {
            ctx.shared.pubsub.subscribe(
                &ctx.session.client_id,
                &channel,
                ctx.session.outbound.clone(),
            );
            ctx.session.channels.insert(channel.clone());
            let count = ctx.session.channel_count() as i64;
            Ok(Some(encode(&Out::Array(vec![
                Out::bulk_str("subscribe"),
                // PY lowercases the channel name for the response:
                Out::bulk_str(&String::from_utf8_lossy(&channel).to_lowercase()),
                Out::Int(count),
            ]))))
        }
        Command::Unsubscribe => {
            ctx.shared.pubsub.unsubscribe(&ctx.session.client_id, &channel);
            ctx.session.channels.remove(&channel);
            let count = ctx.session.channel_count() as i64;
            Ok(Some(encode(&Out::Array(vec![
                Out::bulk_str("unsubscribe"),
                Out::bulk_str(&String::from_utf8_lossy(&channel).to_lowercase()),
                Out::Int(count),
            ]))))
        }
        other => Err(RedisError::Fatal(format!(
            "{other:?} routed to handle_subscribe_command"
        ))),
    }
}

pub async fn handle_publish(ctx: &mut HandlerContext<'_>) -> HandlerResult {
    let channel = ctx
        .msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("PUBLISH: missing channel".into()))?;
    let message = ctx
        .msg
        .get(2)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("PUBLISH: missing message".into()))?;
    let count = ctx.shared.pubsub.publish(&channel, &message).await;
    Ok(Some(encode(&Out::Int(count as i64))))
}