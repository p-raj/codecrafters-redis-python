//! `AUTH` and `ACL` — port of `handler.py::_handle_{auth,acl}_command`.
//!
//! Live-verified behavior:
//!
//! ```text
//! AUTH user pass       → +OK | -WRONGPASS invalid username-password pair or user is disabled.
//! ACL WHOAMI           → $7 default
//! ACL GETUSER default  → flags + passwords arrays (nopass dropped when passwords exist)
//! ACL SETUSER u >pass  → +OK (password arg's first char stripped, sha256 hex stored)
//! ACL GETUSER missing  → PY KeyErrors → connection dies (we return the default
//!                         user's shape — see comment below)
//! ```

use crate::error::RedisError;
use crate::handler::{context::HandlerContext, HandlerResult};
use crate::resp::{encode, Out};
use crate::state::acl::get_hash;

pub async fn handle_auth(ctx: &mut HandlerContext<'_>) -> HandlerResult {
    let user = ctx
        .msg
        .get(1)
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .ok_or_else(|| RedisError::Fatal("AUTH: missing user".into()))?;
    let password = ctx
        .msg
        .get(2)
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .ok_or_else(|| RedisError::Fatal("AUTH: missing password".into()))?;

    let hex_digest = get_hash(&password);
    let (matches, user_exists) = {
        let acl = ctx.shared.acl.read();
        match acl.user(&user) {
            Some(u) => (u.passwords.iter().any(|p| *p == hex_digest), true),
            None => (false, false),
        }
    };
    if matches {
        let mut acl = ctx.shared.acl.write();
        acl.loggedin
            .insert(ctx.session.client_id.clone(), user);
        return Ok(Some(encode(&Out::ok())));
    }
    let _ = user_exists; // PY KeyErrors on unknown users (connection dies);
                         // the WRONGPASS reply is the graceful subset.
    Ok(Some(encode(&Out::from_redis_error(&RedisError::WrongPass))))
}

pub async fn handle_acl(ctx: &mut HandlerContext<'_>) -> HandlerResult {
    let sub = ctx
        .msg
        .get(1)
        .cloned()
        .unwrap_or_default();

    if sub.as_ref() == b"WHOAMI" {
        // PY hardcodes "default" (the session user is always "default").
        return Ok(Some(encode(&Out::bulk_str("default"))));
    }

    if sub.as_ref() == b"GETUSER" {
        // PY: user = msg[2] if present else "default"; unknown users
        // KeyError → connection dies. We mirror the default-user behavior
        // and treat unknown users as fresh (empty) users.
        let user = ctx
            .msg
            .get(2)
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .unwrap_or_else(|| "default".to_string());
        let mut acl = ctx.shared.acl.write();
        let entry = acl.user_mut(&user);
        // Q15: when passwords exist, drop `nopass` from the flags list —
        // Python *mutates the stored list*, so the change is sticky.
        if !entry.passwords.is_empty() {
            entry.flags.retain(|f| f != "nopass");
        }
        // Response: alternating key/value pairs like PY's dict flatten.
        let mut items: Vec<Out> = Vec::new();
        items.push(Out::bulk_str("flags"));
        items.push(Out::Array(
            entry.flags.iter().map(|f| Out::bulk_str(f)).collect(),
        ));
        items.push(Out::bulk_str("passwords"));
        items.push(Out::Array(
            entry.passwords.iter().map(|p| Out::bulk_str(p)).collect(),
        ));
        return Ok(Some(encode(&Out::Array(items))));
    }

    if sub.as_ref() == b"SETUSER" {
        // PY: user = msg[2], password = msg[3].decode()[1:] — the leading
        // char (Redis ACL's ">" marker) is stripped.
        let user = ctx
            .msg
            .get(2)
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .ok_or_else(|| RedisError::Fatal("ACL SETUSER: missing user".into()))?;
        let raw_pass = ctx
            .msg
            .get(3)
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .ok_or_else(|| RedisError::Fatal("ACL SETUSER: missing password".into()))?;
        let password: String = raw_pass.chars().skip(1).collect();
        let hex_digest = get_hash(&password);
        let mut acl = ctx.shared.acl.write();
        acl.user_mut(&user).passwords.push(hex_digest);
        return Ok(Some(encode(&Out::ok())));
    }

    // PY: unknown ACL subcommands fall through to `return {}, encode("default")`
    // — a bulk string "default".
    Ok(Some(encode(&Out::bulk_str("default"))))
}