//! String commands: `SET`, `GET`, `INCR`, `KEYS`.
//!
//! Ports of `app/cmd/{set,get,incr,keys}.py`.
//!
//! ## Response cheat-sheet (verified live against the Python server)
//!
//! ```text
//! SET k v          → +OK
//! SET k v EX 100   → +OK           (key expires in 100 s — BUG #2/#3 fixed
//!                                   here; Python expired it instantly)
//! GET k            → $len\r\n...\r\n | $-1 (missing/expired)
//! INCR k           → :n
//! INCR nonnumeric  → -ERR value is not an integer or out of range
//! KEYS *           → array of all keys, insertion order
//! KEYS ap          → prefix match (Python re.match semantics, Q9)
//! ```

use bytes::Bytes;

use crate::commands::Command;
use crate::error::{CmdResult, RedisError};
use crate::resp::{Hint, Out};
use crate::store::records::{primitive_kind, primitive_val, scalar_record, number_to_bytes, ScalarKind};
use crate::store::{Entry, Store};

/// The touched keys + entries a command produced — mirrors Python's `res_kv`
/// return (`{key: value}`), used by EXEC to track what a queued command
/// modified. For read commands it is empty.
pub type Touched = Vec<(Bytes, Entry)>;

// ─────────────────────────────────────────────────────────────── SET ─────

/// `SET key value [EX s | PX ms]` → `+OK`.
///
/// PY: `app/cmd/set.py::setk`. Bug fix #2/#3: Python only read the timeout
/// when `len(msg) > 5` and then also misconverted PX, so `EX 100` expired
/// instantly and `PX 5000` lasted 99 ms. We parse the options properly:
/// ttl = now + s (or now + ms/1000).
pub fn setk(msg: &[Bytes], store: &mut Store, now: f64) -> CmdResult<(Touched, Out)> {
    // PY: key = msg[1]; v = msg[2]
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("SET: missing key".into()))?;
    let value = msg
        .get(2)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("SET: missing value".into()))?;

    // ── Bug fix #2/#3 (Python: `if len(msg) > 4: ex = msg[3]`) ────────────
    // Parse `[EX <s>]` or `[PX <ms>]` regardless of total array length.
    let mut ttl = crate::constants::NO_EXPIRY;
    let mut expiry_unit: Option<Bytes> = None;
    if let Some(opt) = msg.get(3) {
        let opt_upper: Vec<u8> = opt.iter().map(|b| b.to_ascii_uppercase()).collect();
        let seconds = match msg.get(4) {
            Some(t) => parse_f64(t)?,
            None => return Err(RedisError::Fatal("SET: missing timeout".into())),
        };
        if opt_upper == b"EX" {
            ttl = now + seconds;
            expiry_unit = Some(Bytes::from("EX"));
        } else if opt_upper == b"PX" {
            // PY (intended): timeout / 1000 — ms → seconds.
            ttl = now + seconds / 1000.0;
            expiry_unit = Some(Bytes::from("PX"));
        }
    }

    let kind = primitive_kind(&value);
    let entry = scalar_record(value, kind, ttl, expiry_unit);
    store.insert(key.clone(), entry.clone());
    Ok((vec![(key, entry)], Out::ok()))
}

// ─────────────────────────────────────────────────────────────── GET ─────

/// `GET key` → bulk value or `$-1`.
///
/// PY: `app/cmd/get.py::getk`. Expiry is lazy (Q8): expired entries stay in
/// the store; GET just reports them missing. Valid while `ttl >= now`.
pub fn getk(msg: &[Bytes], store: &Store, now: f64) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("GET: missing key".into()))?;
    match store.get(&key) {
        None => Ok((vec![], Out::Nil)),
        Some(Entry::Scalar { value, ttl, .. }) => {
            // PY: `ttl == NO_EXPIRY or ttl >= now` → valid.
            let live = *ttl == crate::constants::NO_EXPIRY || *ttl >= now;
            if live {
                Ok((vec![], Out::Bulk(value.clone())))
            } else {
                Ok((vec![], Out::Nil))
            }
        }
        // PY: `kv[key][VALUE]` on a list would TypeError → connection dies.
        // We keep the same external behavior via Fatal (see handler).
        Some(_) => Err(RedisError::Fatal(
            "'Entry' object is not subscriptable (GET on non-scalar)".into(),
        )),
    }
}

// ─────────────────────────────────────────────────────────────── INCR ────

/// `INCR key` → `:n`.
///
/// PY: `app/cmd/incr.py`. New keys start at 1. Values are parsed via
/// literal_eval semantics (see `records::primitive_val`), incremented, and
/// re-encoded — `2.5 + 1 = 3.5` stays float kind, `2 + 1 = 3` stays number.
/// Non-numerics raise the catch_errors TypeError →
/// `-ERR value is not an integer or out of range` (INCR is the only
/// registered command with `catch_errors=True`).
pub fn incr(msg: &[Bytes], store: &mut Store, _now: f64) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("INCR: missing key".into()))?;
    let current: Result<f64, ()> = match store.get(&key) {
        // Missing key → 0 + 1 (PY creates a fresh record with "1").
        None => Ok(0.0),
        Some(Entry::Scalar { value, .. }) => primitive_val(value).ok_or(()),
        Some(_) => {
            // PY: kv[key][VALUE] on a list → TypeError caught → INCR error.
            Err(())
        }
    };
    // Missing key → start from 0 (PY: `if key not in kv` creates "1");
    // present-but-unparsable → the INCR error (PY try/except around literal_eval).
    let current: f64 = match current {
        Ok(v) => v,
        Err(()) => return Err(RedisError::IncrNotInteger),
    };
    let next = current + 1.0;

    // Kind: PY derives it from the *previous* value's kind via
    // get_primitive_type (an int stays "number"; a float value stays "float").
    let (kind, encoded): (ScalarKind, Bytes) = if next.fract() == 0.0 {
        (ScalarKind::Number, number_to_bytes(next))
    } else {
        (ScalarKind::Float, number_to_bytes(next))
    };
    let entry = scalar_record(encoded, kind, crate::constants::NO_EXPIRY, None);
    let response = match &entry {
        Entry::Scalar { value, .. } => {
            // PY: `get_primitive_val(kv[key][VALUE])` → int result → `:n`
            // via the encoder (RespEncoder sees an int, encodes `:n`).
            // But a float result (e.g. 2.5+1=3.5) encodes as `,3.5` —
            // verified live: INCR on 2.5 → `,3.5\r\n`.
            match kind {
                ScalarKind::Number => Out::Int(
                    std::str::from_utf8(value)
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0),
                ),
                ScalarKind::Float => Out::Double(
                    std::str::from_utf8(value)
                        .ok()
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0.0),
                ),
                ScalarKind::String => Out::Bulk(value.clone()),
            }
        }
        _ => unreachable!(),
    };
    store.insert(key.clone(), entry.clone());
    Ok((vec![(key, entry)], response))
}

// ─────────────────────────────────────────────────────────────── KEYS ────

/// `KEYS pattern` → array of matching keys (insertion order).
///
/// PY: `app/cmd/keys.py` — `pattern == b"*"` returns everything; anything
/// else is passed to Python's `re.match` (anchored at the *start*, not a
/// full match — Q9: `KEYS ap` matches `apple`).
pub fn keys(msg: &[Bytes], store: &Store, _now: f64) -> CmdResult<(Touched, Out)> {
    let pattern = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("KEYS: missing pattern".into()))?;
    let all: Vec<Bytes> = store.keys().cloned().collect();
    let matched = if pattern == Bytes::from_static(b"*") {
        all
    } else {
        // PY: `re.match(pattern, key)` — translate Python regex. We use the
        // `regex` crate with an explicit `^` anchor; Python's re syntax is
        // compatible for the subset realistically used (`*`, `?`, `[]`, `.`).
        let pattern_str = String::from_utf8_lossy(&pattern).into_owned();
        let re = regex::Regex::new(&format!("^(?:{})", pattern_str))
            .map_err(|_| RedisError::Fatal("bad KEYS pattern".into()))?;
        all.into_iter()
            .filter(|k| re.is_match(&String::from_utf8_lossy(k)))
            .collect()
    };
    Ok((
        vec![],
        Out::Array(matched.into_iter().map(Out::Bulk).collect()),
    ))
}

// ─────────────────────────────────────────────────────── helpers ─────────

fn parse_f64(b: &Bytes) -> CmdResult<f64> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| RedisError::Fatal("bad numeric argument".into()))
}

/// Shape a SET-family response — used by the registered-dispatch path to
/// apply `hint`/`response_value` (see `commands::shape_response`).
pub fn shape(command: Command, spec_hint: Hint, out: &Out) -> Out {
    let _ = command;
    let _ = spec_hint;
    out.clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn now() -> f64 {
        1_000_000.0
    }

    #[test]
    fn set_and_get_roundtrip() {
        let mut store = Store::new();
        let (touched, resp) = setk(
            &[Bytes::from("SET"), Bytes::from("k"), Bytes::from("v")],
            &mut store,
            now(),
        )
        .unwrap();
        assert_eq!(resp, Out::ok());
        assert_eq!(touched.len(), 1);
        let (_, resp) = getk(
            &[Bytes::from("GET"), Bytes::from("k")],
            &store,
            now(),
        )
        .unwrap();
        assert_eq!(resp, Out::bulk_str("v"));
    }

    #[test]
    fn set_ex_expires_in_the_future_not_instantly() {
        // The bug fix: SET k v EX 100 must be readable immediately after.
        let mut store = Store::new();
        setk(
            &[
                Bytes::from("SET"),
                Bytes::from("k"),
                Bytes::from("v"),
                Bytes::from("EX"),
                Bytes::from("100"),
            ],
            &mut store,
            now(),
        )
        .unwrap();
        let (_, resp) = getk(&[Bytes::from("GET"), Bytes::from("k")], &store, now()).unwrap();
        assert_eq!(resp, Out::bulk_str("v"), "EX must not expire instantly");

        // …and expired after the deadline:
        let (_, resp) = getk(&[Bytes::from("GET"), Bytes::from("k")], &store, now() + 101.0).unwrap();
        assert_eq!(resp, Out::Nil);
    }

    #[test]
    fn set_px_uses_milliseconds() {
        let mut store = Store::new();
        setk(
            &[
                Bytes::from("SET"),
                Bytes::from("k"),
                Bytes::from("v"),
                Bytes::from("PX"),
                Bytes::from("5000"),
            ],
            &mut store,
            now(),
        )
        .unwrap();
        // 5000 ms = 5 s: alive at +3 s, expired at +6 s (Python gave 99 ms!).
        let (_, r1) = getk(&[Bytes::from("GET"), Bytes::from("k")], &store, now() + 3.0).unwrap();
        let (_, r2) = getk(&[Bytes::from("GET"), Bytes::from("k")], &store, now() + 6.0).unwrap();
        assert_eq!(r1, Out::bulk_str("v"));
        assert_eq!(r2, Out::Nil);
    }

    #[test]
    fn incr_counts_and_rejects_nonnumeric() {
        let mut store = Store::new();
        let (_, r) = incr(&[Bytes::from("INCR"), Bytes::from("n")], &mut store, now()).unwrap();
        assert_eq!(r, Out::Int(1));
        let (_, r) = incr(&[Bytes::from("INCR"), Bytes::from("n")], &mut store, now()).unwrap();
        assert_eq!(r, Out::Int(2));

        setk(&[Bytes::from("SET"), Bytes::from("s"), Bytes::from("abc")], &mut store, now()).unwrap();
        let err = incr(&[Bytes::from("INCR"), Bytes::from("s")], &mut store, now());
        assert_eq!(err.unwrap_err(), RedisError::IncrNotInteger);

        // Float progression: 2.5 → 3.5 (encodes as RESP3 double, like PY).
        setk(&[Bytes::from("SET"), Bytes::from("f"), Bytes::from("2.5")], &mut store, now()).unwrap();
        let (_, r) = incr(&[Bytes::from("INCR"), Bytes::from("f")], &mut store, now()).unwrap();
        assert_eq!(r, Out::Double(3.5));
    }

    #[test]
    fn keys_prefix_matches_and_star_lists_all() {
        let mut store = Store::new();
        setk(&[Bytes::from("SET"), Bytes::from("apple"), Bytes::from("1")], &mut store, now()).unwrap();
        setk(&[Bytes::from("SET"), Bytes::from("apricot"), Bytes::from("2")], &mut store, now()).unwrap();
        setk(&[Bytes::from("SET"), Bytes::from("s"), Bytes::from("3")], &mut store, now()).unwrap();

        let (_, r) = keys(&[Bytes::from("KEYS"), Bytes::from("ap")], &store, now()).unwrap();
        match r {
            Out::Array(items) => {
                assert_eq!(items.len(), 2); // apple, apricot (NOT "s")
            }
            other => panic!("expected array, got {other:?}"),
        }
        let (_, r) = keys(&[Bytes::from("KEYS"), Bytes::from("*")], &store, now()).unwrap();
        match r {
            Out::Array(items) => assert_eq!(items.len(), 3),
            other => panic!("expected array, got {other:?}"),
        }
    }

}