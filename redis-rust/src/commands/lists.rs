//! List commands: `RPUSH`, `LPUSH`, `LPOP`, `LRANGE`, `LLEN`, `BLPOP`.
//!
//! Ports of `app/cmd/{push,pop,range,blpop}.py` + the BLPOP orchestration in
//! `handler._handle_list_command`.
//!
//! ## Storage note
//!
//! Lists use the **legacy raw shape**: the store maps key → `Entry::List`
//! directly (Python stored a bare Python list with no `_kind` wrapper).
//! `TYPE` reports these as `list` via `entry_kind`.
//!
//! ## Response cheat-sheet (verified live)
//!
//! ```text
//! RPUSH k a b c      → :3            (LPUSH reverses the new values)
//! LRANGE k 0 -1     → bulk array
//! LPOP k            → $elem\r\n     (single)
//! LPOP k 2          → *2 array of the first 2 elements
//! LPOP missing      → $-1           (BUG #1 fixed; Python killed the conn)
//! LLEN k            → :len
//! BLPOP k 0.2       → *2 k elem | *-1 on timeout (after ~0.2 s)
//! ```

use bytes::Bytes;

use crate::error::{CmdResult, RedisError};
use crate::resp::Out;
use crate::store::{Entry, Store};

use super::strings::Touched;

// ─────────────────────────────────────────────── RPUSH / LPUSH ──────────

/// `RPUSH key v...` / `LPUSH key v...` → `:new_length`.
///
/// PY: `app/cmd/push.py::push`. LPUSH inserts the values reversed at the
/// front; RPUSH appends. The handler applies `response_value=len` to the
/// resulting list.
pub fn push(msg: &[Bytes], store: &mut Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("PUSH: missing key".into()))?;
    let is_lpush = msg[0] == Bytes::from("LPUSH");
    let new_values: Vec<Bytes> = msg.iter().skip(2).cloned().collect();

    // PY: `larr = kv.get(key, [])` — note Python *shares* the list object and
    // then replaces it; the net effect is append/prepend semantics.
    let mut list: Vec<Bytes> = match store.get(&key) {
        None => Vec::new(),
        Some(Entry::List(l)) => l.clone(),
        Some(_) => {
            // Python would do larr.extend on a non-list → AttributeError,
            // killing the connection.
            return Err(RedisError::Fatal("'int' object has no attribute 'extend'".into()));
        }
    };
    if is_lpush {
        // PY: vals.reverse(); vals.extend(larr) → new items at the front,
        // in reverse order of the argument list.
        let mut vals = new_values;
        vals.reverse();
        vals.extend(list);
        list = vals;
    } else {
        list.extend(new_values);
    }
    let count = list.len() as i64;
    let snapshot = list.clone();
    store.insert(key.clone(), Entry::List(list.clone()));
    let _ = count; // count used by the dispatch layer via ResponseShape::Len
    // Raw list result; the dispatch path applies ResponseShape::Len → `:count`.
    Ok((
        vec![(key, Entry::List(snapshot.clone()))],
        Out::Array(list.into_iter().map(Out::Bulk).collect()),
    ))
}

// ───────────────────────────────────────────────────────────── LPOP ──────

/// `LPOP key [count]` → single bulk, `*N` array, or `$-1`.
///
/// PY: `app/cmd/pop.py::pop` — returns `None` for missing keys and empty
/// lists, which the Python handler then tried to unpack, **killing the
/// connection**. BUG #1 fix: we return `Out::Nil` (`$-1`) instead.
pub fn pop(msg: &[Bytes], store: &mut Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("LPOP: missing key".into()))?;
    let list: Vec<Bytes> = match store.get(&key) {
        Some(Entry::List(l)) if !l.is_empty() => l.clone(),
        // BUG #1 fix: missing/empty → nil (Python crashed here).
        _ => return Ok((vec![], Out::Nil)),
    };

    let snapshot = list.clone();
    if let Some(count_arg) = msg.get(2) {
        // PY: splice_at = int(msg[2]) clamped to [0, len]
        let mut n: usize = parse_usize(count_arg)?;
        if n > list.len() {
            n = list.len();
        }
        let popped: Vec<Bytes> = list[..n].to_vec();
        let rest: Vec<Bytes> = list[n..].to_vec();
        // PY: empty rest leaves an empty list in the store (no deletion).
        store.insert(key.clone(), Entry::List(rest));
        Ok((
            vec![(key, Entry::List(snapshot))],
            Out::Array(popped.into_iter().map(Out::Bulk).collect()),
        ))
    } else {
        // Single-element pop: front of the list.
        let mut rest = list;
        let elem = rest.remove(0);
        store.insert(key.clone(), Entry::List(rest));
        Ok((vec![(key, Entry::List(snapshot))], Out::Bulk(elem)))
    }
}

// ──────────────────────────────────────────────────────────── LRANGE ────

/// `LRANGE key start end` → slice with **inclusive** end and Python-style
/// negative index normalization.
///
/// PY: `app/cmd/range.py::lrange` — start<0 → `len+start` (floor 0); end
/// beyond length clamps to len-1; end<0 → `len+end` (floor 0); `start >=
/// len` → empty.
pub fn lrange(msg: &[Bytes], store: &Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("LRANGE: missing key".into()))?;
    let start: i64 = parse_i64(
        msg.get(2)
            .ok_or_else(|| RedisError::Fatal("LRANGE: missing start".into()))?,
    )?;
    let end: i64 = parse_i64(
        msg.get(3)
            .ok_or_else(|| RedisError::Fatal("LRANGE: missing end".into()))?,
    )?;

    let list: Vec<Bytes> = match store.get(&key) {
        Some(Entry::List(l)) => l.clone(),
        _ => return Ok((vec![], Out::Array(vec![]))),
    };
    let len = list.len() as i64;
    if list.is_empty() || start >= len {
        return Ok((vec![], Out::Array(vec![])));
    }

    // Normalize negative indices exactly like the Python code:
    let start = if start < 0 {
        let s = len + start;
        if s < 0 { 0 } else { s }
    } else {
        start
    };
    // PY: `end = len(larr) if end >= len(larr) else end` (clamped, not -1!)
    let mut end = if end >= len { len } else { end };
    if end < 0 {
        let e = len + end;
        end = if e < 0 { 0 } else { e };
    }

    // Slice [start .. end+1) — inclusive end, Python `larr[start:end+1]`.
    // The +1 for the inclusive end can exceed the list (end == len after
    // clamping), so cap at len for slicing.
    let start_u = start as usize;
    let end_u = ((end + 1) as usize).min(list.len());
    let slice: Vec<Bytes> = if start_u <= end_u && start_u < list.len() {
        list[start_u..end_u].to_vec()
    } else {
        vec![]
    };
    Ok((
        vec![],
        Out::Array(slice.into_iter().map(Out::Bulk).collect()),
    ))
}

// ───────────────────────────────────────────────────────────── LLEN ──────

/// `LLEN key` → `:len` (missing → 0). PY: `handler._handle_list_command`.
pub fn llen(msg: &[Bytes], store: &Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("LLEN: missing key".into()))?;
    let len = match store.get(&key) {
        Some(Entry::List(l)) => l.len() as i64,
        _ => 0,
    };
    Ok((vec![], Out::Int(len)))
}

// ───────────────────────────────────────────────────────────── BLPOP ────

/// One non-blocking BLPOP attempt.
///
/// PY: `app/cmd/blpop.py::blpop` returns `(key, elem_or_None, timeout)`.
/// The Python handler wraps this in a poll loop (10 ms interval), releasing
/// the key lock between attempts (see `handler/list_gate.rs`). Timeout arg:
/// last message element, **seconds** (float allowed); `0` = wait forever.
///
/// Returns `(Some(elem), timeout)` when it popped, `(None, timeout)` when
/// the list is empty (caller keeps polling until the deadline).
pub fn blpop_attempt(msg: &[Bytes], store: &mut Store) -> CmdResult<(Option<Bytes>, f64)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("BLPOP: missing key".into()))?;
    // PY: timeout = inf; `if float(msg[-1]) > 0.0: timeout = float(msg[-1])`
    let timeout = match msg.last() {
        Some(t) if msg.len() > 2 => {
            let parsed = parse_f64(t)?;
            if parsed > 0.0 { parsed } else { f64::INFINITY }
        }
        _ => f64::INFINITY,
    };
    let list: Vec<Bytes> = match store.get(&key) {
        Some(Entry::List(l)) => l.clone(),
        _ => return Ok((None, timeout)),
    };
    if list.is_empty() {
        return Ok((None, timeout));
    }
    let mut rest = list;
    let elem = rest.remove(0);
    store.insert(key, Entry::List(rest));
    Ok((Some(elem), timeout))
}

fn parse_usize(b: &Bytes) -> CmdResult<usize> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| RedisError::Fatal("not an integer".into()))
}

fn parse_i64(b: &Bytes) -> CmdResult<i64> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| RedisError::Fatal("not an integer".into()))
}

fn parse_f64(b: &Bytes) -> CmdResult<f64> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| RedisError::Fatal("not a float".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
    }

    #[test]
    fn rpush_lpush_and_len() {
        let mut s = Store::new();
        let (_, r) = push(&cmd(&["RPUSH", "q", "a", "b", "c"]), &mut s).unwrap();
        // Handler shapes with Len → :3; raw result is the list:
        assert!(matches!(r, Out::Array(_)));
        assert_eq!(llen(&cmd(&["LLEN", "q"]), &s).unwrap().1, Out::Int(3));

        // LPUSH puts new values at the FRONT, reversed:
        let (_, r) = push(&cmd(&["LPUSH", "q", "x", "y"]), &mut s).unwrap();
        if let Out::Array(items) = r {
            assert_eq!(items.len(), 5); // handler reports :5
        } else {
            panic!();
        }
        let (_, r) = lrange(&cmd(&["LRANGE", "q", "0", "-1"]), &s).unwrap();
        if let Out::Array(items) = r {
            // y, x, a, b, c
            let names: Vec<String> = items
                .iter()
                .map(|o| match o {
                    Out::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
                    _ => "?".into(),
                })
                .collect();
            assert_eq!(names, vec!["y", "x", "a", "b", "c"]);
        } else {
            panic!();
        }
    }

    #[test]
    fn lpop_single_count_and_missing() {
        let mut s = Store::new();
        push(&cmd(&["RPUSH", "q", "a", "b", "c"]), &mut s).unwrap();

        let (_, r) = pop(&cmd(&["LPOP", "q", "2"]), &mut s).unwrap();
        if let Out::Array(items) = r {
            assert_eq!(items.len(), 2);
        } else {
            panic!("count form must return an array");
        }
        let (_, r) = pop(&cmd(&["LPOP", "q"]), &mut s).unwrap();
        assert_eq!(r, Out::bulk_str("c"));

        // BUG #1 FIX: missing key returns nil instead of killing the conn.
        let (_, r) = pop(&cmd(&["LPOP", "nope"]), &mut s).unwrap();
        assert_eq!(r, Out::Nil);
        // …and so does an exhausted list:
        let _ = pop(&cmd(&["LPOP", "q"]), &mut s).unwrap();
        let (_, r) = pop(&cmd(&["LPOP", "q"]), &mut s).unwrap();
        assert_eq!(r, Out::Nil);
    }

    #[test]
    fn lrange_negative_indices() {
        let mut s = Store::new();
        push(&cmd(&["RPUSH", "q", "a", "b", "c", "d"]), &mut s).unwrap();
        let names = |r: Out| -> Vec<String> {
            match r {
                Out::Array(items) => items
                    .iter()
                    .map(|o| match o {
                        Out::Bulk(b) => String::from_utf8_lossy(b).into_owned(),
                        _ => "?".into(),
                    })
                    .collect(),
                _ => panic!("expected array"),
            }
        };
        assert_eq!(names(lrange(&cmd(&["LRANGE", "q", "0", "-1"]), &s).unwrap().1), vec!["a", "b", "c", "d"]);
        assert_eq!(names(lrange(&cmd(&["LRANGE", "q", "1", "2"]), &s).unwrap().1), vec!["b", "c"]);
        assert_eq!(names(lrange(&cmd(&["LRANGE", "q", "-2", "-1"]), &s).unwrap().1), vec!["c", "d"]);
        assert_eq!(names(lrange(&cmd(&["LRANGE", "q", "5", "9"]), &s).unwrap().1), Vec::<String>::new());
        assert_eq!(names(lrange(&cmd(&["LRANGE", "q", "0", "99"]), &s).unwrap().1), vec!["a", "b", "c", "d"]);
    }

    #[test]
    fn blpop_immediate_and_empty() {
        let mut s = Store::new();
        push(&cmd(&["RPUSH", "q", "item"]), &mut s).unwrap();
        let (elem, timeout) = blpop_attempt(&cmd(&["BLPOP", "q", "1"]), &mut s).unwrap();
        assert_eq!(elem, Some(Bytes::from("item")));
        assert_eq!(timeout, 1.0);

        // Empty list → None + the timeout for the poll loop:
        let (elem, timeout) = blpop_attempt(&cmd(&["BLPOP", "q", "0"]), &mut s).unwrap();
        assert_eq!(elem, None);
        assert_eq!(timeout, f64::INFINITY, "0 = block forever");
    }
}