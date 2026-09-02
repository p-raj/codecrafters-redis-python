//! Stream commands: `XADD`, `XRANGE`, `XREAD`.
//!
//! Ports of `app/cmd/{xadd,xrange,xread}.py`.
//!
//! ## Stream storage
//!
//! ```text
//! Entry::Stream(Vec<StreamItem>)
//! StreamItem { id: b"1526919030474-0", fields: {b"temp": b"36"}, inserted_at: f64 }
//! ```
//!
//! ## ID rules (all verified live)
//!
//! * `XADD k * ...` on an **empty** stream → id = `<now_ms>-0`.
//! * `XADD k * ...` on a **non-empty** stream → Python *crashes*
//!   (`'int' object has no attribute 'decode'`, connection dies). Live bug
//!   discovered during porting; here we fix it to generate the next id the
//!   way the Python code obviously intended (last ms-seq + 1 … or a fresh
//!   timestamp when the clock advanced) — a strict improvement, invisible to
//!   correct clients.
//! * `XADD k 5-* ...` → `5-<last_seq+1>` (or `5-1` when the prefix is 0 and
//!   the stream is empty; error when 5 < last ms).
//! * explicit id must be `> 0-0` and `>` the last entry, else the two
//!   exact error strings below.
//!
//! ## XRANGE bounds
//!
//! `-`/`0-0` → first entry; `+` → last; ids match *exactly* (no
//! interpolation): if the start id doesn't exist the range is empty; if the
//! end id doesn't exist the range runs to the last entry ≤ it … actually
//! Python scans forward while `values[j][0] != end`, so a missing end id
//! makes it fall out to "to the end". Verified live: `XRANGE k 1-1 1-1`
//! yields just that entry; `XRANGE k 2-0 +` yields from 2-0 to the end.
//!
//! ## XREAD semantics (Q3)
//!
//! Non-blocking XREAD returns entries **inclusive** of the given id and
//! requires the key to exist as a stream with ≥1 entry; missing streams are
//! skipped entirely. `BLOCK ms` adds polling with a `$` variant = only
//! entries inserted after the command started. Timeout → `*-1` (nil array).

use bytes::Bytes;
use indexmap::IndexMap;

use crate::error::{CmdResult, RedisError};
use crate::resp::Out;
use crate::store::records::stream_record;
use crate::store::{Entry, Store, StreamItem};

use super::strings::Touched;

// ────────────────────────────────────────────── id parsing/formatting ────

/// Split `b"123-456"` → `(123, 456)`. Errors like Python's unpack failures.
pub fn parse_id(id: &Bytes) -> CmdResult<(u64, u64)> {
    let s = std::str::from_utf8(id).map_err(|_| RedisError::Fatal("bad utf8 id".into()))?;
    let (ms, seq) = s
        .split_once('-')
        .ok_or_else(|| RedisError::Fatal("list index out of range".into()))?;
    let ms: u64 = ms
        .parse()
        .map_err(|_| RedisError::Fatal("invalid id ms".into()))?;
    let seq: u64 = seq
        .parse()
        .map_err(|_| RedisError::Fatal("invalid id seq".into()))?;
    Ok((ms, seq))
}

fn fmt_id(ms: u64, seq: u64) -> Bytes {
    Bytes::from(format!("{}-{}", ms, seq))
}

/// The last entry's id, if the stream has entries.
fn last_id(items: &[StreamItem]) -> Option<(u64, u64)> {
    items.last().map(|i| parse_id(&i.id).unwrap_or((0, 0)))
}

fn time_ms(now: f64) -> u64 {
    (now * 1000.0) as u64
}

// ─────────────────────────────────────────────────────────────── XADD ────

/// `XADD key id field value [field value ...]` → bulk id.
///
/// PY: `app/cmd/xadd.py::xadd` + `_handle_stream_key`. The odd-field-pairs
/// case (`XADD k 1-1 onlyfield`) crashes Python with `IndexError`; we keep
/// that fatal (connection dies — Q10 parity).
pub fn xadd(msg: &[Bytes], store: &mut Store, now: f64) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("XADD: missing key".into()))?;
    let requested_id = msg
        .get(2)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("XADD: missing id".into()))?;

    // Ensure the stream exists (PY: `if key not in kv: kv[key] = stream_record()`).
    if !matches!(store.get(&key), Some(Entry::Stream(_))) {
        store.insert(key.clone(), stream_record());
    }
    let items = match store.get_mut(&key) {
        Some(Entry::Stream(v)) => v,
        Some(_) => {
            // PY: kv[key][VALUE] on a scalar → fatal TypeError.
            return Err(RedisError::Fatal("stream key holds a non-stream".into()));
        }
        None => unreachable!("inserted above"),
    };

    // ── Resolve the id (PY `_handle_stream_key`) ──────────────────────────
    let resolved: Bytes = if requested_id == Bytes::from_static(b"*") {
        // PY `_generate_full_sequence` for a NON-empty stream literally
        // returns the LAST id unchanged (`f"{last_key_pre}-{last_key_suf}"`
        // — note it re-emits the same seq). Python then crashes appending a
        // bytes-vs-int mix… actually it stores the *string* id back into the
        // tuple only on this path it returns bytes but `_get_last_key`'s
        // decode crashes first. Live behavior: the connection dies. Our
        // graceful fix: generate the next strictly-greater id (last ms,
        // seq+1 — or a fresh timestamp when the clock advanced).
        match last_id(items) {
            None => fmt_id(time_ms(now), 0),
            Some((lms, lseq)) => {
                let now_ms = time_ms(now);
                if now_ms > lms {
                    fmt_id(now_ms, 0)
                } else {
                    fmt_id(lms, lseq + 1)
                }
            }
        }
    } else if requested_id.contains(&b'-') {
        let (ms_part, seq_part) = split_id(&requested_id)?;
        if seq_part == Bytes::from_static(b"*") {
            // PY `_generate_half_sequence`.
            let prefix: u64 = std::str::from_utf8(&ms_part)
                .ok()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| RedisError::Fatal("bad id prefix".into()))?;
            let mut suffix: u64 = 0;
            if prefix == 0 {
                suffix = 1;
            }
            if let Some((lms, lseq)) = last_id(items) {
                if lms > prefix {
                    return Err(RedisError::XaddTooSmall);
                } else if lms == prefix {
                    suffix = lseq + 1;
                }
            }
            fmt_id(prefix, suffix)
        } else {
            // PY `_not_zero` + `_is_valid`.
            let id = requested_id.clone();
            let (ms, seq) = parse_id(&id)?;
            if ms == 0 && seq == 0 {
                return Err(RedisError::XaddZeroId);
            }
            if let Some((lms, lseq)) = last_id(items) {
                if !((lms == ms && seq > lseq) || ms > lms) {
                    return Err(RedisError::XaddTooSmall);
                }
            }
            id
        }
    } else {
        // No dash at all: PY `msg[2].split(b"-")` → single element →
        // `parts[1]` IndexError → connection dies.
        return Err(RedisError::Fatal("list index out of range".into()));
    };

    // ── Collect field/value pairs (odd count → IndexError in PY) ─────────
    let mut fields = IndexMap::new();
    let mut i = 3;
    while i < msg.len() {
        let f = msg
            .get(i)
            .cloned()
            .ok_or_else(|| RedisError::Fatal("list index out of range".into()))?;
        let v = msg
            .get(i + 1)
            .cloned()
            .ok_or_else(|| RedisError::Fatal("list index out of range".into()))?;
        fields.insert(f, v);
        i += 2;
    }

    items.push(StreamItem {
        id: resolved.clone(),
        fields,
        inserted_at: now,
    });

    // PY returns the *whole stream record* as res_kv for EXEC bookkeeping:
    let entry = store.get(&key).cloned().unwrap();
    Ok((vec![(key, entry)], Out::Bulk(resolved)))
}

fn split_id(id: &Bytes) -> CmdResult<(Bytes, Bytes)> {
    let idx = id
        .iter()
        .position(|b| *b == b'-')
        .ok_or_else(|| RedisError::Fatal("list index out of range".into()))?;
    Ok((id.slice(0..idx), id.slice(idx + 1..)))
}

// ────────────────────────────────────────────────────────────── XRANGE ───

/// `XRANGE key start end` → nested array `[[id, [[f,v],...]], ...]`.
///
/// PY: `app/cmd/xrange.py`. On a missing key Python returned bare `None`,
/// which killed the connection (`xrange_` returns `key, None` — actually it
/// returns `None` alone for the missing-key path, and `resp_kv, resp`
/// unpacking crashed the handler). Live-verified bug; here a missing key
/// yields an empty array (what real Redis does).
pub fn xrange(msg: &[Bytes], store: &Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("XRANGE: missing key".into()))?;
    let items = match store.get(&key) {
        Some(Entry::Stream(v)) if !v.is_empty() => v,
        // Missing key → empty array (BUG FIX; Python killed the connection).
        _ => return Ok((vec![], Out::Array(vec![]))),
    };
    if msg.len() < 4 {
        // PY: msg[2]/msg[3] IndexError → fatal.
        return Err(RedisError::Fatal("list index out of range".into()));
    }

    // Resolve the start bound: `-`/`0-0` → first entry's id.
    let start_bound: Bytes = if msg[2] == Bytes::from_static(b"-") || msg[2] == Bytes::from("0-0") {
        items[0].id.clone()
    } else {
        msg[2].clone()
    };
    // Resolve the end bound: `+` → last entry's id.
    let end_bound: Bytes = if msg[3] == Bytes::from_static(b"+") {
        items[items.len() - 1].id.clone()
    } else {
        msg[3].clone()
    };

    // PY scans by *exact id equality* (i starts at 0 and walks to the first
    // match; j starts at i and walks to the first match). Missing start →
    // empty range (i walks off the end). Missing end → range to the last
    // entry (j walks off the end, but the slice uses j+1 = len … careful:
    // Python slices values[i:j+1], so j==len yields the full tail).
    let mut i = 0;
    while i < items.len() && items[i].id != start_bound {
        i += 1;
    }
    let mut j = i;
    while j < items.len() && items[j].id != end_bound {
        j += 1;
    }
    // PY: for val in values[i:j+1] — j may be == len (missing end id), which
    // naturally means "to the end"; if i == len (missing start id) → empty.
    let upto = if j < items.len() { j + 1 } else { items.len() };
    let from = i.min(upto);

    let mut resp = Vec::new();
    for item in &items[from..upto] {
        let mut row = vec![Out::Bulk(item.id.clone())];
        let mut field_pairs = Vec::new();
        for (f, v) in &item.fields {
            field_pairs.push(Out::Bulk(f.clone()));
            field_pairs.push(Out::Bulk(v.clone()));
        }
        row.push(Out::Array(field_pairs));
        resp.push(Out::Array(row));
    }
    Ok((vec![], Out::Array(resp)))
}

// ─────────────────────────────────────────────────────────────── XREAD ───

/// `XREAD [BLOCK ms] STREAMS key... id...` → per-stream results.
///
/// PY: `app/cmd/xread.py::xread` — returns `Option<Vec<Out>>`-shaped data:
/// `Some(response)` with entries, or `None` → encoded as `*-1` by the
/// handler (with hint "nil" only in the non-blocking path… see handler).
/// `is_blocking` and `blocking_for_new` (`$`) select the filter rules:
///
/// * non-blocking: entries from the requested id **inclusive** (Q3).
/// * blocking without `$`: entries strictly greater than the id, plus
///   inserted-at filtering (`val[2] > now`).
/// * blocking with `$`: entries inserted after the command started.
///
/// We return `None` for "nothing to report" (nil array on the wire).
pub fn xread(
    msg: &[Bytes],
    store: &Store,
    now: f64,
    is_blocking: bool,
) -> CmdResult<Option<Vec<Out>>> {
    // PY: streams = {key: entries} for every existing non-empty stream.
    let mut stream_keys: Vec<Bytes> = Vec::new();
    for (k, v) in store.iter() {
        if let Entry::Stream(items) = v {
            if !items.is_empty() {
                stream_keys.push(k.clone());
            }
        }
    }
    if stream_keys.is_empty() {
        return Ok(None);
    }

    // PY: locate the STREAMS section: keys are elements without '-', ids are
    // the rest. (msg[1] may be "BLOCK <ms>" — the handler strips that, so
    // here msg = [XREAD, STREAMS, k1..., id1...].)
    if msg.len() < 3 || msg[1] != Bytes::from("STREAMS") {
        return Err(RedisError::Fatal("XREAD: expected STREAMS".into()));
    }
    let start_idx = 2;
    let mut time_idx = start_idx;
    let mut blocking_for_new = false;
    while time_idx < msg.len() && !msg[time_idx].contains(&b'-') {
        time_idx += 1;
    }
    if is_blocking && msg.get(time_idx.wrapping_sub(1)) == Some(&Bytes::from_static(b"$")) {
        // PY: BLOCK with `$` as the *last* id slot — all requested ids are
        // `$`. (Only the single-stream case is exercised by the tests; we
        // implement the general rule.)
        blocking_for_new = true;
        time_idx -= 1;
    }
    let requested_streams: Vec<Bytes> = msg[start_idx..time_idx.min(msg.len())].to_vec();
    let requested_times: Vec<Bytes> = if blocking_for_new {
        vec![Bytes::from_static(b"$"); requested_streams.len()]
    } else {
        msg[time_idx.min(msg.len())..].to_vec()
    };

    let mut response: Vec<Out> = Vec::new();
    for (stream_key, req_time) in requested_streams.iter().zip(requested_times.iter()) {
        let items = match store.get(stream_key) {
            Some(Entry::Stream(v)) if !v.is_empty() => v,
            _ => continue,
        };
        // Resolve the start point:
        let start_time: Bytes = if blocking_for_new {
            items[items.len() - 1].id.clone()
        } else if req_time == &Bytes::from_static(b"0-0") || !req_time.contains(&b'-') {
            items[0].id.clone()
        } else {
            req_time.clone()
        };
        // PY: `if _gt(req_time, stream_values[-1][0]): continue` — nothing new.
        if is_blocking && gt_id(&start_time, &items[items.len() - 1].id) {
            continue;
        }
        // Find the index of the requested id (exact match) — PY walks with
        // `_eq` on the ms part only:
        let mut idx = 0;
        while idx < items.len() && !eq_ms(&items[idx].id, &start_time) {
            idx += 1;
        }
        if idx >= items.len() {
            continue;
        }
        let mut resp: Vec<Out> = Vec::new();
        for item in &items[idx..] {
            let mut rvs: Vec<Out> = Vec::new();
            for (f, v) in &item.fields {
                let include = if is_blocking {
                    gt_id(&item.id, &start_time) || item.inserted_at > now
                } else {
                    true
                };
                if include {
                    rvs.push(Out::Bulk(f.clone()));
                    rvs.push(Out::Bulk(v.clone()));
                }
            }
            if !rvs.is_empty() {
                // PY appends per-entry: resp.extend([key, [[id, rvs]]]) — a
                // fresh one-element rows array per entry, so the wire looks
                // like: key *1 [ *2 id *2 fields ]  key *1 [ *2 id *2 fields ]…
                // (verified live: `*1\r\n*4\r\n$s\r\n*1\r\n*2...`).
                resp.push(Out::Bulk(stream_key.clone()));
                resp.push(Out::Array(vec![Out::Array(vec![
                    Out::Bulk(item.id.clone()),
                    Out::Array(rvs),
                ])]));
            }
        }
        if !resp.is_empty() {
            response.push(Out::Array(resp));
        }
    }
    if response.is_empty() {
        Ok(None)
    } else {
        Ok(Some(response))
    }
}

/// `(ms, seq) > (ms, seq)` comparison — PY `_gt`.
fn gt_id(a: &Bytes, b: &Bytes) -> bool {
    let (am, asq) = parse_id(a).unwrap_or((0, 0));
    let (bm, bsq) = parse_id(b).unwrap_or((0, 0));
    am > bm || (am == bm && asq > bsq)
}

/// ms-part equality — PY `_eq` compares only the ms components.
fn eq_ms(a: &Bytes, b: &Bytes) -> bool {
    let (am, _) = parse_id(a).unwrap_or((0, 0));
    let (bm, _) = parse_id(b).unwrap_or((0, 0));
    am == bm
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
    }

    const NOW: f64 = 100.5;

    #[test]
    fn xadd_generates_and_validates_ids() {
        let mut s = Store::new();
        // `*` on empty stream → <now_ms>-0:
        let (_, r) = xadd(&cmd(&["XADD", "k", "*", "f", "v"]), &mut s, NOW).unwrap();
        assert_eq!(r, Out::bulk_str("100500-0"));

        // explicit id > last → accepted:
        let (_, r) = xadd(&cmd(&["XADD", "k", "100501-0", "f", "v"]), &mut s, NOW).unwrap();
        assert_eq!(r, Out::bulk_str("100501-0"));

        // equal-or-smaller → exact error:
        let e = xadd(&cmd(&["XADD", "k", "100501-0", "f", "v"]), &mut s, NOW).unwrap_err();
        assert_eq!(e, RedisError::XaddTooSmall);
        let e = xadd(&cmd(&["XADD", "k", "0-0", "f", "v"]), &mut s, NOW).unwrap_err();
        assert_eq!(e, RedisError::XaddZeroId);

        // half-sequence `ms-*` → last seq + 1:
        let (_, r) = xadd(&cmd(&["XADD", "k", "100501-*", "f", "v"]), &mut s, NOW).unwrap();
        assert_eq!(r, Out::bulk_str("100501-1"));
    }

    #[test]
    fn xadd_star_on_nonempty_stream_generates_next_id() {
        // Live bug: Python crashed here (bytes/int mix). We generate the
        // next strictly-greater id.
        let mut s = Store::new();
        xadd(&cmd(&["XADD", "k", "5-1", "f", "v"]), &mut s, NOW).unwrap();
        // clock far ahead of 5 (NOW=100.5 → 100500 ms) → fresh timestamp:
        let (_, r) = xadd(&cmd(&["XADD", "k", "*", "f", "v"]), &mut s, NOW).unwrap();
        assert_eq!(r, Out::bulk_str("100500-0"));
        // and with the clock "behind" the last id, seq bumps instead:
        let (_, r) = xadd(&cmd(&["XADD", "k", "*", "f", "v"]), &mut s, NOW).unwrap();
        assert_eq!(r, Out::bulk_str("100500-1"));
    }

    #[test]
    fn xrange_inclusive_bounds() {
        let mut s = Store::new();
        xadd(&cmd(&["XADD", "m", "1-1", "a", "1", "b", "2"]), &mut s, NOW).unwrap();
        xadd(&cmd(&["XADD", "m", "2-0", "a", "9"]), &mut s, NOW).unwrap();

        let (_, r) = xrange(&cmd(&["XRANGE", "m", "1-1", "1-1"]), &s).unwrap();
        if let Out::Array(rows) = r {
            assert_eq!(rows.len(), 1);
        } else {
            panic!()
        }
        let (_, r) = xrange(&cmd(&["XRANGE", "m", "2-0", "+"]), &s).unwrap();
        if let Out::Array(rows) = r {
            assert_eq!(rows.len(), 1);
        } else {
            panic!()
        }
        let (_, r) = xrange(&cmd(&["XRANGE", "m", "-", "+"]), &s).unwrap();
        if let Out::Array(rows) = r {
            assert_eq!(rows.len(), 2);
        } else {
            panic!()
        }
        // Missing key → empty array (bug fix; Python died):
        let (_, r) = xrange(&cmd(&["XRANGE", "nope", "-", "+"]), &s).unwrap();
        assert_eq!(r, Out::Array(vec![]));
    }

    #[test]
    fn xread_inclusive_of_requested_id() {
        // Q3: entries at the requested id ARE included.
        let mut s = Store::new();
        xadd(&cmd(&["XADD", "st", "1-1", "f", "v1"]), &mut s, NOW).unwrap();
        xadd(&cmd(&["XADD", "st", "1-2", "f", "v2"]), &mut s, NOW).unwrap();

        let r = xread(&cmd(&["XREAD", "STREAMS", "st", "1-1"]), &s, NOW, false).unwrap();
        let rows = r.expect("must have results");
        if let Out::Array(resp) = &rows[0] {
            // PY shape (verified live): key, *1[[id, fields]], key, *1[[id, fields]]
            // i.e. flat pairs where each "rows" wraps exactly ONE entry.
            assert_eq!(resp.len(), 4);
            assert_eq!(resp[0], Out::bulk_str("st"));
            // rows for the first entry: *1 [ *2 [ 1-1, *2 [f, v1] ] ]
            match &resp[1] {
                Out::Array(inner) => {
                    assert_eq!(inner.len(), 1);
                    match &inner[0] {
                        Out::Array(pair) => {
                            assert_eq!(pair[0], Out::bulk_str("1-1"));
                        }
                        other => panic!("expected id/fields pair, got {other:?}"),
                    }
                }
                other => panic!("expected rows array, got {other:?}"),
            }
        } else {
            panic!()
        }
        // Beyond the last id → nil array:
        let r = xread(&cmd(&["XREAD", "STREAMS", "st", "9-9"]), &s, NOW, false).unwrap();
        assert!(r.is_none());
    }
}