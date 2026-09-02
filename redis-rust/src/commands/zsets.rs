//! Sorted-set commands: `ZADD`, `ZRANK`, `ZRANGE`, `ZCARD`, `ZSCORE`, `ZREM`.
//!
//! Port of `app/cmd/sorted_sets.py`.
//!
//! ## Storage & ordering model (Q20)
//!
//! ```text
//! Entry::ZSet(ZSetData {
//!     members:     HashSet<Bytes>,       // membership in O(1)
//!     scored:      Vec<Scored>,          // (score_bytes, member) pairs
//!     is_sorted:   bool,                // PY `_sorted` lazy-sort flag
//! })
//! ```
//!
//! Ordering is by **(float(score), member bytes)** — ties break by member
//! name, verified live: `{("1","b"), ("1","a")}` sorts to `[a, b]`. The
//! `is_sorted` flag is a Python implementation detail (sort-on-demand);
//! we reproduce the *ordering* but may sort eagerly — the wire behavior is
//! identical.
//!
//! ## Response cheat-sheet (verified live)
//!
//! ```text
//! ZADD k 10 a        → :1 (new) | :0 (score update)
//! ZRANGE k 0 -1     → bulk array of members, sorted
//! ZRANK k a         → :rank | $-1 (missing member/key)
//! ZSCORE k a         → $score (raw bytes as stored) | $-1
//! ZCARD k           → :count
//! ZREM k a          → :1 | :0
//! TYPE k            → +sorted_sets      (Q6 — NOT "zset"!)
//! ```

use bytes::Bytes;

use crate::error::{CmdResult, RedisError};
use crate::resp::Out;
use crate::store::records::sorted_set_record;
use crate::store::{Entry, Scored, Store, ZSetData};

use super::strings::Touched;

/// Sort-in-place by `(float(score), member)` if the cache is stale.
/// PY: `_sorted_members` — sorts `zset[_value]` and sets `_sorted = True`.
fn ensure_sorted(data: &mut ZSetData) {
    if !data.is_sorted {
        data.scored.sort_by(|a, b| {
            let sa = score_f64(&a.score);
            let sb = score_f64(&b.score);
            sa.partial_cmp(&sb)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.member.cmp(&b.member))
        });
        data.is_sorted = true;
    }
}

fn score_f64(b: &Bytes) -> f64 {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0.0)
}

fn zset_of<'a>(store: &'a Store, key: &Bytes) -> Option<&'a ZSetData> {
    match store.get(key) {
        Some(Entry::ZSet(d)) => Some(d),
        Some(Entry::Geo(d)) => Some(d), // geo uses the same shape (see geo.rs)
        _ => None,
    }
}

// ─────────────────────────────────────────────────────────────── ZADD ────

/// `ZADD key score member` → `:1` (new) or `:0` (updated existing score).
///
/// PY: `app/cmd/sorted_sets.py::zadd` — single pair only. Score stays raw
/// bytes. New members append to `scored`; existing members get their score
/// tuple replaced in place. Either way `is_sorted` resets to false.
pub fn zadd(msg: &[Bytes], store: &mut Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZADD: missing key".into()))?;
    let score = msg
        .get(2)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZADD: missing score".into()))?;
    let member = msg
        .get(3)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZADD: missing member".into()))?;

    if !matches!(store.get(&key), Some(Entry::ZSet(_)) | Some(Entry::Geo(_))) {
        store.insert(key.clone(), sorted_set_record());
    }
    let data = match store.get_mut(&key) {
        Some(Entry::ZSet(d)) => d,
        Some(Entry::Geo(d)) => d,
        _ => return Err(RedisError::Fatal("ZADD on non-zset key".into())),
    };

    let mut new_keys = 0i64;
    if !data.members.contains(&member) {
        data.members.insert(member.clone());
        data.scored.push(Scored { score, member });
        new_keys += 1;
    } else {
        // Replace the existing (score, member) tuple in place.
        for existing in data.scored.iter_mut() {
            if existing.member == member {
                existing.score = score;
                break;
            }
        }
    }
    data.is_sorted = false;

    let entry = store.get(&key).cloned().unwrap();
    Ok((vec![(key, entry)], Out::Int(new_keys)))
}

// ────────────────────────────────────────────────────────────── ZRANK ────

/// `ZRANK key member` → `:rank` (0-based, post-sort) or `$-1`.
///
/// PY: walks `sorted_members` looking for the member. The response uses the
/// table hint `nil` — but that hint applies to the *list* form; for the
/// integer result the encoder writes `:rank`, and for None it writes `$-1`.
pub fn zrank(msg: &[Bytes], store: &Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZRANK: missing key".into()))?;
    let member = msg
        .get(2)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZRANK: missing member".into()))?;
    let mut data = match store.get(&key) {
        Some(Entry::ZSet(d)) => d.clone(),
        Some(Entry::Geo(d)) => d.clone(),
        _ => return Ok((vec![], Out::Nil)),
    };
    if !data.members.contains(&member) {
        return Ok((vec![], Out::Nil));
    }
    ensure_sorted(&mut data);
    let rank = data
        .scored
        .iter()
        .position(|s| s.member == member)
        .map(|r| Out::Int(r as i64))
        .unwrap_or(Out::Nil);
    Ok((vec![], rank))
}

// ────────────────────────────────────────────────────────────── ZRANGE ───

/// `ZRANGE key start end` → bulk array of members, sorted.
///
/// PY: normalizes negative ranks against member_count; **end is clamped to
/// member_count** (not count-1!) and the filter is `start <= index <= end`,
/// so `ZRANGE k 0 -1` always includes everything and `0 99` includes all.
pub fn zrange(msg: &[Bytes], store: &Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZRANGE: missing key".into()))?;
    let start: i64 = parse_i64(
        msg.get(2)
            .ok_or_else(|| RedisError::Fatal("ZRANGE: missing start".into()))?,
    )?;
    let end: i64 = parse_i64(
        msg.get(3)
            .ok_or_else(|| RedisError::Fatal("ZRANGE: missing end".into()))?,
    )?;

    let mut data = match store.get(&key) {
        Some(Entry::ZSet(d)) => d.clone(),
        Some(Entry::Geo(d)) => d.clone(),
        // PY returns [] for a missing key (`resp = []` after `None`).
        _ => return Ok((vec![], Out::Array(vec![]))),
    };
    ensure_sorted(&mut data);
    let count = data.scored.len() as i64;
    let start_rank = normalize_rank(start, count);
    let mut end_rank = normalize_rank(end, count);
    if end_rank > count {
        end_rank = count;
    }
    let members: Vec<Out> = data
        .scored
        .iter()
        .enumerate()
        .filter(|(i, _)| {
            let i = *i as i64;
            start_rank <= i && i <= end_rank
        })
        .map(|(_, s)| Out::Bulk(s.member.clone()))
        .collect();
    Ok((vec![], Out::Array(members)))
}

/// PY `_normalize_rank`: `rank + member_count if rank < 0 else rank`.
fn normalize_rank(rank: i64, member_count: i64) -> i64 {
    if rank < 0 {
        rank + member_count
    } else {
        rank
    }
}

// ─────────────────────────────────────────────────────────────── ZCARD ───

/// `ZCARD key` → `:count` (missing → 0).
pub fn zcard(msg: &[Bytes], store: &Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZCARD: missing key".into()))?;
    let count = match zset_of(store, &key) {
        Some(d) => d.members.len() as i64,
        None => 0,
    };
    Ok((vec![], Out::Int(count)))
}

// ─────────────────────────────────────────────────────────────── ZSCORE ──

/// `ZSCORE key member` → `$score` (raw stored bytes!) or `$-1`.
pub fn zscore(msg: &[Bytes], store: &Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZSCORE: missing key".into()))?;
    let member = msg
        .get(2)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZSCORE: missing member".into()))?;
    let score = zset_of(store, &key)
        .and_then(|d| {
            d.scored
                .iter()
                .find(|s| s.member == member)
                .map(|s| s.score.clone())
        })
        .map(Out::Bulk)
        .unwrap_or(Out::Nil);
    Ok((vec![], score))
}

// ──────────────────────────────────────────────────────────────── ZREM ───

/// `ZREM key member` → `:1` removed / `:0` absent.
///
/// PY: removes from the set, finds the rank, pops the scored list at that
/// rank (i.e. remove from the *sorted* list), resets `is_sorted`.
pub fn zrem(msg: &[Bytes], store: &mut Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZREM: missing key".into()))?;
    let member = msg
        .get(2)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("ZREM: missing member".into()))?;
    let data = match store.get_mut(&key) {
        Some(Entry::ZSet(d)) => d,
        Some(Entry::Geo(d)) => d,
        _ => return Ok((vec![], Out::Int(0))),
    };
    if !data.members.contains(&member) {
        return Ok((vec![], Out::Int(0)));
    }
    data.members.remove(&member);
    ensure_sorted(data);
    // Remove from the sorted list by member equality:
    if let Some(pos) = data.scored.iter().position(|s| s.member == member) {
        data.scored.remove(pos);
    }
    data.is_sorted = false;
    let entry = store.get(&key).cloned().unwrap();
    Ok((vec![(key, entry)], Out::Int(1)))
}

fn parse_i64(b: &Bytes) -> CmdResult<i64> {
    std::str::from_utf8(b)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| RedisError::Fatal("not an integer".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd(parts: &[&str]) -> Vec<Bytes> {
        parts.iter().map(|p| Bytes::copy_from_slice(p.as_bytes())).collect()
    }

    /// Port of tests/test_sorted_sets.py (all three cases).
    #[test]
    fn zrange_orders_by_numeric_score_then_member() {
        let mut s = Store::new();
        zadd(&cmd(&["ZADD", "orange", "63.29317273693866", "apple"]), &mut s).unwrap();
        zadd(&cmd(&["ZADD", "orange", "7.876344868227571", "banana"]), &mut s).unwrap();
        zadd(&cmd(&["ZADD", "orange", "98.81487979685309", "grape"]), &mut s).unwrap();
        zadd(&cmd(&["ZADD", "orange", "98.81487979685309", "mango"]), &mut s).unwrap();

        let (_, r) = zrange(&cmd(&["ZRANGE", "orange", "0", "1"]), &s).unwrap();
        assert_eq!(
            r,
            Out::Array(vec![Out::bulk_str("banana"), Out::bulk_str("apple")])
        );

        // Tie-break by member name:
        let mut s2 = Store::new();
        zadd(&cmd(&["ZADD", "letters", "1", "b"]), &mut s2).unwrap();
        zadd(&cmd(&["ZADD", "letters", "1", "a"]), &mut s2).unwrap();
        let (_, r) = zrange(&cmd(&["ZRANGE", "letters", "0", "-1"]), &s2).unwrap();
        assert_eq!(r, Out::Array(vec![Out::bulk_str("a"), Out::bulk_str("b")]));

        // ZRANK uses the same ordering:
        let mut s3 = Store::new();
        zadd(&cmd(&["ZADD", "scores", "10", "later"]), &mut s3).unwrap();
        zadd(&cmd(&["ZADD", "scores", "2", "first"]), &mut s3).unwrap();
        let (_, r) = zrank(&cmd(&["ZRANK", "scores", "later"]), &s3).unwrap();
        assert_eq!(r, Out::Int(1));
    }

    #[test]
    fn add_update_remove_and_card() {
        let mut s = Store::new();
        assert_eq!(zadd(&cmd(&["ZADD", "z", "10", "a"]), &mut s).unwrap().1, Out::Int(1));
        // Update → 0:
        assert_eq!(zadd(&cmd(&["ZADD", "z", "5", "a"]), &mut s).unwrap().1, Out::Int(0));
        // Score is the raw stored bytes:
        assert_eq!(zscore(&cmd(&["ZSCORE", "z", "a"]), &s).unwrap().1, Out::bulk_str("5"));
        assert_eq!(zcard(&cmd(&["ZCARD", "z"]), &s).unwrap().1, Out::Int(1));
        // Missing member/key:
        assert_eq!(zscore(&cmd(&["ZSCORE", "z", "nope"]), &s).unwrap().1, Out::Nil);
        assert_eq!(zrank(&cmd(&["ZRANK", "missing", "x"]), &s).unwrap().1, Out::Nil);
        assert_eq!(zcard(&cmd(&["ZCARD", "missing"]), &s).unwrap().1, Out::Int(0));
        // Remove:
        assert_eq!(zrem(&cmd(&["ZREM", "z", "a"]), &mut s).unwrap().1, Out::Int(1));
        assert_eq!(zrem(&cmd(&["ZREM", "z", "a"]), &mut s).unwrap().1, Out::Int(0));
    }
}