//! # Store: the in-memory database and its value types.
//!
//! Port of `app/store.py` (+ the parts of `app/cmd/*.py` that manipulate raw
//! records).
//!
//! ## Educational background
//!
//! The Python server stores everything in one plain `dict` (`kv`) whose values
//! are *shaped dicts* with magic string keys:
//!
//! ```python
//! {"_kind": "string", "value": b"284", "ttl": -1, "_ex": None}   # scalar
//! {"_kind": "stream", "value": [(id, {field: value}, now), ...]}    # stream
//! {"_kind": "sorted_sets", "value": {members}, "_value": [(score, member)], "_sorted": False}
//! [b"a", b"b", b"c"]                                                  # list (legacy raw shape!)
//! ```
//!
//! Rust replaces that with a typed [`Entry`] enum. Every command documents
//! which Python record shape it reads/writes, and the persistence layer
//! (RDB/AOF) converts between the two worlds.
//!
//! ## Expiry semantics (Q8)
//!
//! Scalar entries carry a `ttl` that is compared against the command's `now`
//! (epoch seconds). `NO_EXPIRY` (-1) means no expiry. **Expired keys are never
//! deleted** — `GET` just reports them missing (lazy expiry, Python quirk
//! preserved). Note the Python code stores *absolute* expiry timestamps
//! (`now + timeout`), despite the field being named `ttl`.

pub mod records;

use bytes::Bytes;
use indexmap::IndexMap;

/// The main database. A plain map guarded externally by [`crate::state::Shared`]
/// and per-key locks (see `state/locks.rs`).
///
/// PY: `kv: dict[bytes, entry]`. We use `IndexMap` because Python dicts are
/// insertion-ordered and `KEYS` returns keys in insertion order — parity
/// requires ordered iteration.
pub type Store = IndexMap<Bytes, Entry>;

/// One stream entry: `(id, fields, inserted_at_epoch_seconds)`.
///
/// PY: `(b"1-1", {b"f": b"v"}, 1.0)` tuples inside `entry["value"]`.
/// Fields use an ordered map for byte-parity of XREAD/XRANGE output.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamItem {
    pub id: Bytes,
    pub fields: IndexMap<Bytes, Bytes>,
    pub inserted_at: f64,
}

/// A sorted-set / geo member with its score.
///
/// PY: `(score_bytes, member_bytes)` tuples inside `entry["_value"]`.
/// **The score is kept as raw bytes** — ZSCORE returns it verbatim, and the
/// sort is by `(f64::parse(score), member)` (Q20).
#[derive(Debug, Clone, PartialEq)]
pub struct Scored {
    pub score: Bytes,
    pub member: Bytes,
}

/// Sorted-set (and geo) record — PY shape:
/// `{"_kind": "sorted_sets"|"geo", "value": set, "_value": [(score, member)], "_sorted": bool}`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ZSetData {
    pub members: std::collections::HashSet<Bytes>,
    pub scored: Vec<Scored>,
    /// PY `_sorted` flag: the `scored` list may be out of order until some
    /// command needs ordering; mutating commands reset it to `false`.
    pub is_sorted: bool,
}

/// A stored value. The variants mirror the Python `_kind` values exactly
/// (which is why the kind names look odd — see [`Entry::type_name`], Q6).
#[derive(Debug, Clone, PartialEq)]
pub enum Entry {
    /// PY: `{"_kind": "string"|"number"|"float", "value": bytes, "ttl": f64, "_ex": Option}`.
    Scalar {
        kind: records::ScalarKind,
        value: Bytes,
        /// Absolute expiry epoch-seconds; `NO_EXPIRY` (-1.0) = live forever.
        ttl: f64,
        /// `b"EX"` (seconds) or `b"PX"` (ms) — preserved for parity; only SET
        /// and the RDB loader ever set it.
        expiry_unit: Option<Bytes>,
    },
    /// PY: raw list (no dict wrapper!) — L* commands operate on these.
    List(Vec<Bytes>),
    /// PY: `{"_kind": "stream", "value": [...]}`.
    Stream(Vec<StreamItem>),
    /// PY: `{"_kind": "sorted_sets", ...}`.
    ZSet(ZSetData),
    /// PY: `{"_kind": "geo", ...}` — same shape as ZSet.
    Geo(ZSetData),
}

impl Entry {
    /// The string `TYPE` reports.
    ///
    /// Q6 quirk: sorted sets report `sorted_sets`, **not** Redis's `zset`.
    /// Python stores `"number"`/`"float"` in `_kind` for INCR'd or
    /// RDB-loaded-integer values; scalars report their stored subkind.
    pub fn type_name(&self) -> &'static str {
        match self {
            Entry::Scalar { kind, .. } => kind.as_str(),
            Entry::List(_) => "list",
            Entry::Stream(_) => "stream",
            Entry::ZSet(_) => "sorted_sets",
            Entry::Geo(_) => "geo",
        }
    }

    /// True when the scalar's expiry has passed relative to `now` (Q8).
    /// Non-scalars never expire. Valid at the exact expiry instant too
    /// (Python checks `ttl >= now`).
    pub fn is_expired(&self, now: f64) -> bool {
        match self {
            Entry::Scalar { ttl, .. } => {
                *ttl != crate::constants::NO_EXPIRY && *ttl < now
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::NO_EXPIRY;

    fn scalar(ttl: f64) -> Entry {
        Entry::Scalar {
            kind: records::ScalarKind::String,
            value: Bytes::from("v"),
            ttl,
            expiry_unit: None,
        }
    }

    #[test]
    fn scalar_expiry() {
        assert!(!scalar(NO_EXPIRY).is_expired(1e12));
        assert!(!scalar(100.0).is_expired(99.0));
        assert!(scalar(100.0).is_expired(101.0));
        // Python: `ttl >= now` → still valid AT the expiry instant.
        assert!(!scalar(100.0).is_expired(100.0));
    }

    #[test]
    fn kind_names_match_python() {
        assert_eq!(Entry::List(vec![]).type_name(), "list");
        assert_eq!(Entry::ZSet(ZSetData::default()).type_name(), "sorted_sets");
        assert_eq!(Entry::Geo(ZSetData::default()).type_name(), "geo");
        assert_eq!(Entry::Stream(vec![]).type_name(), "stream");
        assert_eq!(
            Entry::Scalar {
                kind: records::ScalarKind::Number,
                value: Bytes::from("1"),
                ttl: NO_EXPIRY,
                expiry_unit: None
            }
            .type_name(),
            "number"
        );
    }
}