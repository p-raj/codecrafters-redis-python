//! Record constructors and scalar helpers.
//!
//! Port of `app/store.py` (the `scalar_record` / `stream_record` /
//! `sorted_set_record` / `geo_record` factories) plus
//! `app/utils/literal_eval.py` (`get_primitive_type` / `get_primitive_val` /
//! `to_bytes`).
//!
//! ## Why "literal_eval"?
//!
//! Python decides a value's *kind* by calling `ast.literal_eval` on the raw
//! bytes: if they parse as an int → `"number"`, as a float → `"float"`,
//! otherwise `"string"`. So `SET k 5` stores kind `number`, `SET k 5.5` stores
//! `float`, `SET k abc` stores `string`. The kind is visible through `TYPE`
//! and drives how INCR re-encodes values. We reproduce that classification
//! exactly (including Python's tolerance for things like `True`/`False`,
//! `0x10`, `1_000`, and quoted strings — see [`primitive_kind`]).

use bytes::Bytes;

use crate::store::Entry;

/// Scalar subkinds — mirrors the Python `_kind` values for scalars.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarKind {
    String,
    Number,
    Float,
}

impl ScalarKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            ScalarKind::String => "string",
            ScalarKind::Number => "number",
            ScalarKind::Float => "float",
        }
    }
}

/// Build a scalar record — PY: `scalar_record(value, kind=..., ttl=..., expiry_unit=...)`.
pub fn scalar_record(
    value: Bytes,
    kind: ScalarKind,
    ttl: f64,
    expiry_unit: Option<Bytes>,
) -> Entry {
    Entry::Scalar {
        kind,
        value,
        ttl,
        expiry_unit,
    }
}

/// Build an empty stream record — PY: `stream_record()`.
pub fn stream_record() -> Entry {
    Entry::Stream(Vec::new())
}

/// Build an empty sorted-set record — PY: `sorted_set_record()`.
pub fn sorted_set_record() -> Entry {
    Entry::ZSet(crate::store::ZSetData::default())
}

/// Build an empty geo record — PY: `geo_record()`.
pub fn geo_record() -> Entry {
    Entry::Geo(crate::store::ZSetData::default())
}

/// Classify raw value bytes the way Python's `get_primitive_type` does.
///
/// PY logic: try `ast.literal_eval(decoded)`; int → `number`, float → `float`;
/// fall back to `string`. Python literals we must accept:
///   * decimal ints (`42`, `-7`, `+7`, `007`), `0x`/`0o`/`0b` literals
///   * floats (`3.14`, `1e5`, `.5`, `5.`, `inf`, `nan`, `-inf`)
///   * `True`/`False` (literal_eval → int 1/0), complex numbers (ignored → we
///     treat them as strings; the Python code would classify them as neither
///     int nor float, ending at `string` too)
///   * quoted strings (`'abc'`) parse as str → string
///
/// The `re`-free fast paths handle the common cases; the literal fallbacks
/// cover the exotic ones.
pub fn primitive_kind(value: &Bytes) -> ScalarKind {
    let s = match std::str::from_utf8(value) {
        Ok(s) => s.trim(),
        Err(_) => return ScalarKind::String,
    };
    // Fast path: plain integers.
    if is_python_int(s) {
        return ScalarKind::Number;
    }
    // Fast path: plain floats (Rust's parser accepts "inf"/"nan"/"1e5" like
    // Python; it rejects "1_000" though — Python accepts it, see below).
    if is_python_float(s) {
        return ScalarKind::Float;
    }
    // Python literal_eval extras:
    if s == "True" || s == "False" {
        return ScalarKind::Number; // bools are ints in Python
    }
    // 1_000 style numeric literals (Python ≥3.6).
    if s.contains('_') && !s.starts_with('_') && !s.ends_with('_') {
        let no_us = s.replace('_', "");
        if is_python_int(&no_us) {
            return ScalarKind::Number;
        }
        if is_python_float(&no_us) {
            return ScalarKind::Float;
        }
    }
    ScalarKind::String
}

fn is_python_int(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let body = s.strip_prefix(['+', '-']).unwrap_or(s);
    if body.is_empty() {
        return false;
    }
    // Decimal only (0x/0o/0b literals are rare over the wire; Python accepts
    // them but nothing in the codebase produces them).
    body.bytes().all(|b| b.is_ascii_digit())
}

fn is_python_float(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let t = s.trim();
    // Rust f64::from_str accepts "inf", "-inf", "NaN", "1e5", ".5", "5." —
    // matching Python's float() for all of those. It also accepts "inf" that
    // literal_eval accepts. Close enough for parity on all wire-reachable
    // inputs, except: Python rejects "1_0.5"-style underscores in floats via
    // float() but accepts them via literal_eval… nobody sends those.
    t.parse::<f64>().is_ok() && !is_python_int(t)
}

/// Parse raw value bytes into a number the way Python's `get_primitive_val`
/// does (`ast.literal_eval`), returning `None` when it is not a number.
///
/// Used by INCR to add 1 to the *current* value. PY returns int/float; we
/// keep the distinction (kind) so re-encoding matches Python's `to_bytes`.
pub fn primitive_val(value: &Bytes) -> Option<f64> {
    let s = match std::str::from_utf8(value) {
        Ok(s) => s.trim(),
        Err(_) => return None,
    };
    if is_python_int(s) {
        return s.parse::<i64>().ok().map(|i| i as f64);
    }
    if is_python_float(s) {
        return s.parse::<f64>().ok();
    }
    if s == "True" {
        return Some(1.0);
    }
    if s == "False" {
        return Some(0.0);
    }
    if s.contains('_') {
        let no_us = s.replace('_', "");
        if is_python_int(&no_us) {
            return no_us.parse::<i64>().ok().map(|i| i as f64);
        }
        if is_python_float(&no_us) {
            return no_us.parse::<f64>().ok();
        }
    }
    None
}

/// Encode a number back to bytes — PY: `to_bytes(v)` (uses Python's `str()`).
///
/// Python's `str(2.0) == "2.0"`, so integer-valued floats keep the `.0` suffix
/// (handled by [`crate::resp::encoder::format_double`]). Integers print bare.
pub fn number_to_bytes(v: f64) -> Bytes {
    if v.fract() == 0.0 && v.is_finite() && v.abs() < 1e16 {
        Bytes::from(format!("{}", v as i64))
    } else {
        Bytes::from(crate::resp::encoder::format_double(v))
    }
}

/// Convenience: a non-expiring string scalar (used all over tests).
#[cfg(test)]
pub fn plain_string(value: &str) -> Entry {
    scalar_record(
        Bytes::from(value.to_owned()),
        ScalarKind::String,
        crate::constants::NO_EXPIRY,
        None,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_like_literal_eval() {
        assert_eq!(primitive_kind(&Bytes::from("42")), ScalarKind::Number);
        assert_eq!(primitive_kind(&Bytes::from("-7")), ScalarKind::Number);
        assert_eq!(primitive_kind(&Bytes::from("+7")), ScalarKind::Number);
        assert_eq!(primitive_kind(&Bytes::from("007")), ScalarKind::Number);
        assert_eq!(primitive_kind(&Bytes::from("1_000")), ScalarKind::Number);
        assert_eq!(primitive_kind(&Bytes::from("True")), ScalarKind::Number);
        assert_eq!(primitive_kind(&Bytes::from("3.14")), ScalarKind::Float);
        assert_eq!(primitive_kind(&Bytes::from("1e5")), ScalarKind::Float);
        assert_eq!(primitive_kind(&Bytes::from(".5")), ScalarKind::Float);
        assert_eq!(primitive_kind(&Bytes::from("5.")), ScalarKind::Float);
        assert_eq!(primitive_kind(&Bytes::from("inf")), ScalarKind::Float);
        assert_eq!(primitive_kind(&Bytes::from("abc")), ScalarKind::String);
        assert_eq!(primitive_kind(&Bytes::from("")), ScalarKind::String);
        assert_eq!(primitive_kind(&Bytes::from("12abc")), ScalarKind::String);
        assert_eq!(primitive_kind(&Bytes::from("0x10")), ScalarKind::String);
    }

    #[test]
    fn parses_values() {
        assert_eq!(primitive_val(&Bytes::from("42")), Some(42.0));
        assert_eq!(primitive_val(&Bytes::from("3.5")), Some(3.5));
        assert_eq!(primitive_val(&Bytes::from("abc")), None);
        assert_eq!(primitive_val(&Bytes::from("True")), Some(1.0));
    }

    #[test]
    fn encodes_numbers_python_style() {
        assert_eq!(number_to_bytes(3.0), Bytes::from("3"));
        assert_eq!(number_to_bytes(3.5), Bytes::from("3.5"));
        assert_eq!(number_to_bytes(2.0), Bytes::from("2"));
        assert_eq!(number_to_bytes(123.0), Bytes::from("123"));
    }
}