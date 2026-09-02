//! RESP encoder.
//!
//! Port of `app/resp.py::RespEncoder`.
//!
//! ## The Python "hint" system (reproduced exactly)
//!
//! Python's encoder is untyped — it inspects runtime types and takes optional
//! `hint` / `multi_hints` flags that steer encoding. The hint values that
//! actually occur in the codebase:
//!
//! | payload | hint | bytes |
//! |---|---|---|
//! | `"OK"` | `"simple"` | `+OK\r\n` |
//! | bytes | (none) | `$3\r\n284\r\n` |
//! | int | (none) | `:3\r\n` |
//! | float `2.5` | (none) | `,2.5\r\n` (RESP3 double) |
//! | float | `"bulk"` | `$3\r\n2.5\r\n` |
//! | list | `"nil"` | `*-1\r\n` (nil array) |
//! | list of `(value, hint)` | `multi_hints=True` | array with per-item hints |
//! | None | (none) | `$-1\r\n` |
//!
//! These hints are load-bearing: e.g. `GET` must return `$-1` for missing keys
//! but `ZRANK` must return `$-1` for a missing member (`hint="nil"` in the
//! command table is for the *empty list* case, `*-1`). The Rust [`Out`] type
//! makes the hint choice explicit in the type system instead of string flags.

use bytes::{Bytes, BytesMut};

/// The encoding "hint" for a single value (see module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Hint {
    /// Default encoding for the payload's type.
    None,
    /// str/bytes → `+...\r\n` instead of a bulk string (PY hint `"simple"`).
    Simple,
    /// float → `$...\r\n` bulk string instead of a RESP3 double (PY `"bulk"`).
    Bulk,
    /// list → `*-1\r\n` nil array instead of an empty array (PY `"nil"`).
    Nil,
}

/// A fully-resolved output value. Handlers build `Out` values; the encoder
/// turns them into wire bytes.
#[derive(Debug, Clone, PartialEq)]
pub enum Out {
    /// `+data\r\n`
    Simple(Bytes),
    /// `$len\r\ndata\r\n`
    Bulk(Bytes),
    /// `$-1\r\n`
    Nil,
    /// `:42\r\n`
    Int(i64),
    /// `,2.5\r\n` (RESP3 double) — how Python encodes bare floats.
    Double(f64),
    /// `-message\r\n`
    Err(Bytes),
    /// `*-1\r\n` — nil array (distinct from an empty array `*0\r\n`).
    NilArray,
    /// `*N\r\n` + items.
    Array(Vec<Out>),
    /// `*N\r\n` + items, each carrying its own hint
    /// (PY: `multi_hints=True` — used by EXEC, GEOPOS).
    ArrayHints(Vec<(Out, Hint)>),
}

impl Out {
    // Convenience constructors mirroring Python's call sites.

    pub fn simple(s: &str) -> Out {
        Out::Simple(Bytes::from(s.to_owned()))
    }

    pub fn bulk(b: impl Into<Bytes>) -> Out {
        Out::Bulk(b.into())
    }

    pub fn bulk_str(s: &str) -> Out {
        Out::Bulk(Bytes::from(s.to_owned()))
    }

    /// `Out::Bulk` but with a "simple" hint — i.e. `+OK\r\n`.
    pub fn ok() -> Out {
        Out::Simple(Bytes::from("OK"))
    }

    pub fn err(s: &str) -> Out {
        Out::Err(Bytes::from(s.to_owned()))
    }

    pub fn from_redis_error(e: &crate::error::RedisError) -> Out {
        Out::Err(Bytes::from(e.message()))
    }

    /// Bulk-string form of an integer (`:5\r\n` as `:`, but e.g. INCR returns
    /// `:N` via `Out::Int` — see commands/strings.rs for when each is used).
    pub fn bulk_int(i: i64) -> Out {
        Out::Bulk(Bytes::from(i.to_string()))
    }
}

/// Encode one value (no hint) — mirrors `RespEncoder().encode(payload)`.
pub fn encode(out: &Out) -> Bytes {
    encode_with_hint(out, Hint::None)
}

/// Encode one value with an explicit hint — mirrors
/// `encode(payload, hint=...)`.
pub fn encode_with_hint(out: &Out, hint: Hint) -> Bytes {
    let mut buf = BytesMut::new();
    write_value(&mut buf, out, hint);
    buf.freeze()
}

fn write_value(buf: &mut BytesMut, out: &Out, hint: Hint) {
    match out {
        Out::Simple(b) => {
            // Python: hint == "simple" for bytes → `+...`; but a caller can
            // also pass Out::Simple directly (we always emit `+` here).
            buf.extend_from_slice(b"+");
            buf.extend_from_slice(b);
            buf.extend_from_slice(b"\r\n");
        }
        Out::Bulk(b) => match hint {
            Hint::Simple => {
                buf.extend_from_slice(b"+");
                buf.extend_from_slice(b);
                buf.extend_from_slice(b"\r\n");
            }
            _ => {
                buf.extend_from_slice(format!("${}\r\n", b.len()).as_bytes());
                buf.extend_from_slice(b);
                buf.extend_from_slice(b"\r\n");
            }
        },
        Out::Nil => buf.extend_from_slice(b"$-1\r\n"),
        Out::Int(i) => buf.extend_from_slice(format!(":{}\r\n", i).as_bytes()),
        Out::Double(d) => {
            if hint == Hint::Bulk {
                let s = format_double(*d);
                buf.extend_from_slice(format!("${}\r\n{}\r\n", s.len(), s).as_bytes());
            } else {
                // PY: `",%s\r\n" % data` — Python float repr.
                buf.extend_from_slice(format!(",{}\r\n", format_double(*d)).as_bytes());
            }
        }
        Out::Err(b) => {
            buf.extend_from_slice(b"-");
            buf.extend_from_slice(b);
            buf.extend_from_slice(b"\r\n");
        }
        Out::NilArray => buf.extend_from_slice(b"*-1\r\n"),
        Out::Array(items) => {
            if hint == Hint::Nil {
                // PY: `encode(list, hint="nil")` → `*-1` regardless of content.
                buf.extend_from_slice(b"*-1\r\n");
                return;
            }
            buf.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
            for item in items {
                write_value(buf, item, Hint::None);
            }
        }
        Out::ArrayHints(items) => {
            buf.extend_from_slice(format!("*{}\r\n", items.len()).as_bytes());
            for (item, h) in items {
                write_value(buf, item, *h);
            }
        }
    }
}

/// Format a float the way Python's `str(float)` does.
///
/// Python uses the shortest repr that round-trips (since 3.1) — same as Rust's
/// `{}` for f64 — with one exception: **Python always emits a `.0` for
/// integer-valued floats** (`str(2.0) == "2.0"`), whereas Rust prints `2`.
/// GEODIST/GEOS coordinates rely on the Python form, so we add `.0` when the
/// value is finite and integral.
pub fn format_double(d: f64) -> String {
    if d.is_finite() && d.fract() == 0.0 && d.abs() < 1e16 {
        format!("{:.1}", d)
    } else {
        format!("{}", d)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_scalars() {
        assert_eq!(encode(&Out::ok()), b"+OK\r\n"[..]);
        assert_eq!(encode(&Out::bulk_str("284")), b"$3\r\n284\r\n"[..]);
        assert_eq!(encode(&Out::Int(3)), b":3\r\n"[..]);
        assert_eq!(encode(&Out::Nil), b"$-1\r\n"[..]);
        assert_eq!(encode(&Out::NilArray), b"*-1\r\n"[..]);
        assert_eq!(encode(&Out::err("ERR nope")), b"-ERR nope\r\n"[..]);
    }

    #[test]
    fn encodes_doubles_both_ways() {
        // RESP3 double (Python default for floats):
        assert_eq!(encode(&Out::Double(2.5)), b",2.5\r\n"[..]);
        // Integer-valued floats keep Python's ".0" suffix:
        assert_eq!(encode(&Out::Double(2.0)), b",2.0\r\n"[..]);
        // "bulk" hint → plain string:
        assert_eq!(
            encode_with_hint(&Out::Double(5550.9416), Hint::Bulk),
            b"$9\r\n5550.9416\r\n"[..]
        );
    }

    #[test]
    fn encodes_arrays_and_hints() {
        let arr = Out::Array(vec![Out::bulk_str("a"), Out::bulk_str("b")]);
        assert_eq!(encode(&arr), b"*2\r\n$1\r\na\r\n$1\r\nb\r\n"[..]);

        // multi_hints: GEOPOS-style [(value, hint), ...] — missing members are
        // encoded as `*-1` (PY: `(empty_list, "nil")`), present ones as arrays.
        let mh = Out::ArrayHints(vec![
            (Out::Array(vec![Out::bulk_str("1.0"), Out::bulk_str("2.0")]), Hint::None),
            (Out::NilArray, Hint::None),
        ]);
        assert_eq!(
            encode(&mh),
            b"*2\r\n*2\r\n$3\r\n1.0\r\n$3\r\n2.0\r\n*-1\r\n"[..]
        );
        // An empty array with the "nil" hint collapses to *-1 as well
        // (mirrors PY `encode([], hint="nil")`):
        assert_eq!(
            encode_with_hint(&Out::Array(vec![]), Hint::Nil),
            b"*-1\r\n"[..]
        );
    }

    #[test]
    fn bulk_hint_on_bytes_is_simple() {
        assert_eq!(
            encode_with_hint(&Out::Bulk(Bytes::from("OK")), Hint::Simple),
            b"+OK\r\n"[..]
        );
    }

    #[test]
    fn format_double_python_style() {
        assert_eq!(format_double(2.0), "2.0");
        assert_eq!(format_double(-0.08849412202835083), "-0.08849412202835083");
        assert_eq!(format_double(342135.9351), "342135.9351");
    }
}