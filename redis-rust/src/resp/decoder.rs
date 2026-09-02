//! Incremental RESP decoder.
//!
//! Port of `app/resp.py::RespParser` (+ its two live bugs, fixed here — see
//! PLAN.md §3).
//!
//! ## How to use
//!
//! ```text
//! let mut dec = Decoder::new();
//! loop {
//!     dec.feed(&chunk);                                // network bytes
//!     while let Some(msg) = dec.next_message()? { ... } // complete messages only
//! }
//! ```
//!
//! ## Differences from the Python parser (all deliberate fixes)
//!
//! 1. **Buffering.** The Python parser consumes a fixed `BytesIO` and raises
//!    (killing the connection) when a frame is incomplete. We buffer partial
//!    frames — a command split across TCP segments parses fine.
//! 2. **RDB bulk quirk is preserved.** When reading a bulk string the Python
//!    code peeks the two bytes after the payload: if they are `\r\n` it
//!    consumes a normal RESP bulk string; if not, it reads *exactly* `size`
//!    bytes with no trailing CRLF. That second branch is how the master ships
//!    the raw RDB snapshot to a replica during `PSYNC` (the bytes are not a
//!    RESP string, they are the file contents). We reproduce it faithfully.
//! 3. **Integers in arrays.** Python returns Python ints for `:`-typed
//!    elements; commands then call `.decode()` on them and crash. We coerce
//!    every element of a top-level command array to its canonical byte form
//!    (see [`RespIn::as_bytes`]).

use bytes::{Buf, Bytes, BytesMut};

/// One decoded RESP *input* value.
///
/// Command arrays decode to `Array(Vec<RespIn>)`; the connection layer then
/// flattens that into a [`crate::Msg`] of `Bytes`.
#[derive(Debug, Clone, PartialEq)]
pub enum RespIn {
    Simple(Bytes),
    Error(Bytes),
    Int(i64),
    Null,
    Bool(Bytes),
    Double(f64),
    BigInt(i128),
    /// `Some(bytes)` for `$N\r\n...`, `None` for `$-1`.
    Bulk(Option<Bytes>),
    Array(Vec<RespIn>),
    Map(Vec<(RespIn, RespIn)>),
}

impl RespIn {
    /// Canonical byte form of a scalar value (used to build command `Msg`s).
    ///
    /// Ints/doubles/big numbers are stringified the same way Python would when
    /// it eventually needed bytes; everything else is passed through.
    pub fn as_bytes(&self) -> Option<Bytes> {
        Some(match self {
            RespIn::Simple(b) | RespIn::Error(b) | RespIn::Bool(b) => b.clone(),
            RespIn::Int(i) => Bytes::from(i.to_string()),
            RespIn::BigInt(i) => Bytes::from(i.to_string()),
            RespIn::Double(d) => Bytes::from(d.to_string()),
            RespIn::Bulk(b) => return b.clone(),
            RespIn::Null => Bytes::new(),
            // Nested arrays/maps inside a command make no sense; flatten to
            // their encoded form so we never panic where Python would crash.
            RespIn::Array(_) | RespIn::Map(_) => {
                Bytes::from(crate::resp::encoder::encode(&self.to_out()).to_vec())
            }
        })
    }

    /// Re-encode this input value as an [`Out`] (used for re-broadcasting
    /// replication messages: the Python server re-encodes parsed messages).
    fn to_out(&self) -> crate::resp::encoder::Out {
        use crate::resp::encoder::Out;
        match self {
            RespIn::Simple(b) => Out::Simple(b.clone()),
            RespIn::Error(b) => Out::Err(b.clone()),
            RespIn::Int(i) => Out::Int(*i),
            RespIn::Null => Out::Nil,
            RespIn::Bool(b) => Out::Bulk(b.clone()),
            RespIn::Double(d) => Out::Double(*d),
            RespIn::BigInt(i) => Out::Int(*i as i64),
            RespIn::Bulk(b) => match b {
                Some(b) => Out::Bulk(b.clone()),
                None => Out::Nil,
            },
            RespIn::Array(items) => Out::Array(items.iter().map(|i| i.to_out()).collect()),
            RespIn::Map(pairs) => {
                Out::Array(pairs.iter().flat_map(|(k, v)| [k.to_out(), v.to_out()]).collect())
            }
        }
    }
}

/// Result of trying to extract one message from the buffer.
#[allow(dead_code)]
enum Step {
    /// A complete value + how many bytes it consumed.
    Done(RespIn, usize),
    /// Need more bytes — buffer stays untouched until the next `feed`.
    Partial,
    /// Syntax broken beyond repair (Python: exception → connection dies).
    Invalid(&'static str),
}

/// Incremental, buffer-preserving RESP decoder.
pub struct Decoder {
    buffer: BytesMut,
    /// Total bytes ever fed — mirrors Python's `RespParser.bsize`, which the
    /// replication code uses for `bytes_processed` accounting.
    pub bytes_seen: usize,
}

impl Decoder {
    pub fn new() -> Self {
        Self {
            buffer: BytesMut::new(),
            bytes_seen: 0,
        }
    }

    pub fn feed(&mut self, chunk: &[u8]) {
        self.bytes_seen += chunk.len();
        self.buffer.extend_from_slice(chunk);
    }

    /// Pop the next complete message, if one is ready.
    ///
    /// Moral equivalent of Python's `parse()` plus the `EOFError` loop in
    /// `parse_all()` — minus the crash-on-partial behavior.
    pub fn next_message(&mut self) -> Result<Option<RespIn>, &'static str> {
        match self.parse_at(0)? {
            Step::Done(msg, consumed) => {
                // `advance` drops the consumed prefix without copying.
                self.buffer.advance(consumed);
                Ok(Some(msg))
            }
            Step::Partial => Ok(None),
            Step::Invalid(e) => Err(e),
        }
    }

    /// Decode *all* currently buffered complete messages.
    pub fn drain_messages(&mut self) -> Result<Vec<RespIn>, &'static str> {
        let mut out = Vec::new();
        while let Some(m) = self.next_message()? {
            out.push(m);
        }
        Ok(out)
    }

    /// Bytes buffered but not yet forming a complete message.
    pub fn buffered(&self) -> usize {
        self.buffer.len()
    }

    /// Read a **raw** bulk frame: `$N\r\n` + exactly N bytes, no CRLF.
    ///
    /// Unlike [`read_bulk`] this never waits for the 2 peek bytes — used by
    /// the replica bootstrap, where the master's RDB payload is *known* to
    /// be a raw frame (`ClientSession.send_rdb` writes `$N\r\n` + binary,
    /// no terminator). The generic parser would block on an empty RDB
    // (`$0\r\n` with nothing following) waiting to distinguish RESP from
    // RDB mode — Python's whole-chunk parser doesn't block there because
    // `BytesIO.read(2)` just returns short. Anything already buffered after
    // the payload stays in the decoder for the steady-state loop (the
    // bootstrap passes its decoder along instead of discarding leftovers).
    pub fn next_raw_bulk(&mut self) -> Result<Option<crate::Bytes>, &'static str> {
        let buf: &[u8] = &self.buffer;
        // 0) Nothing buffered yet → need more bytes (NOT an error — the RDB
        // frame typically arrives in a later TCP chunk than FULLRESYNC).
        if buf.is_empty() {
            return Ok(None);
        }
        // The `$` marker byte (this function works on the whole buffer,
        // so slice it off explicitly).
        if buf.first() != Some(&b'$') {
            return Err("expected a bulk frame");
        }
        // 1) The `N\r\n` length header (buf[1..end]).
        let (hdr_end, size) = match find_crlf(&buf[1..]) {
            None => return Ok(None),
            Some(end) => {
                let s = std::str::from_utf8(&buf[1..end + 1])
                    .map_err(|_| "invalid utf8 in raw bulk len")?;
                if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
                    return Err("invalid raw bulk length");
                }
                let n: i64 = s.parse().map_err(|_| "invalid raw bulk length")?;
                // +1 marker +2 CRLF
                (end + 3, n)
            }
        };
        if size < 0 {
            return Err("negative raw bulk length");
        }
        let size = size as usize;
        // 2) Exactly N payload bytes — no terminator expected.
        if buf.len() < hdr_end + size {
            return Ok(None);
        }
        let payload = crate::Bytes::copy_from_slice(&buf[hdr_end..hdr_end + size]);
        self.buffer.advance(hdr_end + size);
        Ok(Some(payload))
    }

    // ─────────────────────────── parsing internals ────────────────────────
    //
    // Every helper below returns `Step` so `parse_at` can propagate Partial
    // up without consuming anything. `consume` values are relative to the
    // *whole buffer* (offset included).

    fn parse_at(&self, offset: usize) -> Result<Step, &'static str> {
        let buf: &[u8] = &self.buffer;
        if offset >= buf.len() {
            return Ok(Step::Partial);
        }
        let marker = buf[offset];
        // `rest` starts right after the marker byte; helper offsets are
        // relative to `rest`, so every Done consumed-count gets the skipped
        // marker byte (+1) re-added below. This keeps nested-array parsing
        // advancing over whole-buffer offsets (see read_many).
        let rest = &buf[offset + 1..];

        let with_marker = |step: Result<Step, &'static str>| match step? {
            Step::Done(v, n) => Ok(Step::Done(v, n + 1)),
            other => Ok(other),
        };

        match marker {
            // PY: handle_simple_strings → readline().rstrip(CR)
            b'+' => with_marker(self.read_line_as(rest, RespIn::Simple)),
            // PY: handle_simple_errors
            b'-' => with_marker(self.read_line_as(rest, RespIn::Error)),
            // PY: handle_integers → int(readline())
            b':' => with_marker(self.read_num_line(rest, RespIn::Int, "invalid integer")),
            // PY: handle_nulls → readline() discarded, returns None
            b'_' => with_marker(self.read_null(rest)),
            // PY: handle_bools → returns the raw line bytes ("t"/"f")
            b'#' => with_marker(self.read_line_as(rest, RespIn::Bool)),
            // PY: handle_doubles → float(readline())
            b',' => with_marker(self.read_num_line(rest, RespIn::Double, "invalid double")),
            // PY: handle_big_nums → int(readline())
            b'(' => with_marker(self.read_num_line(rest, RespIn::BigInt, "invalid bigint")),
            // PY: handle_arrays → N elements via recursion
            b'*' => with_marker(self.read_array(rest)),
            // PY: handle_dicts → 2N elements zipped into pairs
            b'%' => with_marker(self.read_map(rest)),
            // PY: bulk_strings (with the RDB/no-CRLF quirk)
            b'$' => with_marker(self.read_bulk(rest)),
            _ => Err("resp type not implemented"),
        }
    }

    /// Read one `\r\n`-terminated line, mapped through `make`.
    fn read_line_as(
        &self,
        buf: &[u8],
        make: impl Fn(Bytes) -> RespIn,
    ) -> Result<Step, &'static str> {
        match find_crlf(buf) {
            None => Ok(Step::Partial),
            Some(end) => Ok(Step::Done(
                make(Bytes::copy_from_slice(&buf[..end])),
                end + 2,
            )),
        }
    }

    /// `_\r\n` null — value discarded.
    fn read_null(&self, buf: &[u8]) -> Result<Step, &'static str> {
        match find_crlf(buf) {
            None => Ok(Step::Partial),
            Some(end) => Ok(Step::Done(RespIn::Null, end + 2)),
        }
    }

    /// A line whose payload parses as a number (ints, doubles, big numbers).
    fn read_num_line<N: std::str::FromStr>(
        &self,
        buf: &[u8],
        make: impl Fn(N) -> RespIn,
        what: &'static str,
    ) -> Result<Step, &'static str> {
        match find_crlf(buf) {
            None => Ok(Step::Partial),
            Some(end) => {
                let s = std::str::from_utf8(&buf[..end])
                    .map_err(|_| "invalid utf8")?;
                let v: N = s
                    .parse()
                    .map_err(|_| what)?;
                Ok(Step::Done(make(v), end + 2))
            }
        }
    }

    /// PY: `handle_arrays` — `*N\r\n` then N elements.
    fn read_array(&self, buf: &[u8]) -> Result<Step, &'static str> {
        let (step, len) = match find_crlf(buf) {
            None => return Ok(Step::Partial),
            Some(end) => {
                let s = std::str::from_utf8(&buf[..end]).map_err(|_| "invalid utf8 in array len")?;
                let n: usize = s.parse().map_err(|_| "invalid array length")?;
                (end + 2, n)
            }
        };
        self.read_many(buf, step, len)
    }

    /// PY: `handle_dicts` — `%N\r\n` then 2N elements zipped into pairs.
    fn read_map(&self, buf: &[u8]) -> Result<Step, &'static str> {
        let (step, count) = match find_crlf(buf) {
            None => return Ok(Step::Partial),
            Some(end) => {
                let s = std::str::from_utf8(&buf[..end]).map_err(|_| "invalid utf8 in map len")?;
                let n: usize = s.parse().map_err(|_| "invalid map length")?;
                (end + 2, n)
            }
        };
        match self.read_many(buf, step, count * 2)? {
            Step::Done(RespIn::Array(items), consumed) => {
                let mut pairs = Vec::with_capacity(count);
                let mut it = items.into_iter();
                while let (Some(k), Some(v)) = (it.next(), it.next()) {
                    pairs.push((k, v));
                }
                Ok(Step::Done(RespIn::Map(pairs), consumed))
            }
            Step::Done(..) => unreachable!("read_many always builds an Array"),
            other => Ok(other),
        }
    }

    /// Parse `count` consecutive values starting at `start` inside `buf`.
    ///
    /// CRITICAL: `buf` here is the slice *after* this value's marker byte
    /// (see parse_at). `start` and the returned consumed-length are relative
    /// to `buf`, but `parse_at` works on whole-buffer offsets — so we add
    /// the marker skip (`marker_skip`) when calling in, and subtract it back
    /// when reporting. That keeps every nesting level consistent.
    fn read_many(&self, buf: &[u8], start: usize, count: usize) -> Result<Step, &'static str> {
        let marker_skip = self.buffer.len() - buf.len(); // usually 1
        let mut items = Vec::with_capacity(count.min(64));
        let mut pos = start + marker_skip; // absolute buffer offset
        for _ in 0..count {
            match self.parse_at(pos)? {
                Step::Done(v, consumed) => {
                    items.push(v);
                    pos += consumed;
                }
                Step::Partial => return Ok(Step::Partial),
                Step::Invalid(e) => return Err(e),
            }
        }
        Ok(Step::Done(RespIn::Array(items), pos - marker_skip))
    }

    /// PY: `bulk_strings` — including the famous RDB/no-CRLF quirk.
    ///
    /// ```text
    /// $5\r\nhello\r\n    → normal bulk string (payload + CRLF consumed)
    /// $5\r\nhelloXXXX... → RDB payload: consume exactly 5 bytes, no CRLF
    /// $-1\r\n           → null bulk (None)
    /// ```
    ///
    /// The Python implementation decides by reading `size` bytes then peeking
    /// the following two bytes: `\r\n` means "proper RESP" (re-read with the
    /// terminator), anything else means "raw binary" (re-read without it).
    /// We reproduce that decision exactly — including the subtle case where
    /// the *next message* starts right after the payload with `*` etc.
    fn read_bulk(&self, buf: &[u8]) -> Result<Step, &'static str> {
        // 1) `$N\r\n`
        let (hdr_end, size) = match find_crlf(buf) {
            None => return Ok(Step::Partial),
            Some(end) => {
                let s = std::str::from_utf8(&buf[..end]).map_err(|_| "invalid utf8 in bulk len")?;
                let n: i64 = s.parse().map_err(|_| "invalid bulk length")?;
                (end + 2, n)
            }
        };
        // 2) `$-1` null bulk (PY: `return None`).
        if size == -1 {
            return Ok(Step::Done(RespIn::Bulk(None), hdr_end));
        }
        if size < 0 {
            return Err("negative bulk length");
        }
        let size = size as usize;
        // 3) Need the payload …
        if buf.len() < hdr_end + size {
            return Ok(Step::Partial);
        }
        // … but if the payload *would* end with CRLF we must wait for two more
        // bytes to be able to distinguish RESP from RDB payloads (see 4).
        if buf.len() < hdr_end + size + 2 {
            // Exception: if the remaining buffer is huge the sender clearly
            // isn't going to send CRLF … but we cannot know. Python would read
            // the two bytes and get whatever is there. Being *stricter*
            // (waiting) is safe: an RDB sender writes all bytes at once.
            return Ok(Step::Partial);
        }
        // 4) The quirk itself: peek the two bytes after the payload.
        let after = &buf[hdr_end + size..hdr_end + size + 2];
        if after == b"\r\n" {
            // Normal RESP bulk: payload + CRLF consumed; Python rstrips
            // trailing CR/LF chars from (payload + CRLF).
            let mut value = &buf[hdr_end..hdr_end + size];
            value = rstrip_crlf(value);
            Ok(Step::Done(
                RespIn::Bulk(Some(Bytes::copy_from_slice(value))),
                hdr_end + size + 2,
            ))
        } else {
            // Raw binary payload (RDB): exactly `size` bytes, no terminator;
            // Python still rstrips stray trailing CR/LF bytes (parity).
            let mut value = &buf[hdr_end..hdr_end + size];
            value = rstrip_crlf(value);
            Ok(Step::Done(
                RespIn::Bulk(Some(Bytes::copy_from_slice(value))),
                hdr_end + size,
            ))
        }
    }
}

/// Offset of the next `\r\n` in `buf`, if present.
fn find_crlf(buf: &[u8]) -> Option<usize> {
    let mut i = 0;
    while i + 1 < buf.len() {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            return Some(i);
        }
        i += 1;
    }
    None
}

/// Python `bytes.rstrip(b"\r\n")` — strip any run of trailing CR/LF bytes.
fn rstrip_crlf(mut v: &[u8]) -> &[u8] {
    while let Some(&b'\r' | b'\n') = v.last() {
        v = &v[..v.len() - 1];
    }
    v
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bulk(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn decodes_simple_types() {
        let mut d = Decoder::new();
        d.feed(b"+PONG\r\n");
        assert_eq!(d.drain_messages().unwrap(), vec![RespIn::Simple(bulk("PONG"))]);

        d.feed(b":42\r\n");
        assert_eq!(d.drain_messages().unwrap(), vec![RespIn::Int(42)]);

        d.feed(b"$-1\r\n");
        assert_eq!(d.drain_messages().unwrap(), vec![RespIn::Bulk(None)]);

        d.feed(b"_\r\n");
        assert_eq!(d.drain_messages().unwrap(), vec![RespIn::Null]);
    }

    #[test]
    fn decodes_command_array() {
        let mut d = Decoder::new();
        d.feed(b"*3\r\n$3\r\nSET\r\n$5\r\ngrape\r\n$3\r\n284\r\n");
        let msgs = d.drain_messages().unwrap();
        assert_eq!(msgs.len(), 1);
        match &msgs[0] {
            RespIn::Array(items) => {
                assert_eq!(items[0].as_bytes().unwrap(), "SET");
                assert_eq!(items[1].as_bytes().unwrap(), "grape");
                assert_eq!(items[2].as_bytes().unwrap(), "284");
            }
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[test]
    fn buffers_partial_frames() {
        // The headline fix: a command split across TCP segments must parse.
        let mut d = Decoder::new();
        d.feed(b"*3\r\n$3\r\nSE");
        assert!(d.next_message().unwrap().is_none());
        d.feed(b"T\r\n$1\r\na\r\n$1\r\nb\r\n");
        assert_eq!(d.drain_messages().unwrap().len(), 1);
    }

    #[test]
    fn decodes_rdb_style_bulk_without_crlf() {
        // PSYNC flow: after `+FULLRESYNC ...` the master sends `$N` + exactly
        // N raw bytes (no CRLF), immediately followed by the next command.
        // Python: read(N), peek 2 (≠ CRLF) → RDB mode → value = the N bytes
        // (rstripped), nothing extra consumed. Verified against app/resp.py.
        let mut d = Decoder::new();
        d.feed(b"+FULLRESYNC abc 0\r\n$5\r\nREDIS*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\nb\r\n");
        let msgs = d.drain_messages().unwrap();
        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[0], RespIn::Simple(bulk("FULLRESYNC abc 0")));
        assert_eq!(msgs[1], RespIn::Bulk(Some(bulk("REDIS"))));
        // …and the next command parses cleanly from the stream:
        match &msgs[2] {
            RespIn::Array(items) => assert_eq!(items[0].as_bytes().unwrap(), "SET"),
            other => panic!("expected array, got {other:?}"),
        }
    }

    #[test]
    fn decodes_multiple_messages_in_one_chunk() {
        let mut d = Decoder::new();
        d.feed(b"+A\r\n+B\r\n:1\r\n");
        assert_eq!(d.drain_messages().unwrap().len(), 3);
    }

    #[test]
    fn decodes_resp3_doubles_and_maps() {
        let mut d = Decoder::new();
        d.feed(b",2.5\r\n");
        assert_eq!(d.drain_messages().unwrap(), vec![RespIn::Double(2.5)]);

        d.feed(b"%2\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n$1\r\nd\r\n");
        let msgs = d.drain_messages().unwrap();
        match &msgs[0] {
            RespIn::Map(pairs) => {
                assert_eq!(pairs.len(), 2);
                assert_eq!(pairs[0].0.as_bytes().unwrap(), "a");
                assert_eq!(pairs[1].1.as_bytes().unwrap(), "d");
            }
            other => panic!("expected map, got {other:?}"),
        }
    }

    #[test]
    fn null_bulk_in_array_and_empty_lines() {
        let mut d = Decoder::new();
        // `$-1` inside an array (used by LPOP/GET nil responses round-trips).
        d.feed(b"*1\r\n$-1\r\n");
        let msgs = d.drain_messages().unwrap();
        assert_eq!(msgs.len(), 1);
    }

    #[test]
    fn rejects_bad_types() {
        let mut d = Decoder::new();
        d.feed(b"!5\r\nhello\r\n");
        assert!(d.next_message().is_err());
    }

    #[test]
    fn tracks_bytes_seen() {
        let mut d = Decoder::new();
        d.feed(b"+A\r\n");
        d.feed(b"+B\r\n");
        assert_eq!(d.bytes_seen, 8);
    }
}
#[cfg(test)]
mod raw_bulk_tests {
    use super::*;

    #[test]
    fn raw_bulk_empty_rdb_frame() {
        let mut d = Decoder::new();
        d.feed(b"$0\r\n");
        assert_eq!(d.next_raw_bulk().unwrap(), Some(Bytes::new()));
    }

    #[test]
    fn raw_bulk_with_following_broadcast() {
        // Empty RDB + a broadcast racing the bootstrap:
        let mut d = Decoder::new();
        d.feed(b"$0\r\n*3\r\n$3\r\nSET\r\n$2\r\nk1\r\n$2\r\nv1\r\n");
        assert_eq!(d.next_raw_bulk().unwrap(), Some(Bytes::new()));
        // Leftover stays for the steady-state loop:
        let msg = d.next_message().unwrap().unwrap();
        match msg {
            RespIn::Array(items) => assert_eq!(items[0].as_bytes().unwrap(), "SET"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn raw_bulk_partial_then_complete() {
        let mut d = Decoder::new();
        d.feed(b"$5\r\nRE");
        assert_eq!(d.next_raw_bulk().unwrap(), None); // only 2 of 5 payload bytes
        d.feed(b"DIS"); // now 5 payload bytes buffered
        assert_eq!(d.next_raw_bulk().unwrap(), Some(Bytes::from("REDIS")));
        // Extra bytes fed afterwards stay for a subsequent frame:
        d.feed(b"$2\r\nhi");
        assert_eq!(d.next_raw_bulk().unwrap(), Some(Bytes::from("hi")));
    }
}

#[cfg(test)]
mod handshake_tests {
    use super::*;

    /// Exact bytes the Python master sends at PSYNC (captured live):
    /// +FULLRESYNC ... 0\r\n then $88\r\n + 88 raw RDB bytes, no terminator.
    #[test]
    fn handshake_fullresync_then_raw_rdb() {
        let full = b"+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n";
        let rdb = b"REDIS0011\xfa\x09redis-ver\x057.2.0\xfa\nredis-bits\xc0@\xfa\x05ctime";
        let mut frame = full.to_vec();
        frame.extend_from_slice(format!("$88\r\n").as_bytes());
        // 88 payload bytes (pad the captured prefix to exactly 88):
        let mut payload = rdb.to_vec();
        while payload.len() < 88 {
            payload.push(b'\x00');
        }
        frame.extend_from_slice(&payload);

        let mut d = Decoder::new();
        d.feed(&frame);
        // 1) handshake message:
        let msg = d.next_message().unwrap().unwrap();
        match msg {
            RespIn::Simple(b) => assert!(b.starts_with(b"FULLRESYNC")),
            other => panic!("{other:?}"),
        }
        // 2) raw RDB frame:
        let rdb2 = d.next_raw_bulk().unwrap().unwrap();
        assert_eq!(rdb2.len(), 88);
        assert_eq!(&rdb2[..5], b"REDIS");
    }
}

#[cfg(test)]
mod handshake_timing_tests {
    use super::*;

    /// Live behavior: the FULLRESYNC line arrives in one TCP chunk and the
    /// $88 RDB frame in a later chunk. The bootstrap must not misparse.
    #[test]
    fn handshake_rdb_in_separate_chunks() {
        let mut d = Decoder::new();
        d.feed(b"+FULLRESYNC 8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb 0\r\n");
        let msg = d.next_message().unwrap().unwrap();
        assert!(matches!(msg, RespIn::Simple(b) if b.starts_with(b"FULLRESYNC")));
        // RDB frame arrives later — nothing buffered yet:
        assert_eq!(d.next_raw_bulk().unwrap(), None);
        let payload: Vec<u8> = (0..88u8).collect();
        let mut frame = format!("$88\r\n").into_bytes();
        frame.extend_from_slice(&payload);
        // May even arrive in pieces:
        d.feed(&frame[..20]);
        assert_eq!(d.next_raw_bulk().unwrap(), None);
        d.feed(&frame[20..]);
        let rdb = d.next_raw_bulk().unwrap().unwrap();
        assert_eq!(rdb.len(), 88);
        assert_eq!(rdb[0], 0);
    }
}
