//! RDB binary format parser — port of `app/rdb.py`.
//!
//! ## What the format looks like
//!
//! ```text
//! "REDIS" + 4-digit version          header (9 bytes)
//! 0xFA <key> <val> ...               AUX metadata (repeated)
//! 0xFE <db-index>                    SELECTDB
//! 0xFB <ht-size> <exp-size>          RESIZEDB (2 length-encoded ints)
//! 0xFD <u32-seconds> type key val    EXPIRETIME (entry with expiry)
//! 0xFC <u64-ms> type key val         EXPIRETIMEMS
//! 0xFF                              EOF
//! <type> <key> <val>                 entry without expiry
//! ```
//!
//! Length encoding (PY `read_length`): first byte's top 2 bits —
//! `00xxxxxx` = value in the low 6 bits; `01xxxxxx` + 1 byte = 14-bit value;
//! `10xxxxxx` + 4 bytes = 32-bit big-endian; `11xxxxxx` = special encodings
//! (int8/int16/int32 little-endian; LZF compressed strings unsupported —
//! PY raises too).
//!
//! Value types: only `0` (string) is implemented — PY raises
//! `NotImplementedError` for everything else.
//!
//! ## This server's quirk: the file may be a hex dump!
//!
//! `read_rdb` reads the file as *text*, and `hex_to_bin` tries
//! `bytes.fromhex` first (falling back to raw bytes). The challenge's
//! `rdb.hex` fixture is an ASCII hex dump. `hex_or_binary` reproduces that.

use std::io::Cursor;
use std::path::Path;

use bytes::Bytes;

use crate::store::records::scalar_record;
use crate::store::Entry;

/// Opcodes — PY `Opcode` enum.
const OP_EOF: u8 = 0xFF;
const OP_SELECTDB: u8 = 0xFE;
const OP_EXPIRETIME: u8 = 0xFD;
const OP_EXPIRETIMEMS: u8 = 0xFC;
const OP_RESIZEDB: u8 = 0xFB;
const OP_AUX: u8 = 0xFA;

/// Value types — PY `ValueType` (only STRING implemented).
const VT_STRING: u8 = 0;

/// Hex text → binary, or pass through if not valid hex — PY `hex_to_bin`.
pub fn hex_or_binary(data: &[u8]) -> Bytes {
    // PY does bytes.fromhex on the *stripped text*; failure returns the
    // original value. Note fromhex tolerates ASCII whitespace.
    let as_text = String::from_utf8_lossy(data);
    let trimmed = as_text.trim();
    if let Ok(bin) = hex::decode(trimmed) {
        return Bytes::from(bin);
    }
    Bytes::copy_from_slice(data)
}

/// Minimal hex decoder (avoids pulling a crate for one function).
mod hex {
    pub fn decode(s: &str) -> Result<Vec<u8>, ()> {
        let s = s.replace([' ', '\n', '\r', '\t'], "");
        if s.len() % 2 != 0 || !s.chars().all(|c| c.is_ascii_hexdigit()) {
            return Err(());
        }
        let bytes = s.as_bytes();
        let mut out = Vec::with_capacity(bytes.len() / 2);
        for pair in bytes.chunks(2) {
            let hi = (pair[0] as char).to_digit(16).ok_or(())? as u8;
            let lo = (pair[1] as char).to_digit(16).ok_or(())? as u8;
            out.push((hi << 4) | lo);
        }
        Ok(out)
    }
}

/// Parse the configured RDB file into (metadata, db-0 entries).
///
/// PY: `parse_rdb(directory, filename)` — the returned `dbs[0]` becomes the
/// server's initial store.
pub fn parse_rdb_file(dir: &Path, filename: &str) -> Result<EntryLoad, String> {
    let path = dir.join(filename);
    if !path.exists() {
        return Ok(EntryLoad::default()); // PY: FileNotFoundError → empty store
    }
    let raw = std::fs::read(&path).map_err(|e| e.to_string())?;
    let data = hex_or_binary(&raw);
    parse_rdb_bytes(&data)
}

/// What `parse_rdb` produces: AUX metadata + db-0 key/value entries.
#[derive(Default)]
pub struct EntryLoad {
    pub metadata: Vec<(Bytes, Bytes)>,
    pub entries: Vec<(Bytes, Entry)>,
}

/// Core parser over a byte cursor — mirrors PY's opcode loop.
pub fn parse_rdb_bytes(data: &[u8]) -> Result<EntryLoad, String> {
    let mut cur = Cursor::new(data);
    let mut load = EntryLoad::default();

    // Header: "REDIS" + 4 version digits (9 bytes, not validated strictly —
    // PY just reads and logs it).
    if data.len() < 9 {
        return Err("rdb too short".into());
    }
    cur.set_position(9);

    loop {
        let op = read_u8(&mut cur)?;
        match op {
            OP_AUX => {
                let key = read_string(&mut cur)?;
                let val = read_string(&mut cur)?;
                load.metadata.push((key, val));
            }
            OP_SELECTDB => {
                let _db_idx = read_length(&mut cur)?; // single-db server
            }
            OP_RESIZEDB => {
                let _ht_size = read_length(&mut cur)?;
                let _exp_size = read_length(&mut cur)?;
            }
            OP_EXPIRETIME => {
                // seconds → absolute epoch (PY keeps ttl as absolute).
                let ttl = read_u32_le(&mut cur)?;
                let (key, value) = read_string_entry(&mut cur)?;
                load.entries.push((
                    key,
                    scalar_record(
                        value,
                        crate::store::records::ScalarKind::String,
                        ttl as f64,
                        Some(Bytes::from("EX")),
                    ),
                ));
            }
            OP_EXPIRETIMEMS => {
                let ttl_ms = read_u64_le(&mut cur)?;
                let (key, value) = read_string_entry(&mut cur)?;
                load.entries.push((
                    key,
                    scalar_record(
                        value,
                        crate::store::records::ScalarKind::String,
                        ttl_ms as f64 / 1000.0,
                        Some(Bytes::from("PX")),
                    ),
                ));
            }
            OP_EOF => break,
            // Anything else is a value-type byte for a no-expiry entry.
            vt => {
                if vt != VT_STRING {
                    return Err(format!("NotImplementedError: value type {vt}"));
                }
                let (key, value) = read_string_entry(&mut cur)?;
                load.entries.push((
                    key,
                    scalar_record(
                        value,
                        crate::store::records::ScalarKind::String,
                        crate::constants::NO_EXPIRY,
                        Some(Bytes::from("EX")),
                    ),
                ));
            }
        }
    }
    Ok(load)
}

/// One key/value pair where both sides are RDB-encoded strings.
fn read_string_entry(cur: &mut Cursor<&[u8]>) -> Result<(Bytes, Bytes), String> {
    let key = read_string(cur)?;
    let val = read_string(cur)?;
    Ok((key, val))
}

/// RDB "string": length-prefixed bytes OR a special-encoded integer
/// (PY `read_string` + `read_special_encoding`).
fn read_string(cur: &mut Cursor<&[u8]>) -> Result<Bytes, String> {
    let first = peek_u8(cur).ok_or("unexpected EOF")?;
    if first >> 6 == 0b11 {
        let _ = read_u8(cur); // consume the special-encoding byte
        let subtype = first & 0b0011_1111;
        let n: i64 = match subtype {
            0 => read_i8(cur)? as i64,
            1 => read_i16_le(cur)? as i64,
            2 => read_i32_le(cur)? as i64,
            3 => return Err("NotImplementedError: compressed strings".into()),
            other => return Err(format!("ValueError: unknown special encoding {other}")),
        };
        // PY stores the *int* in the record; GET then returns `:N`. We store
        // the digits as bytes with Number kind (Q7).
        return Ok(Bytes::from(n.to_string()));
    }
    let len = read_length(cur)? as usize;
    let pos = cur.position() as usize;
    let data = &cur.get_ref()[pos..pos + len];
    cur.set_position(pos as u64 + len as u64);
    Ok(Bytes::copy_from_slice(data))
}

/// Length encoding — PY `read_length`.
fn read_length(cur: &mut Cursor<&[u8]>) -> Result<u64, String> {
    let first = read_u8(cur)?;
    match first >> 6 {
        0b00 => Ok((first & 0b0011_1111) as u64),
        0b01 => {
            let second = read_u8(cur)?;
            Ok((((first & 0b0011_1111) as u64) << 8) | second as u64)
        }
        0b10 => {
            // 4-byte big-endian
            let pos = cur.position() as usize;
            if pos + 4 > cur.get_ref().len() {
                return Err("unexpected EOF".into());
            }
            let bytes = &cur.get_ref()[pos..pos + 4];
            cur.set_position(pos as u64 + 4);
            Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as u64)
        }
        _ => Err("ValueError: special encoding encountered".into()),
    }
}

fn peek_u8(cur: &mut Cursor<&[u8]>) -> Option<u8> {
    let pos = cur.position() as usize;
    cur.get_ref().get(pos).copied()
}

fn read_u8(cur: &mut Cursor<&[u8]>) -> Result<u8, String> {
    let pos = cur.position() as usize;
    let b = *cur.get_ref().get(pos).ok_or("unexpected EOF")?;
    cur.set_position(pos as u64 + 1);
    Ok(b)
}

fn read_i8(cur: &mut Cursor<&[u8]>) -> Result<i8, String> {
    Ok(read_u8(cur)? as i8)
}

fn read_i16_le(cur: &mut Cursor<&[u8]>) -> Result<i16, String> {
    let pos = cur.position() as usize;
    if pos + 2 > cur.get_ref().len() {
        return Err("unexpected EOF".into());
    }
    let b = &cur.get_ref()[pos..pos + 2];
    cur.set_position(pos as u64 + 2);
    Ok(i16::from_le_bytes([b[0], b[1]]))
}

fn read_i32_le(cur: &mut Cursor<&[u8]>) -> Result<i32, String> {
    let pos = cur.position() as usize;
    if pos + 4 > cur.get_ref().len() {
        return Err("unexpected EOF".into());
    }
    let b = &cur.get_ref()[pos..pos + 4];
    cur.set_position(pos as u64 + 4);
    Ok(i32::from_le_bytes([b[0], b[1], b[2], b[3]]))
}

fn read_u32_le(cur: &mut Cursor<&[u8]>) -> Result<u32, String> {
    Ok(read_i32_le(cur)? as u32)
}

fn read_u64_le(cur: &mut Cursor<&[u8]>) -> Result<u64, String> {
    let pos = cur.position() as usize;
    if pos + 8 > cur.get_ref().len() {
        return Err("unexpected EOF".into());
    }
    let b = &cur.get_ref()[pos..pos + 8];
    cur.set_position(pos as u64 + 8);
    Ok(u64::from_le_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]]))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The repo's fixture: app/rdb.hex (ASCII hex of a metadata-only RDB:
    /// redis-ver/bits/ctime/used-mem/aof-base AUX pairs, no key entries —
    /// verified against the Python parser, which yields `{0: {}}`).
    #[test]
    fn parses_the_challenge_fixture() {
        let hex_text = std::fs::read_to_string("../app/rdb.hex").unwrap();
        let data = hex_or_binary(hex_text.as_bytes());
        let load = parse_rdb_bytes(&data).unwrap();
        // AUX contains redis-ver / redis-bits / ctime / used-mem / aof-base:
        assert_eq!(load.metadata.len(), 5);
        assert_eq!(load.metadata[0].0, Bytes::from("redis-ver"));
        assert_eq!(load.metadata[0].1, Bytes::from("7.2.0"));
        // Special-encoded AUX values (0xC0 = int8) decode to digit strings:
        assert_eq!(load.metadata[1].0, Bytes::from("redis-bits"));
        assert_eq!(load.metadata[1].1, Bytes::from("64"));
        // No entries in this fixture (empty db):
        assert_eq!(load.entries.len(), 0);
    }

    #[test]
    fn hex_or_binary_passthrough() {
        // Odd-length or non-hex → passthrough; even-length hex → decoded.
        // (Python: bytes.fromhex("52454449") == b"REDI" — 8 hex chars → 4 bytes.)
        assert_eq!(hex_or_binary(b"abc"), Bytes::from("abc")); // odd length → not hex
        assert_eq!(hex_or_binary(b"52454449"), Bytes::from("REDI"));
        assert_eq!(hex_or_binary(b"5245444953"), Bytes::from("REDIS"));
    }

    #[test]
    fn special_encodings_decode_ints() {
        // int16 encoding: 0xC0 0x01 = special int16 with value 1 (LE)…
        // actually 0xC1 <2-byte LE>. Build a minimal RDB:
        // header + entry with special-encoded value:
        let mut data = b"REDIS0011".to_vec();
        data.push(VT_STRING); // value type 0
        data.push(1); // key length 1
        data.extend_from_slice(b"k");
        data.push(0b1100_0001); // 0xC1 = int16 special encoding
        data.extend_from_slice(&1i16.to_le_bytes()); // value 1
        data.push(OP_EOF);
        data.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0]); // checksum (ignored)
        let load = parse_rdb_bytes(&data).unwrap();
        match &load.entries[0].1 {
            Entry::Scalar { value, .. } => {
                assert_eq!(value, &Bytes::from("1")); // Q7: ints become digits
            }
            other => panic!("expected scalar, got {other:?}"),
        }
    }
}