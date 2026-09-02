//! Geo commands: `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH`.
//!
//! Port of `app/cmd/geo.py`.
//!
//! ## How geo is implemented (same trick as real Redis)
//!
//! Geo sets are **sorted sets** whose members are places and whose scores
//! are 52-bit geohashes. This Python implementation uses a 26-bit-per-axis
//! interleave:
//!
//! ```text
//! lat, lon
//!   → normalized to a 26-bit grid number per axis
//!   → bit-interleaved: lat bits at even positions, lon bits at odd
//!   → the resulting u52 integer is stored as the sorted-set score
//! ```
//!
//! Decoding is the reverse: split the bits, map each grid number back to
//! the *center of its grid cell*.
//!
//! ## Response cheat-sheet (verified live)
//!
//! ```text
//! GEOADD k -0.0884948 51.506479 London   → :1
//! GEOADD k 999 48.8 Bad                  → -ERR invalid longitude,latitude pair 48.8,999
//! GEOPOS k London                        → *1 [*2 [lon bulk, lat bulk]]
//! GEOPOS k London nope                   → ... *-1 for the missing member
//! GEODIST k London Paris                 → $342135.9351 (haversine, R=6372797.560856, 4dp)
//! GEOSEARCH k FROMLONLAT lon lat BYRADIUS d km → members within d
//! TYPE k                                  → +geo
//! ```
//!
//! Note the argument order error message: `-ERR invalid longitude,latitude
//! pair {lat},{lon}` — lat printed first, then lon. And GEOPOS returns
//! **[lon, lat]** in that order.

use bytes::Bytes;

use crate::commands::zsets::{zadd, zscore};
use crate::error::{CmdResult, RedisError};
use crate::resp::{Hint, Out};
use crate::store::records::geo_record;
use crate::store::{Entry, Store};

use super::strings::Touched;

pub const MIN_LATITUDE: f64 = -85.05112878;
pub const MAX_LATITUDE: f64 = 85.05112878;
pub const MIN_LONGITUDE: f64 = -180.0;
pub const MAX_LONGITUDE: f64 = 180.0;

const LATITUDE_RANGE: f64 = MAX_LATITUDE - MIN_LATITUDE;
const LONGITUDE_RANGE: f64 = MAX_LONGITUDE - MIN_LONGITUDE;

// ─────────────────────────────────────────────────────────────── GEOADD ──

/// `GEOADD key lon lat member` → `:1`/`:0` (via ZADD).
///
/// PY: validates lat ∈ [-85.05…, 85.05…] and lon ∈ [-180, 180] first, then
/// encodes to a geohash score and delegates to ZADD.
pub fn geoadd(msg: &[Bytes], store: &mut Store) -> CmdResult<(Touched, Out)> {
    // PY reads msg[2]=lon, msg[3]=lat, msg[4]=member (fixed positions).
    let lon = msg
        .get(2)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("GEOADD: missing lon".into()))?;
    let lat = msg
        .get(3)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("GEOADD: missing lat".into()))?;
    let member = msg
        .get(4)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("GEOADD: missing member".into()))?;

    let lon_v = parse_f64(&lon).ok();
    let lat_v = parse_f64(&lat).ok();
    // PY: raises when either fails to parse or is out of range.
    let valid = lat_v
        .map(|v| (MIN_LATITUDE..=MAX_LATITUDE).contains(&v))
        .unwrap_or(false)
        && lon_v
            .map(|v| (MIN_LONGITUDE..=MAX_LONGITUDE).contains(&v))
            .unwrap_or(false);
    if !valid {
        // PY error format: lat first, then lon (message reads "lat,lon" but
        // the actual printed values are {lat},{lon} — verified live).
        return Err(RedisError::GeoInvalidPair {
            lat: String::from_utf8_lossy(&lat).into_owned(),
            lon: String::from_utf8_lossy(&lon).into_owned(),
        });
    }
    let (lon_v, lat_v) = (lon_v.unwrap(), lat_v.unwrap());

    let key = msg[1].clone();
    if !matches!(store.get(&key), Some(Entry::Geo(_))) {
        store.insert(key.clone(), geo_record());
    }
    let score = encode_geohash(lat_v, lon_v);
    let score_bytes = Bytes::from(score.to_string());
    // Delegate to ZADD with the synthesized [GEOADD, key, score, member]:
    zadd(
        &[msg[0].clone(), key, score_bytes, member],
        store,
    )
}

// ─────────────────────────────────────────────────────────────── GEOPOS ──

/// `GEOPOS key member [member...]` → `*N` rows: `[lon, lat]` arrays or `*-1`.
///
/// PY: `handler._handle_geo_command` shapes the result with multi_hints —
/// present members become `([str(lon), str(lat)], None)`, missing ones
/// `(empty, "nil")` → `*-1`.
pub fn geopos(msg: &[Bytes], store: &Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("GEOPOS: missing key".into()))?;
    let members: Vec<Bytes> = msg.iter().skip(2).cloned().collect();

    // Missing key → all rows are nil (PY: res.append([]) per member … wait:
    // PY appends [] and the handler turns 0-length rows into nil rows).
    if !matches!(store.get(&key), Some(Entry::Geo(_)) | Some(Entry::ZSet(_))) {
        return Ok((
            vec![],
            Out::ArrayHints(
                members
                    .iter()
                    .map(|_| (Out::NilArray, Hint::None))
                    .collect(),
            ),
        ));
    }

    let mut rows: Vec<(Out, Hint)> = Vec::new();
    for member in &members {
        // PY: zscore([cmd, key, member]) — returns raw score bytes.
        let score = match zscore(
            &[msg[0].clone(), key.clone(), member.clone()],
            store,
        ) {
            Ok((_, Out::Bulk(b))) => b,
            _ => Bytes::new(),
        };
        if score.is_empty() {
            rows.push((Out::NilArray, Hint::None));
        } else {
            let hash: i64 = std::str::from_utf8(&score)
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(0);
            let (lat, lon) = decode_geohash(hash);
            // Live-verified: lon first, both as bulk strings via Python str().
            rows.push((
                Out::Array(vec![
                    Out::bulk_str(&crate::resp::encoder::format_double(lon)),
                    Out::bulk_str(&crate::resp::encoder::format_double(lat)),
                ]),
                Hint::None,
            ));
        }
    }
    Ok((vec![], Out::ArrayHints(rows)))
}

// ────────────────────────────────────────────────────────────── GEODIST ──

/// `GEODIST key m1 m2` → bulk string of the haversine distance.
///
/// PY: `str(round(haversine(...), 4))` — e.g. `342135.9351`. Python's str()
/// of an integer-valued float appends `.0` (see `format_double`).
pub fn geodist(msg: &[Bytes], store: &Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("GEODIST: missing key".into()))?;
    let m1 = msg
        .get(2)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("GEODIST: missing member1".into()))?;
    let m2 = msg
        .get(3)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("GEODIST: missing member2".into()))?;

    let pos1 = position_of(store, &msg[0], &key, &m1)?;
    let pos2 = position_of(store, &msg[0], &key, &m2)?;
    let (lat1, lon1) = pos1;
    let (lat2, lon2) = pos2;
    let d = haversine(lat1, lon1, lat2, lon2);
    // PY: str(round(d, 4)) — round to 4 decimals then Python-float-format.
    let rounded = format!("{:.4}", d);
    let val: f64 = rounded.parse().unwrap_or(d);
    Ok((vec![], Out::bulk_str(&crate::resp::encoder::format_double(val))))
}

/// Score bytes → (lat, lon). PY: decode(int(score)).
fn position_of(
    store: &Store,
    cmd: &Bytes,
    key: &Bytes,
    member: &Bytes,
) -> CmdResult<(f64, f64)> {
    let (_, out) = zscore(&[cmd.clone(), key.clone(), member.clone()], store)?;
    let hash: i64 = match out {
        Out::Bulk(b) => std::str::from_utf8(&b)
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0),
        _ => 0,
    };
    Ok(decode_geohash(hash))
}

// ──────────────────────────────────────────────────────────── GEOSEARCH ──

/// `GEOSEARCH key FROMLONLAT lon lat BYRADIUS dist [unit]` → members within
/// `dist` of (lon, lat).
///
/// PY: fixed argument positions — msg[3]=lon, msg[4]=lat, msg[6]=dist — and
/// **ignores the unit**. We reproduce that exactly.
pub fn geosearch(msg: &[Bytes], store: &Store) -> CmdResult<(Touched, Out)> {
    let key = msg
        .get(1)
        .cloned()
        .ok_or_else(|| RedisError::Fatal("GEOSEARCH: missing key".into()))?;
    let lon1 = parse_f64(
        msg.get(3)
            .ok_or_else(|| RedisError::Fatal("GEOSEARCH: missing lon".into()))?,
    )?;
    let lat1 = parse_f64(
        msg.get(4)
            .ok_or_else(|| RedisError::Fatal("GEOSEARCH: missing lat".into()))?,
    )?;
    let dist = parse_f64(
        msg.get(6)
            .ok_or_else(|| RedisError::Fatal("GEOSEARCH: missing dist".into()))?,
    )?;

    let data = match store.get(&key) {
        Some(Entry::Geo(d)) | Some(Entry::ZSet(d)) => d,
        // PY: kv[key][VALUE] on a missing key → KeyError → fatal.
        None => return Err(RedisError::Fatal("KeyError: key not found".into())),
        Some(_) => return Err(RedisError::Fatal("KeyError: key not found".into())),
    };

    let mut res: Vec<Out> = Vec::new();
    // PY iterates `kv[key][VALUE]` (the member set) — order is the set's
    // iteration order; we iterate the scored list instead, which preserves
    // insertion order (close enough: nothing asserts the order).
    for scored in &data.scored {
        let (_, out) = zscore(&[msg[0].clone(), key.clone(), scored.member.clone()], store)?;
        if matches!(out, Out::Bulk(_)) {
            let (lat2, lon2) = position_of(store, &msg[0], &key, &scored.member)?;
            if haversine(lat1, lon1, lat2, lon2) <= dist {
                res.push(Out::Bulk(scored.member.clone()));
            }
        }
    }
    Ok((vec![], Out::Array(res)))
}

// ─────────────────────────────────────────────────── geohash math ────────

/// (lat, lon) → interleaved 52-bit geohash integer.
///
/// PY: `encode()` — normalizes each axis to a 26-bit grid number and
/// interleaves (lat at even bit positions, lon at odd via the `y << 1`).
pub fn encode_geohash(latitude: f64, longitude: f64) -> i64 {
    let norm_lat = (2f64.powi(26) * (latitude - MIN_LATITUDE) / LATITUDE_RANGE) as i64;
    let norm_lon = (2f64.powi(26) * (longitude - MIN_LONGITUDE) / LONGITUDE_RANGE) as i64;
    interleave(norm_lat, norm_lon)
}

fn interleave(x: i64, y: i64) -> i64 {
    let x = spread_int32_to_int64(x);
    let y = spread_int32_to_int64(y);
    x | (y << 1)
}

/// Spread a 32-bit value so its bits occupy even positions of a 64-bit word.
/// PY: `spread_int32_to_int64` (the classic Morton-code bit trick).
fn spread_int32_to_int64(mut v: i64) -> i64 {
    v &= 0xFFFF_FFFF;
    v = (v | (v << 16)) & 0x0000_FFFF_0000_FFFF;
    v = (v | (v << 8)) & 0x00FF_00FF_00FF_00FF;
    v = (v | (v << 4)) & 0x0F0F_0F0F_0F0F_0F0F;
    v = (v | (v << 2)) & 0x3333_3333_3333_3333;
    v = (v | (v << 1)) & 0x5555_5555_5555_5555;
    v
}

/// Geohash → (lat, lon) — the *center* of the grid cell.
/// PY: `decode()` + `convert_grid_numbers_to_coordinates`.
pub fn decode_geohash(code: i64) -> (f64, f64) {
    let y = code >> 1;
    let x = code;
    let grid_lat = compact_int64_to_int32(x);
    let grid_lon = compact_int64_to_int32(y);

    let grid_lat_min = MIN_LATITUDE + LATITUDE_RANGE * (grid_lat as f64) / (2f64.powi(26));
    let grid_lat_max = MIN_LATITUDE + LATITUDE_RANGE * ((grid_lat + 1) as f64) / (2f64.powi(26));
    let grid_lon_min = MIN_LONGITUDE + LONGITUDE_RANGE * (grid_lon as f64) / (2f64.powi(26));
    let grid_lon_max = MIN_LONGITUDE + LONGITUDE_RANGE * ((grid_lon + 1) as f64) / (2f64.powi(26));

    (
        (grid_lat_min + grid_lat_max) / 2.0,
        (grid_lon_min + grid_lon_max) / 2.0,
    )
}

fn compact_int64_to_int32(mut v: i64) -> i64 {
    v &= 0x5555_5555_5555_5555;
    v = (v | (v >> 1)) & 0x3333_3333_3333_3333;
    v = (v | (v >> 2)) & 0x0F0F_0F0F_0F0F_0F0F;
    v = (v | (v >> 4)) & 0x00FF_00FF_00FF_00FF;
    v = (v | (v >> 8)) & 0x0000_FFFF_0000_FFFF;
    v = (v | (v >> 16)) & 0x0000_0000_FFFF_FFFF;
    v
}

/// Haversine distance with the Python implementation's Earth radius.
/// PY: `R = 6372797.560856` (meters).
pub fn haversine(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let r = 6372797.560856;
    let d_lat = (lat2 - lat1).to_radians();
    let d_lon = (lon2 - lon1).to_radians();
    let lat1 = lat1.to_radians();
    let lat2 = lat2.to_radians();

    let a = (d_lat / 2.0).sin().powi(2)
        + lat1.cos() * lat2.cos() * (d_lon / 2.0).sin().powi(2);
    let c = 2.0 * a.sqrt().asin();
    r * c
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
    fn geohash_encode_decode_roundtrip() {
        // London: encode → decode lands within the grid-cell tolerance
        // (~1e-6 degrees for 26-bit precision).
        let hash = encode_geohash(51.506479, -0.0884948);
        let (lat, lon) = decode_geohash(hash);
        assert!((lat - 51.506479).abs() < 1e-5, "lat={lat}");
        assert!((lon - (-0.0884948)).abs() < 1e-5, "lon={lon}");
    }

    #[test]
    fn geoadd_stores_geohash_score() {
        let mut s = Store::new();
        let (touched, r) = geoadd(
            &cmd(&["GEOADD", "g", "-0.0884948", "51.506479", "London"]),
            &mut s,
        )
        .unwrap();
        assert_eq!(r, Out::Int(1));
        assert_eq!(touched.len(), 1);
        // Score = geohash of the coordinates:
        let (_, score) = zscore(&cmd(&["ZSCORE", "g", "London"]), &s).unwrap();
        if let Out::Bulk(b) = score {
            let expected = encode_geohash(51.506479, -0.0884948);
            assert_eq!(b, Bytes::from(expected.to_string()));
        } else {
            panic!("expected bulk score");
        }
    }

    #[test]
    fn geoadd_rejects_out_of_range() {
        let mut s = Store::new();
        let e = geoadd(&cmd(&["GEOADD", "g", "999", "48.8", "Bad"]), &mut s).unwrap_err();
        // Live-verified error text: lat then lon.
        assert_eq!(
            e.message(),
            "ERR invalid longitude,latitude pair 48.8,999"
        );
    }

    #[test]
    fn geopos_london_matches_python_output() {
        // Live-verified against the Python server:
        // GEOPOS → *2 $20 -0.08849412202835083 $17 51.50647814139934
        let mut s = Store::new();
        geoadd(&cmd(&["GEOADD", "g", "-0.0884948", "51.506479", "London"]), &mut s).unwrap();
        let (_, r) = geopos(&cmd(&["GEOPOS", "g", "London"]), &s).unwrap();
        if let Out::ArrayHints(rows) = r {
            assert_eq!(rows.len(), 1);
            if let (Out::Array(vals), _) = &rows[0] {
                assert_eq!(vals[0], Out::bulk_str("-0.08849412202835083"));
                assert_eq!(vals[1], Out::bulk_str("51.50647814139934"));
            } else {
                panic!("expected coordinate array");
            }
        } else {
            panic!("expected ArrayHints");
        }
    }

    #[test]
    fn geodist_matches_python_haversine() {
        // Live-verified: London→Paris → $11 342135.9351
        let mut s = Store::new();
        geoadd(&cmd(&["GEOADD", "g", "-0.0884948", "51.506479", "London"]), &mut s).unwrap();
        geoadd(&cmd(&["GEOADD", "g", "2.352222", "48.856614", "Paris"]), &mut s).unwrap();
        let (_, r) = geodist(&cmd(&["GEODIST", "g", "London", "Paris"]), &s).unwrap();
        assert_eq!(r, Out::bulk_str("342135.9351"));
    }

    #[test]
    fn geosearch_finds_paris_within_500km() {
        let mut s = Store::new();
        geoadd(&cmd(&["GEOADD", "g", "-0.0884948", "51.506479", "London"]), &mut s).unwrap();
        geoadd(&cmd(&["GEOADD", "g", "2.352222", "48.856614", "Paris"]), &mut s).unwrap();
        let (_, r) = geosearch(
            &cmd(&["GEOSEARCH", "g", "FROMLONLAT", "2.352222", "48.856614", "BYRADIUS", "500", "km"]),
            &s,
        )
        .unwrap();
        if let Out::Array(members) = r {
            assert_eq!(members, vec![Out::bulk_str("Paris")]);
        } else {
            panic!("expected array");
        }
    }
}