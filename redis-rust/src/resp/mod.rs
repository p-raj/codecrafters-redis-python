//! # RESP (REdis Serialization Protocol) types, decoder, and encoder.
//!
//! Port of `app/resp.py`.
//!
//! ## Educational overview
//!
//! Clients and Redis servers exchange *messages* over TCP. A message starts
//! with a one-byte type marker:
//!
//! | Marker | Type        | Example            |
//! |--------|-------------|--------------------|
//! | `+`    | simple string | `+OK\r\n`        |
//! | `-`    | error       | `-ERR ...\r\n`     |
//! | `:`    | integer     | `:42\r\n`          |
//! | `$`    | bulk string | `$5\r\nhello\r\n`   |
//! | `*`    | array       | `*2\r\n...`        |
//! | `%`    | map (RESP3) | `%2\r\n...`        |
//! | `_`    | null (RESP3)| `_\r\n`            |
//! | `#`    | bool (RESP3)| `#t\r\n`           |
//! | `,`    | double (RESP3) | `,3.14\r\n`     |
//! | `(`    | big number  | `(123\r\n`         |
//!
//! This server (like the Python one) speaks RESP mostly as RESP2 with a few
//! RESP3 encodings, and — crucially — reuses the bulk-string parser to slurp
//! **raw RDB binaries** that don't end with CRLF (see [`decoder::Decoder`]).

pub mod decoder;
pub mod encoder;

pub use decoder::{Decoder, RespIn};
pub use encoder::{encode, encode_with_hint, Hint, Out};