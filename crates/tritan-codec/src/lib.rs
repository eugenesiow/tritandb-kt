//! Time-series codecs for TritanDB.
//!
//! Every codec is a small streaming state machine that writes to a [`BitWriter`] and reads from a
//! [`BitReader`]. Codecs share one writer when they are interleaved (the legacy row-major "flat
//! chunk", see [`legacy`]), or use one writer each for a columnar layout.
//!
//! | Module | Codec | Wiki |
//! |---|---|---|
//! | [`bits`] | MSB-first bit I/O | — |
//! | [`dod`] | Delta-of-delta timestamps (TritanDB bucket scheme) | `wiki/concepts/timestamp-compression.md` |
//! | [`gorilla`] | Gorilla XOR doubles (TritanDB variant) | `wiki/concepts/gorilla-xor-compression.md` |
//! | [`legacy`] | Byte-exact Kotlin `CompressorFlatChunk` blocks and `.idx` files | `wiki/synthesis/tritandb-code-map.md` |
//!
//! Decoders never panic on malformed input; they return [`DecodeError`].

pub mod bits;
pub mod dod;
pub mod gorilla;
pub mod legacy;

pub use bits::{BitReader, BitWriter};
pub use dod::{DodDecoder, DodEncoder};
pub use gorilla::{GorillaDecoder, GorillaEncoder};

use core::fmt;

/// Error returned by every decoder in this crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    /// The input ended before the value was complete.
    UnexpectedEof,
    /// The input is structurally invalid; the message names the violated invariant.
    Corrupt(&'static str),
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecodeError::UnexpectedEof => f.write_str("unexpected end of input"),
            DecodeError::Corrupt(why) => write!(f, "corrupt input: {why}"),
        }
    }
}

impl std::error::Error for DecodeError {}

/// Result alias for decoders.
pub type Result<T> = core::result::Result<T, DecodeError>;
