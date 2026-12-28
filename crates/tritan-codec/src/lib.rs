//! Time-series codecs for TritanDB.
//!
//! Two tiers, following `wiki/synthesis/compression-landscape.md`:
//!
//! | Tier | Data | Codec | Module |
//! |---|---|---|---|
//! | Head (streaming, tiny state per series) | timestamps | delta-of-delta | [`dod`] |
//! | | floats | Chimp | [`chimp`] |
//! | Sealed vectors (≤ 1024 values) | timestamps, integers | FOR / delta + FOR, FastLanes bit-packing | [`int`], [`bitpack`] |
//! | | floats | ALP, with an ALP-RD fallback | [`alp`] |
//!
//! Streaming codecs write to a [`BitWriter`] and read from a [`BitReader`]. Vector codecs append
//! self-describing bytes to a `Vec<u8>`, and their decoders return the number of bytes consumed,
//! so vectors can be concatenated.
//!
//! Decoders never panic on malformed input; they return [`DecodeError`]. After an error, discard
//! the decoder and its reader.

pub mod alp;
pub mod bitpack;
pub mod bits;
mod bytes;
pub mod chimp;
pub mod dod;
pub mod int;

pub use bits::{BitReader, BitWriter};
pub use chimp::{ChimpDecoder, ChimpEncoder};
pub use dod::{DodDecoder, DodEncoder};

use core::fmt;

/// Values per vector: the unit of encoding, bit-packing and SIMD.
pub const VECTOR_SIZE: usize = 1024;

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
