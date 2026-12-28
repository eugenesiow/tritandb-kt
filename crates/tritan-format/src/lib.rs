//! TritanDB on-disk formats.
//!
//! | Module | File | Purpose |
//! |---|---|---|
//! | [`block`] | — | Columnar block: one series' rows over a time range. A shared timestamp stream plus N typed field streams in 1024-value codec vectors, per-field [`summary`] statistics, CRC32C. Self-describing. |
//! | [`segment`] | `seg-NNNNNNNN.tsb` | Append-only file of blocks from many series, read with `pread`. A scan rebuilds the index, skips corrupt blocks and finds a torn tail. |
//! | [`index`] | `seg-NNNNNNNN.tix` | Immutable block directory for one segment: every block's header and summaries. Loaded into a [`index::BlockIndex`] for time-range lookup. |
//! | [`manifest`] | `MANIFEST` | The live file set, replaced atomically (write temp, fsync, rename, fsync dir). |
//! | [`cache`] | — | Bounded LRU cache of decoded blocks. |
//!
//! Every structure starts with a magic number and format version and ends with a CRC32C.
//! Decoders never panic on malformed input; they return [`FormatError`]. Multi-byte integers are
//! little-endian. Design notes: `wiki/synthesis/lightweight-tsdb-blueprint.md` §3 and §5.

pub mod block;
pub mod cache;
pub mod index;
pub mod manifest;
pub mod segment;
pub mod summary;

pub use block::{Block, BlockMeta, Column, ColumnMeta, ColumnType, Values};
pub use summary::{Stats, Summary};

use std::{fmt, fs, io, path::Path};
use tritan_codec::DecodeError;

/// Error type for every reader and writer in this crate.
#[derive(Debug)]
pub enum FormatError {
    /// Underlying I/O failure.
    Io(io::Error),
    /// A codec vector failed to decode.
    Codec(DecodeError),
    /// On-disk data violates the format (bad magic, CRC mismatch, out-of-range field…).
    Corrupt(&'static str),
    /// The caller supplied invalid input to an encoder (unsorted timestamps, length mismatch…).
    Invalid(String),
}

impl fmt::Display for FormatError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FormatError::Io(e) => write!(f, "I/O error: {e}"),
            FormatError::Codec(e) => write!(f, "codec error: {e}"),
            FormatError::Corrupt(why) => write!(f, "corrupt data: {why}"),
            FormatError::Invalid(why) => write!(f, "invalid input: {why}"),
        }
    }
}

impl std::error::Error for FormatError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            FormatError::Io(e) => Some(e),
            FormatError::Codec(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for FormatError {
    fn from(e: io::Error) -> Self {
        FormatError::Io(e)
    }
}

impl From<DecodeError> for FormatError {
    fn from(e: DecodeError) -> Self {
        match e {
            DecodeError::UnexpectedEof => FormatError::Corrupt("truncated codec vector"),
            e => FormatError::Codec(e),
        }
    }
}

/// Result alias for this crate.
pub type Result<T> = core::result::Result<T, FormatError>;

/// CRC32C (Castagnoli), hardware-accelerated on x86_64 (SSE 4.2) and aarch64.
pub(crate) fn crc32c(data: &[u8]) -> u32 {
    crc32c::crc32c(data)
}

/// Writes `bytes` to `path` atomically: write `path.tmp`, fsync it, rename over `path`, then
/// fsync the directory so the rename itself is durable.
pub(crate) fn write_file_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use io::Write;
    let tmp = path.with_extension("tmp");
    {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    sync_dir(path.parent().unwrap_or(Path::new(".")))
}

/// Fsyncs a directory so that entries created, renamed or removed in it are durable.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        fs::File::open(if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        })?
        .sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = dir; // directory fsync is not available on this platform; rename is atomic
        Ok(())
    }
}

/// Bounds-checked little-endian cursor. Every read is checked; it cannot panic.
pub(crate) struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }
    pub(crate) fn position(&self) -> usize {
        self.pos
    }
    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or(FormatError::Corrupt("length overflow"))?;
        let s = self
            .data
            .get(self.pos..end)
            .ok_or(FormatError::Corrupt("truncated"))?;
        self.pos = end;
        Ok(s)
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut a = [0u8; N];
        a.copy_from_slice(self.take(N)?);
        Ok(a)
    }
    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.array::<1>()?[0])
    }
    pub(crate) fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }
    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }
    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }
    pub(crate) fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.array()?))
    }
    pub(crate) fn i128(&mut self) -> Result<i128> {
        Ok(i128::from_le_bytes(self.array()?))
    }
    pub(crate) fn f64(&mut self) -> Result<f64> {
        Ok(f64::from_bits(self.u64()?))
    }
}
