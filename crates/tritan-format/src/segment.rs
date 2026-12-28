//! Segment files: append-only sequences of blocks from many series.
//!
//! ```text
//! header (16 bytes): magic "TRSG", version u16 (1), flags u16 (0), file_id u32,
//!                    CRC32C u32 of the preceding 12 bytes
//! blocks:            encoded blocks back to back (see `block`); each carries its own length and CRC
//! ```
//!
//! Reads use positional I/O (`pread`) rather than `mmap`, so memory use stays predictable and an
//! I/O error is a `Result`, not a `SIGBUS` (`wiki/concepts/mmap-pitfalls.md`).
//!
//! [`SegmentReader::scan`] walks a segment without its index. It verifies every block, skips
//! corrupt regions by searching for the next valid block, and reports the end of the last good
//! block. Everything after that point holds no valid block (a torn tail after a crash), so
//! truncating there is safe.

use crate::block::{self, Block, BlockMeta, MAGIC as BLOCK_MAGIC, MAX_BLOCK_LEN, MIN_BLOCK_LEN};
use crate::index::IndexEntry;
use crate::io::{Io, IoFile};
use crate::{FormatError, Result, crc32c};
use std::io;
use std::ops::Range;
use std::path::Path;

/// Segment magic number.
pub const MAGIC: [u8; 4] = *b"TRSG";
/// Current segment format version.
pub const VERSION: u16 = 1;
/// Segment header length.
pub const HEADER_LEN: u64 = 16;

/// File name of segment `file_id`.
pub fn file_name(file_id: u32) -> String {
    format!("seg-{file_id:08}.tsb")
}

fn encode_header(file_id: u32) -> [u8; HEADER_LEN as usize] {
    let mut h = [0u8; HEADER_LEN as usize];
    h[..4].copy_from_slice(&MAGIC);
    h[4..6].copy_from_slice(&VERSION.to_le_bytes());
    h[8..12].copy_from_slice(&file_id.to_le_bytes());
    let crc = crc32c(&h[..12]);
    h[12..].copy_from_slice(&crc.to_le_bytes());
    h
}

fn decode_header(h: &[u8; HEADER_LEN as usize]) -> Result<u32> {
    if h[..4] != MAGIC || crc32c(&h[..12]).to_le_bytes() != h[12..16] {
        return Err(FormatError::Corrupt("segment: bad header"));
    }
    if u16::from_le_bytes([h[4], h[5]]) != VERSION || h[6..8] != [0, 0] {
        return Err(FormatError::Corrupt(
            "segment: unsupported version or flags",
        ));
    }
    Ok(u32::from_le_bytes([h[8], h[9], h[10], h[11]]))
}

/// Appends blocks to a new segment file.
///
/// After any I/O error the writer is poisoned and refuses further writes: the file's tail is in
/// an unknown state, so the caller must recover from its WAL (`wiki/concepts/fsync-and-durability.md`).
#[derive(Debug)]
pub struct SegmentWriter<F: IoFile> {
    file: F,
    file_id: u32,
    offset: u64,
    entries: Vec<IndexEntry>,
    buf: Vec<u8>,
    poisoned: bool,
}

impl<F: IoFile> SegmentWriter<F> {
    /// Creates a new segment at `path`. Fails if the file already exists. The file's directory
    /// entry is durable only after the caller syncs the directory.
    pub fn create<I: Io<File = F>>(io: &I, path: &Path, file_id: u32) -> Result<Self> {
        let file = io.create_new(path)?;
        file.write_all_at(&encode_header(file_id), 0)?;
        Ok(SegmentWriter {
            file,
            file_id,
            offset: HEADER_LEN,
            entries: Vec::new(),
            buf: Vec::new(),
            poisoned: false,
        })
    }

    fn guard<T>(&mut self, r: io::Result<T>) -> Result<T> {
        r.map_err(|e| {
            self.poisoned = true;
            FormatError::Io(e)
        })
    }

    fn check(&self) -> Result<()> {
        if self.poisoned {
            return Err(FormatError::Io(io::Error::other(
                "segment writer poisoned by an earlier I/O error",
            )));
        }
        Ok(())
    }

    /// Encodes and appends `block`. Returns its index entry. The block is durable only after
    /// [`sync`](Self::sync) or [`finish`](Self::finish).
    pub fn append(&mut self, block: &Block) -> Result<IndexEntry> {
        self.check()?;
        self.buf.clear();
        let meta = block.encode(&mut self.buf)?;
        let r = self.file.write_all_at(&self.buf, self.offset);
        self.guard(r)?;
        let entry = IndexEntry {
            file_id: self.file_id,
            offset: self.offset,
            meta,
        };
        self.offset += u64::from(entry.meta.total_len);
        self.entries.push(entry.clone());
        Ok(entry)
    }

    /// Bytes written so far, including the header.
    pub fn len(&self) -> u64 {
        self.offset
    }

    /// True if no block has been appended.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Index entries of the blocks appended so far.
    pub fn entries(&self) -> &[IndexEntry] {
        &self.entries
    }

    /// Makes every appended block durable (`fdatasync`).
    pub fn sync(&mut self) -> Result<()> {
        self.check()?;
        let r = self.file.sync_data();
        self.guard(r)
    }

    /// Syncs the file and returns the index entries of all blocks.
    pub fn finish(mut self) -> Result<Vec<IndexEntry>> {
        self.check()?;
        let r = self.file.sync_data();
        self.guard(r)?;
        Ok(self.entries)
    }
}

/// Result of scanning a segment without its index.
#[derive(Debug, Clone, PartialEq)]
pub struct ScanReport {
    /// Every valid block, in file order.
    pub entries: Vec<IndexEntry>,
    /// Byte ranges between valid blocks that failed verification and were skipped.
    pub corrupt: Vec<Range<u64>>,
    /// End of the last valid block (or of the header). No valid block lies beyond it.
    pub valid_len: u64,
    /// File length when scanned.
    pub file_len: u64,
}

impl ScanReport {
    /// True when bytes after the last valid block exist (e.g. a torn write after a crash).
    pub fn has_torn_tail(&self) -> bool {
        self.valid_len < self.file_len
    }
}

/// Reads blocks from a segment file with positional I/O. `&self` methods are thread-safe.
#[derive(Debug)]
pub struct SegmentReader<F: IoFile> {
    file: F,
    file_id: u32,
    len: u64,
}

impl<F: IoFile> SegmentReader<F> {
    /// Opens a segment and verifies its header.
    pub fn open<I: Io<File = F>>(io: &I, path: &Path) -> Result<Self> {
        Self::from_file(io.open(path)?)
    }

    /// Wraps an open segment file and verifies its header. The reader sees the file length at
    /// this point; [`refresh_len`](Self::refresh_len) picks up later appends.
    pub fn from_file(file: F) -> Result<Self> {
        let len = file.len()?;
        let mut h = [0u8; HEADER_LEN as usize];
        file.read_exact_at(&mut h, 0).map_err(|e| match e.kind() {
            std::io::ErrorKind::UnexpectedEof => FormatError::Corrupt("segment: truncated header"),
            _ => FormatError::Io(e),
        })?;
        let file_id = decode_header(&h)?;
        Ok(SegmentReader { file, file_id, len })
    }

    /// Re-reads the file length (for a segment that is still being appended to).
    pub fn refresh_len(&mut self) -> Result<()> {
        self.len = self.file.len()?;
        Ok(())
    }

    /// The segment's file id.
    pub fn file_id(&self) -> u32 {
        self.file_id
    }

    /// File length in bytes.
    pub fn len(&self) -> u64 {
        self.len
    }

    /// True if the segment holds only its header.
    pub fn is_empty(&self) -> bool {
        self.len <= HEADER_LEN
    }

    /// Reads and verifies the raw bytes of the block at `offset` with length `len`.
    pub fn read_raw(&self, offset: u64, len: u32) -> Result<Vec<u8>> {
        if offset < HEADER_LEN
            || !(MIN_BLOCK_LEN..=MAX_BLOCK_LEN).contains(&len)
            || offset + u64::from(len) > self.len
        {
            return Err(FormatError::Corrupt("segment: block location out of range"));
        }
        let mut buf = vec![0u8; len as usize];
        self.file.read_exact_at(&mut buf, offset)?;
        block::verify(&buf)?;
        Ok(buf)
    }

    /// Reads and decodes the block described by `entry`, materialising only `fields`
    /// (`None` = all).
    pub fn read_block(&self, entry: &IndexEntry, fields: Option<&[u16]>) -> Result<Block> {
        if entry.file_id != self.file_id {
            return Err(FormatError::Invalid(format!(
                "entry is for file {} not {}",
                entry.file_id, self.file_id
            )));
        }
        let raw = self.read_raw(entry.offset, entry.meta.total_len)?;
        let block = Block::decode_projected(&raw, fields)?;
        if block.series_id != entry.meta.series_id {
            return Err(FormatError::Corrupt(
                "segment: block does not match its index entry",
            ));
        }
        Ok(block)
    }

    /// Tries to read a valid block at `offset`; `Ok(None)` if none starts there.
    fn try_block_at(&self, offset: u64) -> Result<Option<BlockMeta>> {
        let mut prefix = [0u8; 8];
        if offset + 8 > self.len {
            return Ok(None);
        }
        self.file.read_exact_at(&mut prefix, offset)?;
        let len = u32::from_le_bytes([prefix[4], prefix[5], prefix[6], prefix[7]]);
        if prefix[..4] != BLOCK_MAGIC
            || !(MIN_BLOCK_LEN..=MAX_BLOCK_LEN).contains(&len)
            || offset + u64::from(len) > self.len
        {
            return Ok(None);
        }
        let mut buf = vec![0u8; len as usize];
        self.file.read_exact_at(&mut buf, offset)?;
        Ok(block::verify(&buf).ok())
    }

    /// Offset of the next valid block strictly after `from`, if any.
    fn resync(&self, from: u64) -> Result<Option<(u64, BlockMeta)>> {
        const WINDOW: usize = 64 << 10;
        let mut pos = from;
        let mut buf = vec![0u8; WINDOW];
        while pos + 8 <= self.len {
            let n = (self.len - pos).min(WINDOW as u64) as usize;
            self.file.read_exact_at(&mut buf[..n], pos)?;
            for i in 0..n.saturating_sub(3) {
                if buf[i..i + 4] == BLOCK_MAGIC {
                    let at = pos + i as u64;
                    if let Some(meta) = self.try_block_at(at)? {
                        return Ok(Some((at, meta)));
                    }
                }
            }
            pos += (n as u64).saturating_sub(3).max(1); // overlap so a magic across windows is found
        }
        Ok(None)
    }

    /// Scans the whole segment without an index; see [`ScanReport`].
    pub fn scan(&self) -> Result<ScanReport> {
        let mut report = ScanReport {
            entries: Vec::new(),
            corrupt: Vec::new(),
            valid_len: HEADER_LEN,
            file_len: self.len,
        };
        let mut offset = HEADER_LEN;
        while offset < self.len {
            if let Some(meta) = self.try_block_at(offset)? {
                offset += u64::from(meta.total_len);
                report.valid_len = offset;
                report.entries.push(IndexEntry {
                    file_id: self.file_id,
                    offset: offset - u64::from(meta.total_len),
                    meta,
                });
                continue;
            }
            match self.resync(offset + 1)? {
                Some((at, _)) => {
                    report.corrupt.push(offset..at);
                    offset = at;
                }
                None => break, // the rest is a torn tail: no valid block follows
            }
        }
        Ok(report)
    }
}
