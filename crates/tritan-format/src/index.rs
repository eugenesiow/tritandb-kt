//! Segment index files and the in-memory block index.
//!
//! One immutable index file is written when a segment is sealed. It lists every block's
//! location and its meta (header, column descriptors and summaries, copied verbatim from the
//! block), so most aggregate queries are answered from the index without touching the segment.
//! The index is redundant: [`rebuild`] regenerates it from the segment alone.
//!
//! ```text
//! magic "TRIX", version u16 (1), flags u16 (0), n_entries u32
//! per entry: file_id u32, offset u64, meta_len u32, meta (see `block::BlockMeta`)
//! CRC32C u32 of every preceding byte
//! ```

use crate::block::BlockMeta;
use crate::io::Io;
use crate::segment::{ScanReport, SegmentReader};
use crate::{Cursor, FormatError, Result, crc32c};
use std::collections::HashMap;
use std::path::Path;

/// Index file magic number.
pub const MAGIC: [u8; 4] = *b"TRIX";
/// Current index format version.
pub const VERSION: u16 = 1;

/// File name of the index for segment `file_id`.
pub fn file_name(file_id: u32) -> String {
    format!("seg-{file_id:08}.tix")
}

/// Location and meta of one block.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexEntry {
    /// Segment file id.
    pub file_id: u32,
    /// Byte offset of the block in the segment.
    pub offset: u64,
    /// Block header, column descriptors and summaries.
    pub meta: BlockMeta,
}

/// Encodes an index file body for `entries`.
pub fn encode(entries: &[IndexEntry]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    let n = u32::try_from(entries.len())
        .map_err(|_| FormatError::Invalid("too many index entries".into()))?;
    out.extend_from_slice(&n.to_le_bytes());
    for e in entries {
        out.extend_from_slice(&e.file_id.to_le_bytes());
        out.extend_from_slice(&e.offset.to_le_bytes());
        out.extend_from_slice(&(e.meta.encoded_len() as u32).to_le_bytes());
        e.meta.encode(&mut out);
    }
    let crc = crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

/// Decodes an index file body, verifying its CRC and every entry.
pub fn decode(bytes: &[u8]) -> Result<Vec<IndexEntry>> {
    if bytes.len() < 16 {
        return Err(FormatError::Corrupt("index: too short"));
    }
    let (body, crc) = bytes.split_at(bytes.len() - 4);
    if crc32c(body).to_le_bytes() != crc {
        return Err(FormatError::Corrupt("index: CRC mismatch"));
    }
    let mut c = Cursor::new(body);
    if c.take(4)? != MAGIC || c.u16()? != VERSION || c.u16()? != 0 {
        return Err(FormatError::Corrupt("index: bad magic, version or flags"));
    }
    let n = c.u32()? as usize;
    let mut entries = Vec::with_capacity(n.min(body.len() / 60));
    for _ in 0..n {
        let file_id = c.u32()?;
        let offset = c.u64()?;
        let meta_len = c.u32()? as usize;
        let meta = BlockMeta::decode(c.take(meta_len)?)?;
        if meta.encoded_len() != meta_len {
            return Err(FormatError::Corrupt("index: meta length mismatch"));
        }
        entries.push(IndexEntry {
            file_id,
            offset,
            meta,
        });
    }
    if c.position() != body.len() {
        return Err(FormatError::Corrupt("index: trailing bytes"));
    }
    Ok(entries)
}

/// Writes an index file atomically (temp file, fsync, rename, directory fsync).
pub fn write(io: &impl Io, path: &Path, entries: &[IndexEntry]) -> Result<()> {
    Ok(io.write_atomic(path, &encode(entries)?)?)
}

/// Reads and verifies an index file.
pub fn read(io: &impl Io, path: &Path) -> Result<Vec<IndexEntry>> {
    decode(&io.read(path)?)
}

/// Rebuilds a segment's index by scanning the segment.
pub fn rebuild<I: Io>(io: &I, segment: &Path) -> Result<ScanReport> {
    SegmentReader::open(io, segment)?.scan()
}

/// Per-series list of blocks sorted by `t_min`, with a running maximum of `t_max` so that a
/// time-range lookup is a binary search even when blocks overlap (late-data overlays).
#[derive(Debug, Default, Clone)]
struct SeriesBlocks {
    entries: Vec<IndexEntry>,
    prefix_max_t: Vec<i64>,
}

impl SeriesBlocks {
    fn rebuild_prefix(&mut self, from: usize) {
        self.prefix_max_t.truncate(from);
        let mut running = if from == 0 {
            i64::MIN
        } else {
            self.prefix_max_t[from - 1]
        };
        for e in &self.entries[from..] {
            running = running.max(e.meta.t_max);
            self.prefix_max_t.push(running);
        }
    }
}

/// In-memory block index over any number of segments.
#[derive(Debug, Default, Clone)]
pub struct BlockIndex {
    series: HashMap<u64, SeriesBlocks>,
    len: usize,
}

impl BlockIndex {
    /// Creates an empty index.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds entries (any order).
    pub fn extend(&mut self, entries: impl IntoIterator<Item = IndexEntry>) {
        let mut touched: HashMap<u64, usize> = HashMap::new();
        for e in entries {
            let s = self.series.entry(e.meta.series_id).or_default();
            let at = s.entries.partition_point(|x| key(x) <= key(&e));
            let first = touched.entry(e.meta.series_id).or_insert(at);
            *first = (*first).min(at);
            s.entries.insert(at, e);
            self.len += 1;
        }
        for (id, from) in touched {
            if let Some(s) = self.series.get_mut(&id) {
                s.rebuild_prefix(from);
            }
        }
    }

    /// Keeps only the entries for which `keep` returns true.
    pub fn retain(&mut self, mut keep: impl FnMut(&IndexEntry) -> bool) {
        self.series.retain(|_, s| {
            let before = s.entries.len();
            s.entries.retain(&mut keep);
            if s.entries.len() != before {
                s.rebuild_prefix(0);
            }
            !s.entries.is_empty()
        });
        self.len = self.series.values().map(|s| s.entries.len()).sum();
    }

    /// Number of blocks.
    pub fn len(&self) -> usize {
        self.len
    }

    /// True if the index is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Series ids present in the index (unordered).
    pub fn series_ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.series.keys().copied()
    }

    /// All blocks of `series_id` in `t_min` order.
    pub fn blocks(&self, series_id: u64) -> &[IndexEntry] {
        self.series.get(&series_id).map_or(&[], |s| &s.entries)
    }

    /// Blocks of `series_id` whose time range intersects `[t0, t1]` (inclusive), in `t_min`
    /// order. Cost: O(log n + blocks scanned).
    pub fn query(
        &self,
        series_id: u64,
        t0: i64,
        t1: i64,
    ) -> impl Iterator<Item = &IndexEntry> + '_ {
        let (entries, start) = match self.series.get(&series_id) {
            Some(s) => (
                s.entries.as_slice(),
                s.prefix_max_t.partition_point(|&m| m < t0),
            ),
            None => (&[][..], 0),
        };
        entries[start..]
            .iter()
            .take_while(move |e| e.meta.t_min <= t1)
            .filter(move |e| e.meta.t_max >= t0)
    }
}

fn key(e: &IndexEntry) -> (i64, i64, u32, u64) {
    (e.meta.t_min, e.meta.t_max, e.file_id, e.offset)
}
