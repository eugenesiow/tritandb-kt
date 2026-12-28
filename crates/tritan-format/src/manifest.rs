//! The manifest: the authoritative list of live files of a database, and the WAL position they
//! cover.
//!
//! A file that is not in the manifest does not exist as far as readers are concerned, so a
//! crash between creating a file and publishing it leaves only garbage to delete, never
//! inconsistency. Every state change writes a complete new manifest with a higher generation
//! and atomically replaces the old one (write `MANIFEST.tmp`, fsync, rename, fsync the
//! directory). `wal_lsn` is the last WAL record whose effects the listed files contain:
//! recovery replays only later records, so data is never applied twice.
//!
//! ```text
//! magic "TRMF", version u16 (1), flags u16 (0), generation u64, wal_lsn u64,
//! partition_floor i32, n_files u32
//! per file: kind u8 (1 = segment, 2 = index, 3 = catalog), file_id u32, partition i32, len u64
//! CRC32C u32 of every preceding byte
//! ```

use crate::io::Io;
use crate::{Cursor, FormatError, Result, crc32c, index, segment};
use std::io as stdio;
use std::path::Path;

/// Manifest magic number.
pub const MAGIC: [u8; 4] = *b"TRMF";
/// Current manifest format version.
pub const VERSION: u16 = 1;
/// Manifest file name.
pub const FILE_NAME: &str = "MANIFEST";

const HEADER_LEN: usize = 32;
const ENTRY_LEN: usize = 17;

/// Kind of a live file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FileKind {
    /// Segment file (`seg-NNNNNNNN.tsb`), inside its partition directory.
    Segment = 1,
    /// Segment index file (`seg-NNNNNNNN.tix`), inside its partition directory.
    Index = 2,
    /// Catalog snapshot (`catalog-NNNNNNNN.cat`), in the database root.
    Catalog = 3,
}

/// One live file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileEntry {
    /// File kind.
    pub kind: FileKind,
    /// File id (unique per kind).
    pub file_id: u32,
    /// Partition: days since 1970-01-01 (UTC). 0 for catalog files.
    pub partition: i32,
    /// Committed length in bytes.
    pub len: u64,
}

impl FileEntry {
    /// The file's name (without its partition directory).
    pub fn file_name(&self) -> String {
        match self.kind {
            FileKind::Segment => segment::file_name(self.file_id),
            FileKind::Index => index::file_name(self.file_id),
            FileKind::Catalog => format!("catalog-{:08}.cat", self.file_id),
        }
    }
}

/// The live file set at one generation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Manifest {
    /// Monotonically increasing version of the file set.
    pub generation: u64,
    /// Last WAL record whose effects the listed files contain.
    pub wal_lsn: u64,
    /// Partitions below this day were dropped by retention; writes to them are refused.
    pub partition_floor: i32,
    /// Live files.
    pub files: Vec<FileEntry>,
}

impl Manifest {
    /// Encodes the manifest.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(HEADER_LEN + 4 + self.files.len() * ENTRY_LEN);
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&self.wal_lsn.to_le_bytes());
        out.extend_from_slice(&self.partition_floor.to_le_bytes());
        out.extend_from_slice(&(self.files.len() as u32).to_le_bytes());
        for f in &self.files {
            out.push(f.kind as u8);
            out.extend_from_slice(&f.file_id.to_le_bytes());
            out.extend_from_slice(&f.partition.to_le_bytes());
            out.extend_from_slice(&f.len.to_le_bytes());
        }
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// Decodes and verifies a manifest.
    pub fn decode(bytes: &[u8]) -> Result<Manifest> {
        if bytes.len() < HEADER_LEN + 4 {
            return Err(FormatError::Corrupt("manifest: too short"));
        }
        let (body, crc) = bytes.split_at(bytes.len() - 4);
        if crc32c(body).to_le_bytes() != crc {
            return Err(FormatError::Corrupt("manifest: CRC mismatch"));
        }
        let mut c = Cursor::new(body);
        if c.take(4)? != MAGIC || c.u16()? != VERSION || c.u16()? != 0 {
            return Err(FormatError::Corrupt(
                "manifest: bad magic, version or flags",
            ));
        }
        let generation = c.u64()?;
        let wal_lsn = c.u64()?;
        let partition_floor = c.u32()? as i32;
        let n = c.u32()? as usize;
        if body.len() != HEADER_LEN + n.saturating_mul(ENTRY_LEN) {
            return Err(FormatError::Corrupt(
                "manifest: length does not match file count",
            ));
        }
        let mut files = Vec::with_capacity(n);
        for _ in 0..n {
            let kind = match c.u8()? {
                1 => FileKind::Segment,
                2 => FileKind::Index,
                3 => FileKind::Catalog,
                _ => return Err(FormatError::Corrupt("manifest: unknown file kind")),
            };
            files.push(FileEntry {
                kind,
                file_id: c.u32()?,
                partition: c.u32()? as i32,
                len: c.u64()?,
            });
        }
        Ok(Manifest {
            generation,
            wal_lsn,
            partition_floor,
            files,
        })
    }

    /// Loads `dir/MANIFEST`. Returns `Ok(None)` if there is none (a new database). A corrupt
    /// manifest is an error, never silently ignored.
    pub fn load(io: &impl Io, dir: &Path) -> Result<Option<Manifest>> {
        match io.read(&dir.join(FILE_NAME)) {
            Ok(bytes) => Manifest::decode(&bytes).map(Some),
            Err(e) if e.kind() == stdio::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Atomically replaces `dir/MANIFEST` with this manifest. Durable when it returns.
    pub fn store(&self, io: &impl Io, dir: &Path) -> Result<()> {
        Ok(io.write_atomic(&dir.join(FILE_NAME), &self.encode())?)
    }
}
