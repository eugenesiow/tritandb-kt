//! The manifest: the authoritative list of live files in a directory (a day partition).
//!
//! A file that is not in the manifest does not exist as far as readers are concerned, so a
//! crash between creating a file and publishing it leaves only garbage to delete, never
//! inconsistency. Every state change writes a complete new manifest with a higher generation
//! and atomically replaces the old one (write `MANIFEST.tmp`, fsync, rename, fsync the
//! directory).
//!
//! ```text
//! magic "TRMF", version u16 (1), flags u16 (0), generation u64, n_files u32
//! per file: kind u8 (1 = segment, 2 = index), file_id u32, len u64
//! CRC32C u32 of every preceding byte
//! ```

use crate::{Cursor, FormatError, Result, crc32c, index, segment, write_file_atomic};
use std::io;
use std::path::Path;

/// Manifest magic number.
pub const MAGIC: [u8; 4] = *b"TRMF";
/// Current manifest format version.
pub const VERSION: u16 = 1;
/// Manifest file name.
pub const FILE_NAME: &str = "MANIFEST";

/// Kind of a live file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FileKind {
    /// Segment file (`seg-NNNNNNNN.tsb`).
    Segment = 1,
    /// Segment index file (`seg-NNNNNNNN.tix`).
    Index = 2,
}

/// One live file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileEntry {
    /// File kind.
    pub kind: FileKind,
    /// File id (segment number).
    pub file_id: u32,
    /// Committed length in bytes. Bytes beyond it (e.g. a torn tail) are not live.
    pub len: u64,
}

impl FileEntry {
    /// The file's name.
    pub fn file_name(&self) -> String {
        match self.kind {
            FileKind::Segment => segment::file_name(self.file_id),
            FileKind::Index => index::file_name(self.file_id),
        }
    }
}

/// The live file set at one generation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Manifest {
    /// Monotonically increasing version of the file set.
    pub generation: u64,
    /// Live files.
    pub files: Vec<FileEntry>,
}

impl Manifest {
    /// Encodes the manifest.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(24 + self.files.len() * 13);
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&(self.files.len() as u32).to_le_bytes());
        for f in &self.files {
            out.push(f.kind as u8);
            out.extend_from_slice(&f.file_id.to_le_bytes());
            out.extend_from_slice(&f.len.to_le_bytes());
        }
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// Decodes and verifies a manifest.
    pub fn decode(bytes: &[u8]) -> Result<Manifest> {
        if bytes.len() < 24 {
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
        let n = c.u32()? as usize;
        if body.len() != 20 + n.saturating_mul(13) {
            return Err(FormatError::Corrupt(
                "manifest: length does not match file count",
            ));
        }
        let mut files = Vec::with_capacity(n);
        for _ in 0..n {
            let kind = match c.u8()? {
                1 => FileKind::Segment,
                2 => FileKind::Index,
                _ => return Err(FormatError::Corrupt("manifest: unknown file kind")),
            };
            files.push(FileEntry {
                kind,
                file_id: c.u32()?,
                len: c.u64()?,
            });
        }
        Ok(Manifest { generation, files })
    }

    /// Loads `dir/MANIFEST`. Returns `Ok(None)` if there is none (a new directory). A corrupt
    /// manifest is an error, never silently ignored.
    pub fn load(dir: &Path) -> Result<Option<Manifest>> {
        match std::fs::read(dir.join(FILE_NAME)) {
            Ok(bytes) => Manifest::decode(&bytes).map(Some),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Atomically replaces `dir/MANIFEST` with this manifest. Durable when it returns.
    pub fn store(&self, dir: &Path) -> Result<()> {
        Ok(write_file_atomic(&dir.join(FILE_NAME), &self.encode())?)
    }
}
