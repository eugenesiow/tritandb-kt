//! TritanDB storage engine.
//!
//! One writer, synchronous, no async runtime. A [`Batch`] of points is one WAL record: it is
//! appended to the write-ahead log, applied to in-memory head buffers, and acknowledged after
//! the durability point that [`SyncMode`] selects. Head buffers are per series and per hour;
//! they seal into columnar blocks (`tritan_format::block`) in per-day partition segments. A
//! checkpoint seals everything, publishes the new files in the manifest together with the WAL
//! position they cover, and deletes the WAL. Recovery loads the manifest, deletes unpublished
//! files and replays the WAL after the checkpoint.
//!
//! ```text
//! <dir>/
//!   MANIFEST                  live files + WAL checkpoint (tritan_format::manifest)
//!   catalog-NNNNNNNN.cat      tables and series (catalog)
//!   wal/NNNNNNNNNNNNNNNN.wal  write-ahead log (wal)
//!   2026-12-28/               one directory per UTC day of data
//!     seg-NNNNNNNN.tsb        blocks (tritan_format::segment)
//!     seg-NNNNNNNN.tix        block index (tritan_format::index)
//! ```
//!
//! Every I/O goes through [`tritan_format::io::Io`] and every reading of time through
//! [`tritan_format::io::Clock`], so the engine runs unchanged on the simulated disk of
//! `tritan-sim` for deterministic crash testing.

mod catalog;
mod db;
mod head;
mod record;
mod time;
mod wal;

pub use catalog::{FieldDef, SeriesDef, TableDef, TagFilter};
pub use db::{CompactedDay, Compaction, CompactionPlan, Db, DbStats, Row, Sources};
pub use record::Batch;
pub use tritan_format::ColumnType;
pub use tritan_format::index::IndexEntry;
pub use tritan_format::{Block, Buckets, Column, FloatBuckets, FloatHistogram, Histogram, Values};

use std::fmt;
use std::time::Duration;
use tritan_format::FormatError;

/// Series identifier, assigned by the catalog in creation order.
pub type SeriesId = u64;
/// Table identifier, assigned by the catalog in creation order.
pub type TableId = u32;

/// A field value.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// 64-bit float.
    F64(f64),
    /// 64-bit signed integer.
    I64(i64),
    /// Boolean.
    Bool(bool),
    /// UTF-8 string.
    Str(String),
    /// Exponential histogram.
    Histogram(Box<Histogram>),
}

impl From<Histogram> for Value {
    fn from(v: Histogram) -> Value {
        Value::Histogram(Box::new(v))
    }
}

impl From<f64> for Value {
    fn from(v: f64) -> Value {
        Value::F64(v)
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Value {
        Value::I64(v)
    }
}

impl From<bool> for Value {
    fn from(v: bool) -> Value {
        Value::Bool(v)
    }
}

impl From<&str> for Value {
    fn from(v: &str) -> Value {
        Value::Str(v.to_owned())
    }
}

impl From<String> for Value {
    fn from(v: String) -> Value {
        Value::Str(v)
    }
}

impl Value {
    /// The column type of this value.
    pub fn column_type(&self) -> ColumnType {
        match self {
            Value::F64(_) => ColumnType::F64,
            Value::I64(_) => ColumnType::I64,
            Value::Bool(_) => ColumnType::Bool,
            Value::Str(_) => ColumnType::Str,
            Value::Histogram(_) => ColumnType::Histogram,
        }
    }
}

/// Unit of timestamps, fixed when a database is created.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Precision {
    /// Seconds.
    Seconds,
    /// Milliseconds.
    #[default]
    Millis,
    /// Microseconds.
    Micros,
    /// Nanoseconds.
    Nanos,
}

impl Precision {
    /// Timestamp units per second.
    pub fn per_second(self) -> i64 {
        match self {
            Precision::Seconds => 1,
            Precision::Millis => 1_000,
            Precision::Micros => 1_000_000,
            Precision::Nanos => 1_000_000_000,
        }
    }

    fn of_duration(self, d: Duration) -> i64 {
        let units = d.as_nanos() * self.per_second() as u128 / 1_000_000_000;
        i64::try_from(units).unwrap_or(i64::MAX)
    }
}

/// When a write becomes durable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    /// Every [`Db::write`] syncs the WAL before returning (group commit of one batch).
    Always,
    /// A write syncs the WAL when the last sync is older than this; [`Db::sync`] forces it.
    /// A crash loses at most this much acknowledged data.
    Interval(Duration),
    /// Only [`Db::sync`], checkpoints and [`Db::close`] sync.
    Never,
}

/// Database options. Only `precision` is persistent; it applies when the database is created.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Options {
    /// Timestamp unit (persistent; set at creation).
    pub precision: Precision,
    /// WAL durability policy.
    pub sync: SyncMode,
    /// Rows per sealed block (at most `tritan_format::block::MAX_BLOCK_ROWS`). The default,
    /// 8192, gives about 64 KB blocks for a few float fields (M2 block-size sweep).
    pub block_rows: usize,
    /// Raw rows an unsealed buffer holds before compressing them into a chunk with the sealed
    /// codecs (about 1 B/value instead of 9). The default, 1024 (one codec vector), costs no
    /// ingest throughput and cuts head memory about 2.5x; 256 cuts it about 5x for about 35%
    /// slower ingest, for many series in little memory.
    pub head_chunk_rows: usize,
    /// How far behind the newest point of a series a buffer's hour may end before the buffer
    /// seals. Points older than this go to late buffers, which seal at checkpoints.
    pub reorder_window: Duration,
    /// Checkpoint when the WAL grows past this many bytes. Bounds recovery time and memory.
    pub checkpoint_bytes: u64,
    /// Decoded-block cache budget in bytes.
    pub cache_bytes: usize,
    /// Keep this many whole UTC days of data (by the clock); `None` keeps everything.
    pub retention_days: Option<u32>,
    /// When closed days are compacted.
    pub compaction: CompactionMode,
    /// A closed day written within this long is not yet due for compaction
    /// ([`Compaction::Due`]): a backfill compacts once it pauses, not at every checkpoint.
    /// Explicit requests and [`Db::close`] ignore it. Zero turns it off.
    pub compaction_quiet: Duration,
}

/// When day-close compaction runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompactionMode {
    /// At every checkpoint, on the thread that checkpoints.
    #[default]
    Auto,
    /// Only when asked: [`Db::compact`], [`Db::compact_range`], or the three phases from
    /// [`Db::plan_compaction`] (to build on another thread).
    Manual,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            precision: Precision::Millis,
            sync: SyncMode::Always,
            block_rows: 8192,
            head_chunk_rows: 1024,
            reorder_window: Duration::from_secs(60),
            checkpoint_bytes: 64 << 20,
            cache_bytes: 64 << 20,
            retention_days: None,
            compaction: CompactionMode::Auto,
            compaction_quiet: Duration::from_secs(60),
        }
    }
}

/// Error type of the storage engine.
#[derive(Debug)]
pub enum Error {
    /// I/O failure. After a write-path I/O failure the database is poisoned.
    Io(std::io::Error),
    /// Persistent data is damaged.
    Corrupt(String),
    /// The caller's request is invalid (unknown series, type mismatch, retention...).
    Invalid(String),
    /// An earlier write-path failure left the database in an unknown state: drop it and
    /// reopen, which recovers from the WAL. Never retry an fsync.
    Poisoned,
    /// Another handle (in this process or another) has the database directory open. Share
    /// one handle instead: `tritan::Db` clones are cheap.
    Locked(std::path::PathBuf),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "I/O error: {e}"),
            Error::Corrupt(why) => write!(f, "corrupt data: {why}"),
            Error::Invalid(why) => write!(f, "invalid request: {why}"),
            Error::Poisoned => write!(f, "database poisoned by an earlier I/O failure; reopen it"),
            Error::Locked(dir) => {
                write!(f, "{} is open in another handle or process", dir.display())
            }
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}

impl From<FormatError> for Error {
    fn from(e: FormatError) -> Self {
        match e {
            FormatError::Io(e) => Error::Io(e),
            FormatError::Corrupt(why) => Error::Corrupt(why.to_owned()),
            FormatError::Codec(e) => Error::Corrupt(e.to_string()),
            FormatError::Invalid(why) => Error::Invalid(why),
        }
    }
}

/// Result alias for this crate.
pub type Result<T> = core::result::Result<T, Error>;
