//! The database: write path, sealing, checkpoints, retention, recovery and raw scans.

use crate::catalog::{Catalog, FieldDef, SeriesDef, TableDef, TagFilter, normalize_tags};
use crate::head::{Buffer, Head, MAX_BUFFER_BYTES, SealPolicy};
use crate::record::{self, Record};
use crate::time::{day_of, dir_name, hour_end, hour_of};
use crate::wal::{self, WalWriter};
use crate::{
    Batch, ColumnType, Error, Options, Precision, Result, SeriesId, SyncMode, TableId, Value,
};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use tritan_format::block::MAX_BLOCK_ROWS;
use tritan_format::cache::BlockCache;
use tritan_format::index::{self, BlockIndex, IndexEntry};
use tritan_format::io::{Clock, Io, IoFile, StdIo, SystemClock, parent};
use tritan_format::manifest::{FileEntry, FileKind, Manifest};
use tritan_format::segment::{self, SegmentReader, SegmentWriter};
use tritan_format::{Block, Values};

const WAL_DIR: &str = "wal";

/// One point returned by [`Db::scan`].
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    /// Timestamp.
    pub ts: i64,
    /// One value per field of the series' table (`None` = null).
    pub values: Vec<Option<Value>>,
}

/// Where the points of one series in a time range live, for query execution
/// ([`Db::sources`]).
#[derive(Debug, Clone)]
pub struct Sources {
    /// Sealed blocks whose time range intersects the query's, oldest write first: where
    /// timestamps repeat, later blocks win field by field (last write wins).
    pub blocks: Vec<IndexEntry>,
    /// Unsealed points in the range, sorted, one per timestamp, newer than every block.
    pub head: Vec<Row>,
}

/// Counters and sizes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DbStats {
    /// Tables in the catalog.
    pub tables: u32,
    /// Series in the catalog.
    pub series: u64,
    /// Unsealed points in memory.
    pub head_rows: usize,
    /// Estimated memory of the unsealed points.
    pub head_bytes: usize,
    /// Blocks in the index (published and pending).
    pub blocks: usize,
    /// Last WAL record written.
    pub last_lsn: u64,
    /// Last WAL record known durable.
    pub durable_lsn: u64,
    /// WAL bytes since the last checkpoint (bounds recovery work).
    pub wal_bytes: u64,
    /// Bytes appended to the WAL since open.
    pub wal_bytes_written: u64,
    /// Bytes of blocks written to segments since open.
    pub segment_bytes_written: u64,
    /// Checkpoints since open.
    pub checkpoints: u64,
    /// Day partitions rewritten by compaction since open.
    pub compactions: u64,
}

#[derive(Debug)]
struct OpenSegment<F: IoFile> {
    file_id: u32,
    writer: SegmentWriter<F>,
}

/// An embedded TritanDB database. One writer (`&mut self`); see the crate docs.
#[derive(Debug)]
pub struct Db<I: Io = StdIo, C: Clock = SystemClock> {
    io: I,
    clock: C,
    dir: PathBuf,
    opts: Options,
    policy: SealPolicy,
    catalog: Catalog,
    catalog_dirty: bool,
    manifest: Manifest,
    wal: Option<WalWriter<I::File>>,
    wal_seq: u64,
    wal_bytes: u64,
    last_lsn: u64,
    durable_lsn: u64,
    last_sync_ns: u64,
    head: Head,
    open: BTreeMap<i32, OpenSegment<I::File>>,
    readers: HashMap<u32, (i32, SegmentReader<I::File>)>,
    dirs: BTreeSet<i32>,
    index: BlockIndex,
    cache: BlockCache,
    next_file_id: u32,
    poisoned: bool,
    buf: Vec<u8>,
    seal_buf: Vec<(SeriesId, Buffer)>,
    /// Newest timestamp written or stored: days ending a reorder window before it are closed.
    max_ts: i64,
    stats: DbStats,
}

impl Db<StdIo, SystemClock> {
    /// Opens (or creates) a database in `dir` on the real file system.
    pub fn open_std(dir: impl AsRef<Path>, opts: Options) -> Result<Self> {
        Db::open(StdIo, SystemClock::default(), dir, opts)
    }
}

fn not_found(e: &io::Error) -> bool {
    e.kind() == io::ErrorKind::NotFound
}

/// Creates `dir` and missing ancestors, and makes each entry durable. The parent is synced even
/// when the directory exists: after a process crash it may exist only in the page cache.
fn ensure_dir(io: &impl Io, dir: &Path) -> Result<()> {
    let mut chain: Vec<&Path> = dir
        .ancestors()
        .filter(|p| !p.as_os_str().is_empty())
        .collect();
    chain.reverse();
    for d in chain {
        match io.create_dir(d) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
            Err(e) => return Err(e.into()),
        }
        io.sync_dir(parent(d))?;
    }
    Ok(())
}

impl<I: Io, C: Clock> Db<I, C> {
    /// Opens (or creates) the database in `dir`, recovering from the WAL.
    ///
    /// Recovery: load the manifest; delete files it does not list (unpublished segments, temp
    /// files); load segment indexes (rebuilding any that are unreadable); replay WAL records
    /// after the manifest's checkpoint, truncating a torn tail. Every replayed WAL file is
    /// synced, so the recovered state is durable.
    pub fn open(io: I, clock: C, dir: impl AsRef<Path>, opts: Options) -> Result<Self> {
        if opts.block_rows == 0 || opts.block_rows > MAX_BLOCK_ROWS as usize {
            return Err(Error::Invalid(format!(
                "block_rows must be 1..={MAX_BLOCK_ROWS}"
            )));
        }
        if opts.head_chunk_rows == 0 {
            return Err(Error::Invalid("head_chunk_rows must be at least 1".into()));
        }
        let dir = dir.as_ref().to_path_buf();
        ensure_dir(&io, &dir)?;
        ensure_dir(&io, &dir.join(WAL_DIR))?;
        let (manifest, catalog) = match Manifest::load(&io, &dir)? {
            Some(m) => {
                let entry = m
                    .files
                    .iter()
                    .find(|f| f.kind == FileKind::Catalog)
                    .ok_or_else(|| Error::Corrupt("manifest lists no catalog".into()))?;
                let catalog = Catalog::decode(&io.read(&dir.join(entry.file_name()))?)?;
                (m, catalog)
            }
            None => Self::create(&io, &dir, opts.precision)?,
        };
        let precision = catalog.precision;
        let mut db = Db {
            policy: SealPolicy {
                precision,
                block_rows: opts.block_rows,
                chunk_rows: opts.head_chunk_rows,
                window: precision.of_duration(opts.reorder_window),
            },
            last_sync_ns: clock.monotonic_ns(),
            io,
            clock,
            dir,
            opts,
            catalog,
            catalog_dirty: false,
            last_lsn: manifest.wal_lsn,
            durable_lsn: manifest.wal_lsn,
            manifest,
            wal: None,
            wal_seq: 0,
            wal_bytes: 0,
            head: Head::default(),
            open: BTreeMap::new(),
            readers: HashMap::new(),
            dirs: BTreeSet::new(),
            index: BlockIndex::new(),
            cache: BlockCache::new(opts.cache_bytes),
            next_file_id: 1,
            poisoned: false,
            buf: Vec::new(),
            seal_buf: Vec::new(),
            max_ts: i64::MIN,
            stats: DbStats::default(),
        };
        db.collect_garbage()?;
        db.load_segments()?;
        db.replay()?;
        Ok(db)
    }

    /// Initialises an empty directory: catalog snapshot, then the first manifest.
    fn create(io: &I, dir: &Path, precision: Precision) -> Result<(Manifest, Catalog)> {
        let wal_files = io.list_dir(&dir.join(WAL_DIR))?;
        let data_dirs = io
            .list_dir(dir)?
            .into_iter()
            .filter(|(n, d)| *d && n != WAL_DIR)
            .count();
        if !wal_files.is_empty() || data_dirs > 0 {
            return Err(Error::Corrupt(format!(
                "{} holds data files but no MANIFEST",
                dir.display()
            )));
        }
        let catalog = Catalog::new(precision);
        let entry = FileEntry {
            kind: FileKind::Catalog,
            file_id: 1,
            partition: 0,
            len: 0,
        };
        let bytes = catalog.encode();
        io.write_atomic(&dir.join(entry.file_name()), &bytes)?;
        let manifest = Manifest {
            generation: 1,
            wal_lsn: 0,
            partition_floor: i32::MIN,
            files: vec![FileEntry {
                len: bytes.len() as u64,
                ..entry
            }],
        };
        manifest.store(io, dir)?;
        Ok((manifest, catalog))
    }

    fn partition_dir(&self, day: i32) -> PathBuf {
        self.dir.join(dir_name(day))
    }

    fn file_path(&self, f: &FileEntry) -> PathBuf {
        match f.kind {
            FileKind::Catalog => self.dir.join(f.file_name()),
            _ => self.partition_dir(f.partition).join(f.file_name()),
        }
    }

    /// Deletes everything in the database directory that the manifest does not list.
    fn collect_garbage(&mut self) -> Result<()> {
        let live_parts: BTreeSet<i32> = self
            .manifest
            .files
            .iter()
            .filter(|f| f.kind != FileKind::Catalog)
            .map(|f| f.partition)
            .collect();
        let part_names: HashMap<String, i32> =
            live_parts.iter().map(|&p| (dir_name(p), p)).collect();
        let catalog_names: BTreeSet<String> = self
            .manifest
            .files
            .iter()
            .filter(|f| f.kind == FileKind::Catalog)
            .map(FileEntry::file_name)
            .collect();
        for (name, is_dir) in self.io.list_dir(&self.dir)? {
            let path = self.dir.join(&name);
            if name == tritan_format::manifest::FILE_NAME || name == WAL_DIR {
                continue;
            }
            if is_dir {
                if let Some(&p) = part_names.get(&name) {
                    let live: BTreeSet<String> = self
                        .manifest
                        .files
                        .iter()
                        .filter(|f| f.kind != FileKind::Catalog && f.partition == p)
                        .map(FileEntry::file_name)
                        .collect();
                    for (f, sub_dir) in self.io.list_dir(&path)? {
                        if !live.contains(&f) {
                            let fp = path.join(&f);
                            if sub_dir {
                                self.io.remove_dir_all(&fp)?
                            } else {
                                self.io.remove_file(&fp)?
                            }
                        }
                    }
                    self.dirs.insert(p);
                } else {
                    self.io.remove_dir_all(&path)?;
                }
            } else if !catalog_names.contains(&name) {
                self.io.remove_file(&path)?;
            }
        }
        Ok(())
    }

    fn load_segments(&mut self) -> Result<()> {
        let segments: Vec<FileEntry> = self
            .manifest
            .files
            .iter()
            .filter(|f| f.kind == FileKind::Segment)
            .copied()
            .collect();
        for seg in segments {
            let path = self.file_path(&seg);
            let reader = SegmentReader::open(&self.io, &path)?;
            if reader.len() != seg.len || reader.file_id() != seg.file_id {
                return Err(Error::Corrupt(format!(
                    "segment {} does not match the manifest",
                    path.display()
                )));
            }
            let tix = FileEntry {
                kind: FileKind::Index,
                ..seg
            };
            let tix_path = self.file_path(&tix);
            let entries = match index::read(&self.io, &tix_path) {
                Ok(e) if e.iter().all(|e| e.file_id == seg.file_id) => e,
                Err(tritan_format::FormatError::Io(e)) if !not_found(&e) => return Err(e.into()),
                _ => {
                    // The index is redundant: rebuild it from the segment and rewrite it.
                    let entries = reader.scan()?.entries;
                    self.io.write_atomic(&tix_path, &index::encode(&entries)?)?;
                    entries
                }
            };
            self.max_ts = entries.iter().fold(self.max_ts, |m, e| m.max(e.meta.t_max));
            self.index.extend(entries);
            self.readers.insert(seg.file_id, (seg.partition, reader));
            self.next_file_id = self.next_file_id.max(seg.file_id.saturating_add(1));
        }
        Ok(())
    }

    fn replay(&mut self) -> Result<()> {
        let wal_dir = self.dir.join(WAL_DIR);
        let mut seqs = Vec::new();
        for (name, _) in self.io.list_dir(&wal_dir)? {
            match wal::parse_name(&name) {
                Some(seq) => seqs.push(seq),
                None => self.io.remove_file(&wal_dir.join(name))?,
            }
        }
        seqs.sort_unstable();
        let checkpoint = self.manifest.wal_lsn;
        for (i, &seq) in seqs.iter().enumerate() {
            let path = wal_dir.join(wal::file_name(seq));
            // Stream the file in page-aligned chunks: memory stays independent of WAL size.
            let file = self.io.open(&path)?;
            let file_len = file.len()?;
            let mut parser = wal::Parser::default();
            let mut chunk = vec![0u8; 32 * wal::PAGE];
            let mut off = 0u64;
            while off < file_len {
                let n = (file_len - off).min(chunk.len() as u64) as usize;
                file.read_exact_at(&mut chunk[..n], off)?;
                parser.feed(&chunk[..n], |rec| {
                    let (lsn, rec) = record::decode(rec)?;
                    if lsn <= checkpoint {
                        return Ok(());
                    }
                    if lsn != self.last_lsn + 1 {
                        return Err(Error::Corrupt(format!(
                            "WAL gap: record {lsn} after {}",
                            self.last_lsn
                        )));
                    }
                    self.apply(rec, true)?;
                    self.last_lsn = lsn;
                    Ok(())
                })?;
                off += n as u64;
            }
            let valid_len = parser.valid_len();
            if valid_len < file_len && i + 1 == seqs.len() {
                // Hygiene: the log is never appended to again (a new file follows) and parsing
                // stops at the tear, so the torn bytes could never be read; drop them anyway.
                file.set_len(valid_len)?;
            }
            file.sync_data()?;
            self.wal_bytes += valid_len;
        }
        self.durable_lsn = self.last_lsn;
        self.wal_seq = seqs.last().map_or(1, |s| s + 1);
        self.wal = Some(WalWriter::create(&self.io, &wal_dir, self.wal_seq)?);
        Ok(())
    }

    /// Applies a record to the catalog or head. `replay` turns rejections into corruption.
    fn apply(&mut self, rec: Record, replay: bool) -> Result<()> {
        let corrupt = |e: Error| match e {
            Error::Invalid(why) if replay => Error::Corrupt(format!("WAL record: {why}")),
            e => e,
        };
        match rec {
            Record::CreateTable(t) => {
                self.catalog.add_table(t).map_err(corrupt)?;
                self.catalog_dirty = true;
            }
            Record::CreateSeries(s) => {
                self.catalog.add_series(s).map_err(corrupt)?;
                self.catalog_dirty = true;
            }
            Record::AddFields(table, fields) => {
                self.catalog.add_fields(table, &fields).map_err(corrupt)?;
                self.head
                    .add_columns(self.catalog.series_of(table), &fields);
                self.catalog_dirty = true;
            }
            Record::Write(b) => {
                self.validate(&b).map_err(corrupt)?;
                self.insert(&b)?;
            }
        }
        Ok(())
    }

    fn check(&self) -> Result<()> {
        if self.poisoned {
            Err(Error::Poisoned)
        } else {
            Ok(())
        }
    }

    /// Runs a write-path step; any failure poisons the database.
    fn guard<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        let r = f(self);
        if r.is_err() {
            self.poisoned = true;
        }
        r
    }

    /// Appends the record in `self.buf` to the WAL, runs `apply`, then enforces the sync
    /// policy and the checkpoint trigger. Any failure poisons the database.
    fn log_and(&mut self, apply: impl FnOnce(&mut Self) -> Result<()>) -> Result<u64> {
        let lsn = self.last_lsn + 1;
        self.guard(|db| {
            let wal = db.wal.as_mut().ok_or(Error::Poisoned)?;
            wal.append(&db.buf)?;
            db.last_lsn = lsn;
            db.stats.wal_bytes_written += db.buf.len() as u64;
            db.wal_bytes = wal.len();
            apply(db)?;
            match db.opts.sync {
                SyncMode::Always => db.sync_wal()?,
                SyncMode::Interval(d) => {
                    let elapsed = db.clock.monotonic_ns().saturating_sub(db.last_sync_ns);
                    if u128::from(elapsed) >= d.as_nanos() {
                        db.sync_wal()?;
                    }
                }
                SyncMode::Never => {}
            }
            if db.wal_bytes >= db.opts.checkpoint_bytes {
                db.checkpoint_inner()?;
            }
            Ok(lsn)
        })
    }

    fn sync_wal(&mut self) -> Result<()> {
        if self.durable_lsn < self.last_lsn {
            self.wal.as_ref().ok_or(Error::Poisoned)?.sync()?;
            self.durable_lsn = self.last_lsn;
        }
        self.last_sync_ns = self.clock.monotonic_ns();
        Ok(())
    }

    /// Creates a table. Field ids are positions in `fields`.
    pub fn create_table(&mut self, name: &str, fields: &[(&str, ColumnType)]) -> Result<TableId> {
        self.check()?;
        let def = TableDef {
            name: name.to_owned(),
            fields: fields
                .iter()
                .map(|(n, t)| FieldDef {
                    name: (*n).to_owned(),
                    column_type: *t,
                })
                .collect(),
        };
        self.catalog.check_table(&def)?;
        let id = self.catalog.n_tables();
        record::encode_table(&mut self.buf, self.last_lsn + 1, &def);
        self.log_and(|db| db.apply(Record::CreateTable(def), false))?;
        Ok(id)
    }

    /// Appends fields to a table. Existing points read them as null.
    pub fn add_fields(&mut self, table: &str, fields: &[(&str, ColumnType)]) -> Result<()> {
        self.check()?;
        let id = self
            .catalog
            .table_id(table)
            .ok_or_else(|| Error::Invalid(format!("no table {table:?}")))?;
        let defs: Vec<FieldDef> = fields
            .iter()
            .map(|(n, t)| FieldDef {
                name: (*n).to_owned(),
                column_type: *t,
            })
            .collect();
        if defs.is_empty() {
            return Ok(());
        }
        self.catalog.with_fields(id, &defs)?; // validate before logging
        record::encode_fields(&mut self.buf, self.last_lsn + 1, id, &defs);
        self.log_and(|db| db.apply(Record::AddFields(id, defs), false))?;
        Ok(())
    }

    /// The id of the series of `table` with `tags`, creating it if needed.
    pub fn series(&mut self, table: &str, tags: &[(&str, &str)]) -> Result<SeriesId> {
        self.check()?;
        let table_id = self
            .catalog
            .table_id(table)
            .ok_or_else(|| Error::Invalid(format!("no table {table:?}")))?;
        let tags = normalize_tags(tags)?;
        if let Some(id) = self.catalog.series_id(table_id, &tags) {
            return Ok(id);
        }
        let def = SeriesDef {
            id: self.catalog.n_series(),
            table: table_id,
            tags,
        };
        let id = def.id;
        record::encode_series(&mut self.buf, self.last_lsn + 1, &def);
        self.log_and(|db| db.apply(Record::CreateSeries(def), false))?;
        Ok(id)
    }

    /// Looks up a series without creating it.
    pub fn series_id(&self, table: &str, tags: &[(&str, &str)]) -> Option<SeriesId> {
        let table_id = self.catalog.table_id(table)?;
        self.catalog
            .series_id(table_id, &normalize_tags(tags).ok()?)
    }

    /// The series of `table` whose tags match every filter, in id order (all of them for no
    /// filters).
    pub fn find_series(&self, table: &str, filters: &[TagFilter]) -> Result<Vec<SeriesId>> {
        let id = self
            .catalog
            .table_id(table)
            .ok_or_else(|| Error::Invalid(format!("no table {table:?}")))?;
        Ok(self.catalog.find(id, filters))
    }

    /// Every table, in creation order.
    pub fn tables(&self) -> &[TableDef] {
        self.catalog.tables()
    }

    /// A table's definition.
    pub fn table(&self, name: &str) -> Option<&TableDef> {
        self.catalog.table(self.catalog.table_id(name)?)
    }

    /// A series' definition.
    pub fn series_def(&self, id: SeriesId) -> Option<&SeriesDef> {
        self.catalog.series(id)
    }

    /// The database's timestamp unit.
    pub fn precision(&self) -> Precision {
        self.catalog.precision
    }

    fn validate(&self, b: &Batch) -> Result<()> {
        for (series, ts, values) in b.rows() {
            let fields = self
                .catalog
                .fields_of(series)
                .ok_or_else(|| Error::Invalid(format!("no series {series}")))?;
            if values.len() > fields.len() {
                return Err(Error::Invalid(format!(
                    "series {series}: {} values for {} fields",
                    values.len(),
                    fields.len()
                )));
            }
            for (v, f) in values.iter().zip(fields) {
                if let Some(v) = v {
                    if v.column_type() != f.column_type {
                        return Err(Error::Invalid(format!(
                            "field {:?} is {:?}, got {:?}",
                            f.name,
                            f.column_type,
                            v.column_type()
                        )));
                    }
                }
            }
            if day_of(ts, self.catalog.precision)? < self.manifest.partition_floor {
                return Err(Error::Invalid(format!("timestamp {ts} is past retention")));
            }
        }
        Ok(())
    }

    /// Writes a batch atomically. Returns its LSN. Durable on return under
    /// [`SyncMode::Always`]; otherwise when [`durable_lsn`](Self::durable_lsn) reaches it.
    pub fn write(&mut self, batch: &Batch) -> Result<u64> {
        self.check()?;
        if batch.is_empty() {
            return Ok(self.last_lsn);
        }
        self.validate(batch)?;
        record::encode_write(&mut self.buf, self.last_lsn + 1, batch);
        self.log_and(|db| db.insert(batch))
    }

    fn insert(&mut self, b: &Batch) -> Result<()> {
        let mut seal = std::mem::take(&mut self.seal_buf);
        for (series, ts, values) in b.rows() {
            self.max_ts = self.max_ts.max(ts);
            let fields = self.catalog.fields_of(series).unwrap_or(&[]);
            self.head
                .insert(series, ts, values, fields, self.policy, &mut seal);
        }
        let r = seal
            .drain(..)
            .try_for_each(|(series, buf)| self.seal(series, &buf));
        self.seal_buf = seal;
        r
    }

    /// Encodes a buffer as a block and appends it to its partition's open segment.
    fn seal(&mut self, series: SeriesId, buf: &Buffer) -> Result<()> {
        let block = buf.to_block(series)?;
        let day = day_of(block.timestamps[0], self.catalog.precision)?;
        if !self.open.contains_key(&day) {
            if !self.dirs.contains(&day) {
                match self.io.create_dir(&self.partition_dir(day)) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
                    Err(e) => return Err(e.into()),
                }
                self.dirs.insert(day);
            }
            let file_id = self.next_file_id;
            self.next_file_id += 1;
            let path = self.partition_dir(day).join(segment::file_name(file_id));
            let writer = SegmentWriter::create(&self.io, &path, file_id)?;
            let reader = SegmentReader::open(&self.io, &path)?;
            self.readers.insert(file_id, (day, reader));
            self.open.insert(day, OpenSegment { file_id, writer });
        }
        let seg = self.open.get_mut(&day).ok_or(Error::Poisoned)?;
        let entry = seg.writer.append(&block)?;
        let file_id = seg.file_id;
        if let Some((_, r)) = self.readers.get_mut(&file_id) {
            r.refresh_len()?;
        }
        self.stats.segment_bytes_written += u64::from(entry.meta.total_len);
        self.index.extend([entry]);
        Ok(())
    }

    /// Makes every write so far durable.
    pub fn sync(&mut self) -> Result<()> {
        self.check()?;
        self.guard(Self::sync_wal)
    }

    /// Seals every head buffer, publishes the new segments and catalog in a new manifest and
    /// deletes the WAL. Then applies retention.
    pub fn checkpoint(&mut self) -> Result<()> {
        self.check()?;
        self.guard(Self::checkpoint_inner)
    }

    fn checkpoint_inner(&mut self) -> Result<()> {
        let dirty = self.last_lsn != self.manifest.wal_lsn || self.catalog_dirty;
        if dirty || !self.head.is_empty() || !self.open.is_empty() {
            for (series, buf) in self.head.drain() {
                self.seal(series, &buf)?;
            }
            let mut files = self.manifest.files.clone();
            for (day, seg) in std::mem::take(&mut self.open) {
                let len = seg.writer.len();
                let entries = seg.writer.finish()?;
                let tix = FileEntry {
                    kind: FileKind::Index,
                    file_id: seg.file_id,
                    partition: day,
                    len: 0,
                };
                let bytes = index::encode(&entries)?;
                // write_atomic syncs the partition directory, which also covers the segment; the
                // manifest store below syncs the root, which covers a new partition directory.
                self.io.write_atomic(&self.file_path(&tix), &bytes)?;
                files.push(FileEntry {
                    kind: FileKind::Segment,
                    len,
                    ..tix
                });
                files.push(FileEntry {
                    len: bytes.len() as u64,
                    ..tix
                });
            }
            let generation = self.manifest.generation + 1;
            let mut old_catalog = None;
            if self.catalog_dirty {
                let entry = FileEntry {
                    kind: FileKind::Catalog,
                    file_id: u32::try_from(generation)
                        .map_err(|_| Error::Corrupt("generation overflow".into()))?,
                    partition: 0,
                    len: 0,
                };
                let bytes = self.catalog.encode();
                self.io.write_atomic(&self.file_path(&entry), &bytes)?;
                if let Some(pos) = files.iter().position(|f| f.kind == FileKind::Catalog) {
                    old_catalog = Some(files.remove(pos));
                }
                files.push(FileEntry {
                    len: bytes.len() as u64,
                    ..entry
                });
            }
            let manifest = Manifest {
                generation,
                wal_lsn: self.last_lsn,
                partition_floor: self.manifest.partition_floor,
                files,
            };
            manifest.store(&self.io, &self.dir)?;
            self.manifest = manifest;
            self.catalog_dirty = false;
            self.durable_lsn = self.last_lsn;
            if let Some(old) = old_catalog {
                match self.io.remove_file(&self.file_path(&old)) {
                    Err(e) if !not_found(&e) => return Err(e.into()),
                    _ => {}
                }
            }
            self.roll_wal()?;
            self.stats.checkpoints += 1;
        }
        self.compact_closed_days()?;
        if let Some(days) = self.opts.retention_days {
            let today = self.clock.now_ms().div_euclid(86_400_000);
            let floor = today - i64::from(days) + 1;
            let floor = i32::try_from(floor).unwrap_or(i32::MIN);
            if floor > self.manifest.partition_floor {
                self.drop_partitions(floor)?;
            }
        }
        Ok(())
    }

    /// Day-close compaction. A closed day (it ends a reorder window before the newest
    /// timestamp or the clock) whose blocks number at least twice what its rows need is rewritten: per
    /// series, its blocks are merged (last write wins) and re-cut into blocks spanning `k` whole
    /// hours aligned to multiples of `k` in UTC, where `k` is the largest divisor of 24 whose
    /// blocks fit in `block_rows` (a longer group is split at `block_rows`). Buckets that are
    /// multiples of `k` hours are then still answered from block summaries alone. Late data seals into small blocks that overlap the day's
    /// others; every read of them merges row by row, and each costs a full set of summaries.
    ///
    /// Crash safety: the new segment and index are written and published in one manifest that
    /// also drops the day's old files, which are deleted afterwards. A crash before the
    /// manifest leaves the old files live (recovery deletes the unlisted new ones); after it,
    /// recovery deletes any old file left. Runs at checkpoints, with the head empty.
    fn compact_closed_days(&mut self) -> Result<()> {
        let per_day = 86_400 * self.catalog.precision.per_second();
        // Per day: per series, (blocks, rows).
        let mut days: BTreeMap<i32, BTreeMap<SeriesId, (usize, u64)>> = BTreeMap::new();
        let mut ids: Vec<SeriesId> = self.index.series_ids().collect();
        ids.sort_unstable();
        for &s in &ids {
            for e in self.index.blocks(s) {
                if let Some((day, _)) = self.readers.get(&e.file_id) {
                    let n = days.entry(*day).or_default().entry(s).or_default();
                    n.0 += 1;
                    n.1 += u64::from(e.meta.n_rows);
                }
            }
        }
        let block_rows = self.opts.block_rows as u64;
        // Newer data or the clock (for backfills of past days) closes a day.
        let now = i128::from(self.clock.now_ms()) * i128::from(self.catalog.precision.per_second())
            / 1000;
        let newest = self.max_ts.max(i64::try_from(now).unwrap_or(i64::MAX));
        for (day, series) in days {
            let day_end = (i64::from(day) + 1).saturating_mul(per_day);
            if day_end.saturating_add(self.policy.window) > newest {
                continue; // still open
            }
            let blocks: usize = series.values().map(|n| n.0).sum();
            let needed: u64 = series
                .values()
                .map(|n| n.1.div_ceil(block_rows).max(1))
                .sum();
            if (blocks as u64) < 2 * needed {
                continue;
            }
            self.compact_day(day, &series.into_keys().collect::<Vec<_>>())?;
        }
        Ok(())
    }

    /// Rewrites day `day`, which holds blocks of exactly `series`, into one new segment.
    fn compact_day(&mut self, day: i32, series: &[SeriesId]) -> Result<()> {
        let old: BTreeSet<u32> = self
            .readers
            .iter()
            .filter(|(_, (d, _))| *d == day)
            .map(|(&id, _)| id)
            .collect();
        let file_id = self.next_file_id;
        self.next_file_id += 1;
        let path = self.partition_dir(day).join(segment::file_name(file_id));
        let mut w = SegmentWriter::create(&self.io, &path, file_id)?;
        let block_rows = self.opts.block_rows;
        for &s in series {
            let Some(fields) = self.catalog.fields_of(s).map(<[FieldDef]>::to_vec) else {
                continue;
            };
            // Oldest write first, as `sources` orders them.
            let mut blocks: Vec<IndexEntry> = self
                .index
                .blocks(s)
                .iter()
                .filter(|e| old.contains(&e.file_id))
                .cloned()
                .collect();
            blocks.sort_by_key(|e| (e.file_id, e.offset));
            // Rows per hour (estimated from the blocks, a multi-hour block spread evenly), and
            // the hours a block may span.
            let p = self.catalog.precision;
            let mut per_hour: BTreeMap<i64, u64> = BTreeMap::new();
            for e in &blocks {
                let (h0, h1) = (hour_of(e.meta.t_min, p), hour_of(e.meta.t_max, p));
                let share = u64::from(e.meta.n_rows).div_ceil((h1 - h0 + 1) as u64);
                for h in h0..=h1 {
                    *per_hour.entry(h).or_default() += share;
                }
            }
            let busiest = per_hour.values().copied().max().unwrap_or(1).max(1);
            let k = [24, 12, 8, 6, 4, 3, 2]
                .into_iter()
                .find(|&k| k * busiest <= block_rows as u64)
                .unwrap_or(1) as i64;
            let mut buf = Buffer::new(&fields, false);
            let mut group = None;
            for &hour in per_hour.keys() {
                let (t0, t1) = (hour_end(hour - 1, p), hour_end(hour, p) - 1);
                let here: Vec<IndexEntry> = blocks
                    .iter()
                    .filter(|e| e.meta.t_min <= t1 && e.meta.t_max >= t0)
                    .cloned()
                    .collect();
                let rows = self.merge_rows(s, &here, Vec::new(), t0, t1)?;
                if rows.is_empty() {
                    continue;
                }
                // A block holds one group of `k` hours.
                let g = hour.div_euclid(k);
                if group != Some(g) && buf.len() > 0 {
                    w.append(&buf.to_block(s)?)?;
                    buf = Buffer::new(&fields, false);
                }
                group = Some(g);
                for r in rows {
                    buf.push(r.ts, &r.values);
                    if buf.len() >= block_rows || buf.bytes() >= MAX_BUFFER_BYTES {
                        w.append(&buf.to_block(s)?)?;
                        buf = Buffer::new(&fields, false);
                    }
                }
            }
            if buf.len() > 0 {
                w.append(&buf.to_block(s)?)?;
            }
        }
        let len = w.len();
        let entries = w.finish()?;
        let tix = FileEntry {
            kind: FileKind::Index,
            file_id,
            partition: day,
            len: 0,
        };
        let bytes = index::encode(&entries)?;
        self.io.write_atomic(&self.file_path(&tix), &bytes)?;
        let (gone, mut files): (Vec<FileEntry>, Vec<FileEntry>) =
            self.manifest.files.iter().partition(|f| {
                f.kind != FileKind::Catalog && f.partition == day && old.contains(&f.file_id)
            });
        files.push(FileEntry {
            kind: FileKind::Segment,
            len,
            ..tix
        });
        files.push(FileEntry {
            len: bytes.len() as u64,
            ..tix
        });
        let manifest = Manifest {
            generation: self.manifest.generation + 1,
            wal_lsn: self.manifest.wal_lsn,
            partition_floor: self.manifest.partition_floor,
            files,
        };
        manifest.store(&self.io, &self.dir)?;
        self.manifest = manifest;
        // Switch readers and the index to the new segment, then delete the old files.
        self.index.retain(|e| !old.contains(&e.file_id));
        self.index.extend(entries);
        self.readers
            .insert(file_id, (day, SegmentReader::open(&self.io, &path)?));
        for id in &old {
            self.readers.remove(id);
            self.cache.invalidate_file(*id);
        }
        for f in &gone {
            match self.io.remove_file(&self.file_path(f)) {
                Err(e) if !not_found(&e) => return Err(e.into()),
                _ => {}
            }
        }
        self.stats.segment_bytes_written += len;
        self.stats.compactions += 1;
        Ok(())
    }

    /// Deletes every WAL file (all covered by the manifest) and starts a new one.
    fn roll_wal(&mut self) -> Result<()> {
        let wal_dir = self.dir.join(WAL_DIR);
        self.wal = None;
        // No sync after the deletes: a WAL file that survives a crash holds only records at or
        // below the manifest's checkpoint, which replay skips; creating the next file syncs the
        // directory anyway.
        for (name, _) in self.io.list_dir(&wal_dir)? {
            self.io.remove_file(&wal_dir.join(name))?;
        }
        self.wal_seq += 1;
        self.wal = Some(WalWriter::create(&self.io, &wal_dir, self.wal_seq)?);
        self.wal_bytes = 0;
        Ok(())
    }

    /// Deletes all data in UTC days before the day of `ts`, and refuses later writes to them.
    pub fn drop_before(&mut self, ts: i64) -> Result<()> {
        self.check()?;
        let day = day_of(ts, self.catalog.precision)?;
        if day <= self.manifest.partition_floor {
            return Ok(());
        }
        self.guard(|db| {
            db.checkpoint_inner()?;
            db.drop_partitions(day)
        })
    }

    /// Publishes a manifest without partitions below `floor`, then deletes them. Expects an
    /// empty head (callers checkpoint first).
    fn drop_partitions(&mut self, floor: i32) -> Result<()> {
        let (keep, gone): (Vec<FileEntry>, Vec<FileEntry>) = self
            .manifest
            .files
            .iter()
            .partition(|f| f.kind == FileKind::Catalog || f.partition >= floor);
        let manifest = Manifest {
            generation: self.manifest.generation + 1,
            wal_lsn: self.manifest.wal_lsn,
            partition_floor: floor,
            files: keep,
        };
        manifest.store(&self.io, &self.dir)?;
        self.manifest = manifest;
        let days: BTreeSet<i32> = self.dirs.range(..floor).copied().collect();
        for day in days {
            match self.io.remove_dir_all(&self.partition_dir(day)) {
                Err(e) if !not_found(&e) => return Err(e.into()),
                _ => {}
            }
            self.dirs.remove(&day);
        }
        self.io.sync_dir(&self.dir)?;
        for f in gone.iter().filter(|f| f.kind == FileKind::Segment) {
            self.readers.remove(&f.file_id);
            self.cache.invalidate_file(f.file_id);
        }
        let mut index = BlockIndex::new();
        let series: Vec<SeriesId> = self.index.series_ids().collect();
        for s in series {
            index.extend(
                self.index
                    .blocks(s)
                    .iter()
                    .filter(|e| self.readers.contains_key(&e.file_id))
                    .cloned(),
            );
        }
        self.index = index;
        Ok(())
    }

    /// Checkpoints (making everything durable and the WAL empty) and closes the database.
    pub fn close(mut self) -> Result<()> {
        self.checkpoint()
    }

    /// Last WAL record written (including records whose write later failed).
    pub fn last_lsn(&self) -> u64 {
        self.last_lsn
    }

    /// Last WAL record known durable.
    pub fn durable_lsn(&self) -> u64 {
        self.durable_lsn
    }

    /// Counters and sizes.
    pub fn stats(&self) -> DbStats {
        DbStats {
            tables: self.catalog.n_tables(),
            series: self.catalog.n_series(),
            head_rows: self.head.rows(),
            head_bytes: self.head.bytes(),
            blocks: self.index.len(),
            last_lsn: self.last_lsn,
            durable_lsn: self.durable_lsn,
            wal_bytes: self.wal_bytes,
            ..self.stats
        }
    }

    /// Every point of `series` with `t0 <= ts <= t1`, sorted by timestamp, one per timestamp.
    /// Writes to an existing timestamp merge field by field: the last non-null value written
    /// wins (a null does not erase).
    pub fn scan(&self, series: SeriesId, t0: i64, t1: i64) -> Result<Vec<Row>> {
        self.check()?;
        if self.catalog.series(series).is_none() {
            return Err(Error::Invalid(format!("no series {series}")));
        }
        let src = self.sources(series, t0, t1)?;
        self.merge_rows(series, &src.blocks, src.head, t0, t1)
    }

    /// The points with `t0 <= ts <= t1` of `blocks` (in [`Sources`] order, any subset) and
    /// `head`, sorted, one per timestamp (last write wins, per field).
    pub fn merge_rows(
        &self,
        series: SeriesId,
        blocks: &[IndexEntry],
        head: Vec<Row>,
        t0: i64,
        t1: i64,
    ) -> Result<Vec<Row>> {
        let n_fields = self
            .catalog
            .fields_of(series)
            .ok_or_else(|| Error::Invalid(format!("no series {series}")))?
            .len();
        let mut rows = Vec::new();
        for e in blocks {
            expand(&*self.read_block(e)?, n_fields, t0, t1, &mut rows)?;
        }
        // The stable sort keeps equal timestamps in write order: blocks oldest first, then the
        // head, which is newer than every block.
        rows.extend(head.into_iter().filter(|r| (t0..=t1).contains(&r.ts)));
        rows.sort_by_key(|r| r.ts);
        Ok(merge_equal_timestamps(rows))
    }

    /// The blocks and unsealed points of `series` with `t0 <= ts <= t1`
    /// (see [`Sources`]). Blocks may extend past the range.
    pub fn sources(&self, series: SeriesId, t0: i64, t1: i64) -> Result<Sources> {
        self.check()?;
        // Oldest write first: file ids only grow and a segment only appends.
        let mut blocks: Vec<IndexEntry> = self.index.query(series, t0, t1).cloned().collect();
        blocks.sort_by_key(|e| (e.file_id, e.offset));
        let mut head = Vec::new();
        self.head.scan(series, t0, t1, &mut head)?;
        head.sort_by_key(|r| r.ts);
        Ok(Sources {
            blocks,
            head: merge_equal_timestamps(head),
        })
    }

    /// Reads a block listed by [`sources`](Self::sources), through the block cache.
    pub fn read_block(&self, e: &IndexEntry) -> Result<std::sync::Arc<Block>> {
        self.read_block_inner(e, None)
    }

    /// Reads only these columns (field ids) of a block, through the block cache; the other
    /// fields read as absent (null).
    pub fn read_block_fields(
        &self,
        e: &IndexEntry,
        fields: &[u16],
    ) -> Result<std::sync::Arc<Block>> {
        self.read_block_inner(e, Some(fields))
    }

    fn read_block_inner(
        &self,
        e: &IndexEntry,
        fields: Option<&[u16]>,
    ) -> Result<std::sync::Arc<Block>> {
        self.check()?;
        let (_, reader) = self
            .readers
            .get(&e.file_id)
            .ok_or_else(|| Error::Corrupt(format!("no segment {}", e.file_id)))?;
        let mask = fields.map_or(
            tritan_format::cache::ALL_COLUMNS,
            tritan_format::cache::column_mask,
        );
        let fields = if mask == tritan_format::cache::ALL_COLUMNS {
            None
        } else {
            fields
        };
        Ok(self
            .cache
            .get_or_load((e.file_id, e.offset, mask), || reader.read_block(e, fields))?)
    }
}

/// Merges runs of equal timestamps in `rows` (sorted, oldest write first): per field, the last
/// non-null value wins.
fn merge_equal_timestamps(rows: Vec<Row>) -> Vec<Row> {
    let mut out: Vec<Row> = Vec::with_capacity(rows.len());
    for row in rows {
        match out.last_mut() {
            Some(last) if last.ts == row.ts => {
                for (old, new) in last.values.iter_mut().zip(row.values) {
                    if new.is_some() {
                        *old = new;
                    }
                }
            }
            _ => out.push(row),
        }
    }
    out
}

/// Appends the rows of `block` within `[t0, t1]` to `out`.
fn expand(block: &Block, n_fields: usize, t0: i64, t1: i64, out: &mut Vec<Row>) -> Result<()> {
    let n = block.timestamps.len();
    let mut cols: Vec<Vec<Option<Value>>> = vec![vec![None; n]; n_fields];
    for c in &block.columns {
        let dst = cols
            .get_mut(usize::from(c.field_id))
            .ok_or_else(|| Error::Corrupt("block field outside the table".into()))?;
        let rows: Vec<usize> = match &c.validity {
            Some(v) => (0..n).filter(|&i| v[i]).collect(),
            None => (0..n).collect(),
        };
        match &c.values {
            Values::F64(v) => rows
                .iter()
                .zip(v)
                .for_each(|(&i, x)| dst[i] = Some(Value::F64(*x))),
            Values::I64(v) => rows
                .iter()
                .zip(v)
                .for_each(|(&i, x)| dst[i] = Some(Value::I64(*x))),
            Values::Bool(v) => rows
                .iter()
                .zip(v)
                .for_each(|(&i, x)| dst[i] = Some(Value::Bool(*x))),
            Values::Str(v) => rows
                .iter()
                .zip(v)
                .for_each(|(&i, x)| dst[i] = Some(Value::Str(x.clone()))),
        }
    }
    for (i, &ts) in block.timestamps.iter().enumerate() {
        if (t0..=t1).contains(&ts) {
            out.push(Row {
                ts,
                values: cols.iter_mut().map(|c| c[i].take()).collect(),
            });
        }
    }
    Ok(())
}
