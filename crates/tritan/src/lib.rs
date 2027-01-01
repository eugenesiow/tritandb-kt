//! TritanDB: a minimal, fast, embedded time-series database.
//!
//! ```no_run
//! use std::time::Duration;
//! use tritan::{Agg, ColumnType, Db, Options, Query, Value};
//!
//! # fn main() -> tritan::Result<()> {
//! let db = Db::open("data/", Options::default())?;
//! db.create_table("weather", &[("temp", ColumnType::F64), ("wind", ColumnType::F64)])?;
//! let mut w = db.writer();
//! w.append("weather", &[("station", "KLAS")], 1_767_225_600_000, &[Value::F64(23.4), Value::F64(5.1)])?;
//! w.commit()?; // one atomic batch, durable per `Options::sync`
//! let q = Query::table("weather")
//!     .filter_tag("station", "KLAS")
//!     .time(1_767_225_600_000..1_767_312_000_000)
//!     .bucket(Duration::from_secs(3600), [Agg::avg("temp"), Agg::max("wind")]);
//! let mut rows = db.query(&q)?;
//! while let Some(batch) = rows.next_batch()? {
//!     println!("{:?} {:?} {:?}", batch.tags, batch.ts, batch.column("avg(temp)"));
//! }
//! db.close()?;
//! # Ok(())
//! # }
//! ```
//!
//! A [`Db`] is a cheap, cloneable handle that may be shared across threads. Queries run in
//! parallel, each on a consistent state; a write (one [`Writer::commit`]) waits for running
//! queries and blocks new ones while it applies. Durability follows [`SyncMode`]; any write-path
//! I/O error poisons the database, which must then be reopened (its log is replayed).

pub use tritan_query::{
    Agg, AggKind, Array, CmpOp, FieldFilter, Fill, GroupBy, Num, Query, RecordBatch, Rows, Select,
    TagFilter, Window, schema,
};
pub use tritan_storage::{
    Buckets, ColumnType, Compaction, CompactionMode, DbStats, Error, FieldDef, FloatBuckets,
    FloatHistogram, Histogram, Options, Precision, Result, Row, SeriesId, SyncMode, TableDef,
    Value, Values,
};

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;
use tritan_format::io::{Clock, Io, StdIo, SystemClock};
use tritan_storage::Batch;

/// A handle to an open database. Clones share it.
#[derive(Debug)]
pub struct Db<I: Io = StdIo, C: Clock = SystemClock> {
    inner: Arc<RwLock<Option<tritan_storage::Db<I, C>>>>,
}

impl<I: Io, C: Clock> Clone for Db<I, C> {
    fn clone(&self) -> Self {
        Db {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl Db<StdIo, SystemClock> {
    /// Opens (or creates) the database in `dir`, replaying its write-ahead log.
    pub fn open(dir: impl AsRef<Path>, opts: Options) -> Result<Self> {
        Ok(Db::from_storage(tritan_storage::Db::open_std(dir, opts)?))
    }
}

impl<I: Io, C: Clock> Db<I, C> {
    /// Opens the database in `dir` on any [`Io`] and [`Clock`] (e.g. a simulated disk).
    pub fn open_with(io: I, clock: C, dir: impl AsRef<Path>, opts: Options) -> Result<Self> {
        Ok(Db::from_storage(tritan_storage::Db::open(
            io, clock, dir, opts,
        )?))
    }

    fn from_storage(db: tritan_storage::Db<I, C>) -> Self {
        Db {
            inner: Arc::new(RwLock::new(Some(db))),
        }
    }

    fn read(&self) -> Result<Guard<'_, I, C>> {
        // A panic while holding the lock may have left the engine half-updated: refuse.
        let g = self.inner.read().map_err(|_| Error::Poisoned)?;
        if g.is_none() {
            return Err(Error::Invalid("database is closed".into()));
        }
        Ok(Guard(g))
    }

    fn write(&self) -> Result<GuardMut<'_, I, C>> {
        let g = self.inner.write().map_err(|_| Error::Poisoned)?;
        if g.is_none() {
            return Err(Error::Invalid("database is closed".into()));
        }
        Ok(GuardMut(g))
    }

    /// Creates a table with typed fields (in this order). Tags are free-form per series.
    pub fn create_table(&self, name: &str, fields: &[(&str, ColumnType)]) -> Result<()> {
        self.write()?.db().create_table(name, fields).map(|_| ())
    }

    /// A table's definition.
    pub fn table(&self, name: &str) -> Result<Option<TableDef>> {
        Ok(self.read()?.db().table(name).cloned())
    }

    /// Appends fields to a table. Existing points read them as null; writers may keep sending
    /// rows without them (missing trailing values are null).
    pub fn add_fields(&self, table: &str, fields: &[(&str, ColumnType)]) -> Result<()> {
        self.write()?.db().add_fields(table, fields)
    }

    /// The database's timestamp unit (fixed when it was created).
    pub fn precision(&self) -> Result<Precision> {
        Ok(self.read()?.db().precision())
    }

    /// Every table, in creation order.
    pub fn tables(&self) -> Result<Vec<TableDef>> {
        Ok(self.read()?.db().tables().to_vec())
    }

    /// The series of `table` matching every filter, with their tags (sorted by key), in id
    /// order.
    pub fn series_list(&self, table: &str, filters: &[TagFilter]) -> Result<Vec<(SeriesId, Tags)>> {
        let g = self.read()?;
        let db = g.db();
        Ok(db
            .find_series(table, filters)?
            .into_iter()
            .map(|s| {
                (
                    s,
                    db.series_def(s).map(|d| d.tags.clone()).unwrap_or_default(),
                )
            })
            .collect())
    }

    /// A write handle. Each handle buffers its own batch; handles may coexist (commits
    /// serialise).
    pub fn writer(&self) -> Writer<I, C> {
        Writer {
            db: self.clone(),
            batch: Batch::new(),
            series: HashMap::new(),
        }
    }

    /// Runs a query.
    pub fn query(&self, q: &Query) -> Result<Rows> {
        tritan_query::execute(self.read()?.db(), q)
    }

    /// Runs a query, calling `cancel` before each series; once it returns true the query
    /// stops with [`Error::Invalid`] ("query cancelled").
    pub fn query_with(&self, q: &Query, cancel: &dyn Fn() -> bool) -> Result<Rows> {
        tritan_query::execute_with(self.read()?.db(), q, cancel)
    }

    /// Runs `q` and applies `f` to each batch, returning the results in batch order. For raw
    /// selects `f` runs on the query's worker threads as each series is read, so per-series
    /// work (conversion, windowing) happens in parallel while the data is in cache and only
    /// what `f` returns is kept. `cancel` is polled as by [`query_with`](Self::query_with).
    pub fn query_map<T: Send>(
        &self,
        q: &Query,
        cancel: &dyn Fn() -> bool,
        f: &(dyn Fn(RecordBatch) -> T + Sync),
    ) -> Result<Vec<T>> {
        tritan_query::execute_map(self.read()?.db(), q, cancel, f)
    }

    /// The columns `q` returns after the timestamp, with their types (see
    /// [`tritan_query::schema`]).
    pub fn schema(&self, q: &Query) -> Result<Vec<(String, ColumnType)>> {
        let g = self.read()?;
        let table = g
            .db()
            .table(&q.table)
            .ok_or_else(|| Error::Invalid(format!("no table {:?}", q.table)))?;
        tritan_query::schema(table, &q.select)
    }

    /// Every point of one series in `[t0, t1]` (inclusive), merged and sorted.
    pub fn scan(&self, series: SeriesId, t0: i64, t1: i64) -> Result<Vec<Row>> {
        self.read()?.db().scan(series, t0, t1)
    }

    /// Makes every committed write durable.
    pub fn sync(&self) -> Result<()> {
        self.write()?.db().sync()
    }

    /// Seals all buffered points into blocks and truncates the log.
    pub fn checkpoint(&self) -> Result<()> {
        self.write()?.db().checkpoint()
    }

    /// Checkpoints, then compacts every closed day that is due (see [`CompactionMode`]), holding
    /// the database for the whole time. Returns the days compacted.
    pub fn compact(&self) -> Result<u64> {
        self.write()?.db().compact()
    }

    /// Checkpoints, then compacts every closed day overlapping `[t0, t1]` that holds more blocks
    /// than its rows need. Returns the days compacted.
    pub fn compact_range(&self, t0: i64, t1: i64) -> Result<u64> {
        self.write()?.db().compact_range(t0, t1)
    }

    /// Compacts the next day that qualifies (see [`Compaction`]), holding the database only to
    /// choose it and to publish the result: the merge runs on the calling thread meanwhile,
    /// while writes and queries carry on. Returns the day compacted (days since the epoch), or
    /// `None` if no day qualified or the day changed meanwhile. A closed day with unpublished
    /// blocks is checkpointed first. Call it from a background thread, with
    /// [`CompactionMode::Manual`] so that checkpoints do not compact on the writer's thread.
    pub fn compact_next(&self, which: Compaction) -> Result<Option<i32>>
    where
        I: Clone,
    {
        let (plan, io) = {
            let mut g = self.write()?;
            let db = g.db();
            let mut plan = db.plan_compaction(which)?;
            if plan.is_none() && db.compaction_waits_for_checkpoint() {
                db.checkpoint()?;
                plan = db.plan_compaction(which)?;
            }
            match plan {
                Some(plan) => (plan, db.io().clone()),
                None => return Ok(None),
            }
        };
        let day = plan.day();
        let built = match plan.build(&io) {
            Ok(built) => built,
            Err(_) if self.read()?.db().day_dropped(day) => return Ok(None),
            Err(e) => return Err(e),
        };
        Ok(self.write()?.db().commit_compaction(built)?.then_some(day))
    }

    /// How long until a recently written closed day turns quiet and may be due
    /// ([`Compaction::Due`]); `None` if none is waiting.
    pub fn compaction_due_in(&self) -> Result<Option<Duration>> {
        Ok(self.read()?.db().compaction_due_in())
    }

    /// Deletes every day partition before the day of `ts` (retention).
    pub fn drop_before(&self, ts: i64) -> Result<()> {
        self.write()?.db().drop_before(ts)
    }

    /// Counters and sizes.
    pub fn stats(&self) -> Result<DbStats> {
        Ok(self.read()?.db().stats())
    }

    /// Checkpoints and closes the database. Other handles then fail with an error.
    pub fn close(&self) -> Result<()> {
        let mut g = self.inner.write().map_err(|_| Error::Poisoned)?;
        match g.take() {
            Some(db) => db.close(),
            None => Ok(()),
        }
    }
}

/// A held read lock on an open database.
struct Guard<'a, I: Io, C: Clock>(RwLockReadGuard<'a, Option<tritan_storage::Db<I, C>>>);
/// A held write lock on an open database.
struct GuardMut<'a, I: Io, C: Clock>(RwLockWriteGuard<'a, Option<tritan_storage::Db<I, C>>>);

impl<I: Io, C: Clock> Guard<'_, I, C> {
    fn db(&self) -> &tritan_storage::Db<I, C> {
        // Checked open when the guard was taken; the lock keeps it so.
        self.0
            .as_ref()
            .unwrap_or_else(|| unreachable!("checked open"))
    }
}

impl<I: Io, C: Clock> GuardMut<'_, I, C> {
    fn db(&mut self) -> &mut tritan_storage::Db<I, C> {
        self.0
            .as_mut()
            .unwrap_or_else(|| unreachable!("checked open"))
    }
}

/// A series' tags, sorted by key.
pub type Tags = Vec<(String, String)>;

/// A series as a writer names it: table and tags (as given).
type SeriesKey = (String, Vec<(String, String)>);

/// One column of values for [`Writer::append_columns`], borrowed (no copy until the batch).
/// New value types may add variants.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub enum ColumnSlice<'a> {
    /// Floats.
    F64(&'a [f64]),
    /// Integers.
    I64(&'a [i64]),
    /// Booleans.
    Bool(&'a [bool]),
    /// Strings.
    Str(&'a [&'a str]),
    /// Native histograms (validated when the batch is written).
    Histogram(&'a [Histogram]),
}

impl ColumnSlice<'_> {
    fn len(&self) -> usize {
        match self {
            ColumnSlice::F64(v) => v.len(),
            ColumnSlice::I64(v) => v.len(),
            ColumnSlice::Bool(v) => v.len(),
            ColumnSlice::Str(v) => v.len(),
            ColumnSlice::Histogram(v) => v.len(),
        }
    }

    fn column_type(&self) -> ColumnType {
        match self {
            ColumnSlice::F64(_) => ColumnType::F64,
            ColumnSlice::I64(_) => ColumnType::I64,
            ColumnSlice::Bool(_) => ColumnType::Bool,
            ColumnSlice::Str(_) => ColumnType::Str,
            ColumnSlice::Histogram(_) => ColumnType::Histogram,
        }
    }

    fn get(&self, i: usize) -> Value {
        match self {
            ColumnSlice::F64(v) => Value::F64(v[i]),
            ColumnSlice::I64(v) => Value::I64(v[i]),
            ColumnSlice::Bool(v) => Value::Bool(v[i]),
            ColumnSlice::Str(v) => Value::Str(v[i].to_owned()),
            ColumnSlice::Histogram(v) => Value::from(v[i].clone()),
        }
    }
}

/// A named field column for [`Writer::append_columns`]: its values and, if it has nulls, a
/// validity mask (`false` = null).
#[derive(Debug, Clone, Copy)]
pub struct FieldColumn<'a> {
    /// The field's name.
    pub name: &'a str,
    /// One value per row (any value where the row is null).
    pub values: ColumnSlice<'a>,
    /// Per row, whether the value is present; `None` = no nulls.
    pub validity: Option<&'a [bool]>,
}

impl<'a> FieldColumn<'a> {
    /// A column without nulls.
    pub fn new(name: &'a str, values: ColumnSlice<'a>) -> FieldColumn<'a> {
        FieldColumn {
            name,
            values,
            validity: None,
        }
    }

    /// The same column with a validity mask.
    pub fn with_validity(self, validity: &'a [bool]) -> FieldColumn<'a> {
        FieldColumn {
            validity: Some(validity),
            ..self
        }
    }
}

/// Buffers points and commits them as one atomic batch.
#[derive(Debug)]
pub struct Writer<I: Io = StdIo, C: Clock = SystemClock> {
    db: Db<I, C>,
    batch: Batch,
    /// (table, tags as given) -> (series, number of fields).
    series: HashMap<SeriesKey, (SeriesId, usize)>,
}

impl<I: Io, C: Clock> Writer<I, C> {
    /// Adds a point to the batch: one value per field of `table`, in field order (`None` or a
    /// missing trailing value is null). The series (table plus tags) is created on first use.
    /// A point with the timestamp of an existing one merges into it field by field (last write
    /// wins; nulls do not erase).
    pub fn append<V: Clone + Into<Option<Value>>>(
        &mut self,
        table: &str,
        tags: &[(&str, &str)],
        ts: i64,
        values: &[V],
    ) -> Result<()> {
        let key = (
            table.to_owned(),
            tags.iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        );
        let (id, n_fields) = match self.series.get(&key) {
            Some(&known) => known,
            None => {
                let mut g = self.db.write()?;
                let db = g.db();
                let id = db.series(table, tags)?;
                let n = db.table(table).map_or(0, |t| t.fields.len());
                self.series.insert(key, (id, n));
                (id, n)
            }
        };
        let mut row: Vec<Option<Value>> = values.iter().cloned().map(Into::into).collect();
        if row.len() < n_fields {
            row.resize(n_fields, None);
        }
        self.batch.push_iter(id, ts, row);
        Ok(())
    }

    /// Adds many points at once, column by column: for each row, its tags (one column per tag
    /// key), its timestamp and the given fields by name, in any order (fields not given are
    /// null). Every column has one entry per row. The call checks the columns (lengths,
    /// names, types) before buffering anything: on error the batch is unchanged. Series are
    /// created on first use, as with [`append`](Self::append).
    pub fn append_columns(
        &mut self,
        table: &str,
        tags: &[(&str, &[&str])],
        ts: &[i64],
        fields: &[FieldColumn<'_>],
    ) -> Result<()> {
        let n = ts.len();
        let def = self
            .db
            .table(table)?
            .ok_or_else(|| Error::Invalid(format!("no table {table:?}")))?;
        // Per field of the table, in order: its column, if given.
        let mut by_pos: Vec<Option<&FieldColumn<'_>>> = vec![None; def.fields.len()];
        for c in fields {
            let pos = def
                .fields
                .iter()
                .position(|f| f.name == c.name)
                .ok_or_else(|| {
                    Error::Invalid(format!("table {table:?} has no field {:?}", c.name))
                })?;
            if by_pos[pos].is_some() {
                return Err(Error::Invalid(format!("field {:?} given twice", c.name)));
            }
            let want = def.fields[pos].column_type;
            if c.values.column_type() != want {
                return Err(Error::Invalid(format!(
                    "field {:?} is {want:?}, got a {:?} column",
                    c.name,
                    c.values.column_type()
                )));
            }
            if c.values.len() != n || c.validity.is_some_and(|v| v.len() != n) {
                return Err(Error::Invalid(format!(
                    "field {:?}: every column needs {n} entries, one per timestamp",
                    c.name
                )));
            }
            by_pos[pos] = Some(c);
        }
        if let Some((k, _)) = tags.iter().find(|(_, v)| v.len() != n) {
            return Err(Error::Invalid(format!(
                "tag {k:?}: every column needs {n} entries, one per timestamp"
            )));
        }
        // Series per run of equal tags (bulk data usually comes sorted by series).
        let mut ids = Vec::with_capacity(n);
        let mut known: HashMap<Vec<&str>, SeriesId> = HashMap::new();
        let mut last: Option<(usize, SeriesId)> = None;
        for r in 0..n {
            let same = last.is_some_and(|(p, _)| tags.iter().all(|(_, v)| v[p] == v[r]));
            let id = match last {
                Some((_, id)) if same => id,
                _ => {
                    let key: Vec<&str> = tags.iter().map(|(_, v)| v[r]).collect();
                    match known.get(&key) {
                        Some(&id) => id,
                        None => {
                            let pairs: Vec<(&str, &str)> =
                                tags.iter().map(|(k, v)| (*k, v[r])).collect();
                            let id = self.series(table, &pairs)?;
                            known.insert(key, id);
                            id
                        }
                    }
                }
            };
            last = Some((r, id));
            ids.push(id);
        }
        for (r, (&id, &t)) in ids.iter().zip(ts).enumerate() {
            self.batch.push_iter(
                id,
                t,
                by_pos.iter().map(|c| {
                    c.filter(|c| c.validity.is_none_or(|v| v[r]))
                        .map(|c| c.values.get(r))
                }),
            );
        }
        Ok(())
    }

    /// Adds a point to an already known series (see [`Writer::series`]).
    pub fn append_to(&mut self, series: SeriesId, ts: i64, values: &[Option<Value>]) {
        self.batch.push(series, ts, values);
    }

    /// The id of a series, created if new (a logged change, committed at once).
    pub fn series(&mut self, table: &str, tags: &[(&str, &str)]) -> Result<SeriesId> {
        self.db.write()?.db().series(table, tags)
    }

    /// Points buffered since the last commit.
    pub fn len(&self) -> usize {
        self.batch.len()
    }

    /// True if nothing is buffered.
    pub fn is_empty(&self) -> bool {
        self.batch.is_empty()
    }

    /// Writes the buffered points as one atomic batch; returns its log sequence number. On
    /// error nothing of the batch is applied, and the batch stays buffered.
    pub fn commit(&mut self) -> Result<u64> {
        let lsn = self.db.write()?.db().write(&self.batch)?;
        self.batch.clear();
        Ok(lsn)
    }

    /// Drops the buffered points.
    pub fn rollback(&mut self) {
        self.batch.clear();
    }
}
