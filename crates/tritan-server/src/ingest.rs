//! The write path: a bounded queue in front of one writer thread.
//!
//! A request parses its body on its own connection thread, then queues the points; a full
//! queue answers 429 at once. The writer thread takes every queued request it can (group
//! commit), checks each against the schema, creates tables and fields as needed (schema on
//! write), appends all points and commits once, then answers every request. With
//! `SyncMode::Always` an answer therefore means durable, at one fsync per group rather than per
//! request. A request is atomic: if any of its points is refused, none of them is written.

use crate::lp::FieldValue;
use crate::metrics::Metrics;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, SyncSender, TrySendError};
use std::thread::JoinHandle;
use tritan::{ColumnType, Db, Value};

/// The points of one write request, compactly: table names, tag keys and values and field
/// names are stored once per request and referred to by id, so a point costs its timestamp,
/// a few ids and its values (a request of 20k points holds a handful of distinct names).
#[derive(Debug, Default)]
pub struct Points {
    /// Interned names and tag values.
    names: Vec<Box<str>>,
    index: HashMap<Box<str>, u32>,
    /// String field values, not interned.
    strs: Vec<String>,
    /// Histogram field values.
    hists: Vec<tritan::Histogram>,
    rows: Vec<Row>,
    /// (key, value) name ids; a row's tags end at its `tags_end`.
    tags: Vec<(u32, u32)>,
    /// (name id, value); a row's fields end at its `fields_end`.
    fields: Vec<(u32, Field)>,
}

#[derive(Debug, Clone, Copy)]
struct Row {
    table: u32,
    ts: i64,
    tags_end: u32,
    fields_end: u32,
}

/// A field value; strings index [`Points::strs`], histograms [`Points::hists`].
#[derive(Debug, Clone, Copy, PartialEq)]
enum Field {
    F64(f64),
    I64(i64),
    U64(u64),
    Bool(bool),
    Str(u32),
    Hist(u32),
}

/// One point of a [`Points`], as ids into it.
struct RowRef<'p> {
    table: u32,
    ts: i64,
    tags: &'p [(u32, u32)],
    fields: &'p [(u32, Field)],
}

impl Points {
    /// No points.
    pub fn new() -> Points {
        Points::default()
    }

    /// The number of points.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// True if there are no points.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    fn intern(&mut self, s: &str) -> u32 {
        if let Some(&id) = self.index.get(s) {
            return id;
        }
        let id = u32::try_from(self.names.len()).unwrap_or(u32::MAX);
        self.names.push(s.into());
        self.index.insert(s.into(), id);
        id
    }

    fn name(&self, id: u32) -> &str {
        self.names.get(id as usize).map_or("", |s| s)
    }

    /// Adds a point: table, tags, timestamp (database units) and named fields.
    pub fn push<'s>(
        &mut self,
        table: &str,
        tags: impl IntoIterator<Item = (&'s str, &'s str)>,
        ts: i64,
        fields: impl IntoIterator<Item = (&'s str, FieldValue)>,
    ) {
        let table = self.intern(table);
        for (k, v) in tags {
            let t = (self.intern(k), self.intern(v));
            self.tags.push(t);
        }
        for (k, v) in fields {
            let k = self.intern(k);
            let v = match v {
                FieldValue::F64(x) => Field::F64(x),
                FieldValue::I64(x) => Field::I64(x),
                FieldValue::U64(x) => Field::U64(x),
                FieldValue::Bool(x) => Field::Bool(x),
                FieldValue::Str(x) => {
                    self.strs.push(x);
                    Field::Str(u32::try_from(self.strs.len() - 1).unwrap_or(u32::MAX))
                }
                FieldValue::Histogram(h) => {
                    self.hists.push(*h);
                    Field::Hist(u32::try_from(self.hists.len() - 1).unwrap_or(u32::MAX))
                }
            };
            self.fields.push((k, v));
        }
        self.rows.push(Row {
            table,
            ts,
            tags_end: u32::try_from(self.tags.len()).unwrap_or(u32::MAX),
            fields_end: u32::try_from(self.fields.len()).unwrap_or(u32::MAX),
        });
    }

    /// Ready to queue: drops the build-time index.
    fn seal(&mut self) {
        self.index = HashMap::new();
    }

    fn rows(&self) -> impl Iterator<Item = RowRef<'_>> {
        let mut t0 = 0;
        let mut f0 = 0;
        self.rows.iter().map(move |r| {
            let (t1, f1) = (r.tags_end as usize, r.fields_end as usize);
            let row = RowRef {
                table: r.table,
                ts: r.ts,
                tags: &self.tags[t0..t1],
                fields: &self.fields[f0..f1],
            };
            (t0, f0) = (t1, f1);
            row
        })
    }
}

/// Why a write failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteError {
    /// The queue is full: retry later (429).
    Busy,
    /// The request is invalid (400), e.g. a field type conflict.
    Invalid(String),
    /// The database failed (500).
    Internal(String),
}

struct Job {
    points: Points,
    reply: mpsc::Sender<Result<(), WriteError>>,
}

/// The queue's sending side; cheap to clone.
#[derive(Clone)]
pub struct Ingest {
    tx: SyncSender<Job>,
    metrics: Arc<Metrics>,
}

impl Ingest {
    /// Starts the writer thread with a queue of `capacity` requests.
    pub fn start(db: Db, capacity: usize, metrics: Arc<Metrics>) -> (Ingest, JoinHandle<()>) {
        let (tx, rx) = mpsc::sync_channel(capacity.max(1));
        let m = Arc::clone(&metrics);
        let handle = std::thread::Builder::new()
            .name("tritan-writer".into())
            .spawn(move || writer_loop(db, rx, m))
            .unwrap_or_else(|e| unreachable!("cannot spawn the writer thread: {e}"));
        (Ingest { tx, metrics }, handle)
    }

    /// Queues the points and waits for the commit.
    pub fn write(&self, mut points: Points) -> Result<(), WriteError> {
        if points.is_empty() {
            return Ok(());
        }
        points.seal();
        let (reply, rx) = mpsc::channel();
        match self.tx.try_send(Job { points, reply }) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                self.metrics.inc(&self.metrics.ingest_rejected_busy);
                return Err(WriteError::Busy);
            }
            Err(TrySendError::Disconnected(_)) => {
                return Err(WriteError::Internal("the writer has stopped".into()));
            }
        }
        rx.recv()
            .unwrap_or_else(|_| Err(WriteError::Internal("the writer has stopped".into())))
    }
}

/// Most requests folded into one commit.
const MAX_GROUP: usize = 256;

fn writer_loop(db: Db, rx: Receiver<Job>, metrics: Arc<Metrics>) {
    let mut schema = Schema::default();
    let mut w = db.writer();
    while let Ok(first) = rx.recv() {
        let mut group = vec![first];
        while group.len() < MAX_GROUP {
            match rx.try_recv() {
                Ok(j) => group.push(j),
                Err(_) => break,
            }
        }
        // Stage every acceptable request; answer refused ones now.
        let mut staged = Vec::with_capacity(group.len());
        for job in group {
            match stage(&db, &mut schema, &mut w, &job.points) {
                Ok(()) => staged.push(job),
                Err(e) => {
                    w.rollback();
                    // Re-stage the requests already accepted in this group.
                    let mut ok = Vec::new();
                    for j in staged.drain(..) {
                        match stage(&db, &mut schema, &mut w, &j.points) {
                            Ok(()) => ok.push(j),
                            Err(e) => {
                                let _ = j.reply.send(Err(e));
                            }
                        }
                    }
                    staged = ok;
                    metrics.inc(&metrics.ingest_rejected_invalid);
                    let _ = job.reply.send(Err(e));
                }
            }
        }
        if staged.is_empty() {
            continue;
        }
        let points: usize = staged.iter().map(|j| j.points.len()).sum();
        match w.commit() {
            Ok(_) => {
                metrics.add(&metrics.ingest_points, points as u64);
                metrics.add(&metrics.ingest_requests, staged.len() as u64);
                metrics.inc(&metrics.ingest_commits);
                for j in staged {
                    let _ = j.reply.send(Ok(()));
                }
            }
            Err(tritan::Error::Invalid(_)) if staged.len() > 1 => {
                // One request is refused by the engine (e.g. past retention): commit one by one.
                w.rollback();
                for j in staged {
                    let r = stage(&db, &mut schema, &mut w, &j.points).and_then(|()| {
                        w.commit().map(|_| ()).map_err(|e| {
                            w.rollback();
                            engine_error(e)
                        })
                    });
                    match &r {
                        Ok(()) => {
                            metrics.add(&metrics.ingest_points, j.points.len() as u64);
                            metrics.inc(&metrics.ingest_requests);
                            metrics.inc(&metrics.ingest_commits);
                        }
                        Err(_) => metrics.inc(&metrics.ingest_rejected_invalid),
                    }
                    let _ = j.reply.send(r);
                }
            }
            Err(e) => {
                w.rollback();
                let e = engine_error(e);
                for j in staged {
                    let _ = j.reply.send(Err(e.clone()));
                }
            }
        }
    }
}

fn engine_error(e: tritan::Error) -> WriteError {
    match e {
        tritan::Error::Invalid(m) => WriteError::Invalid(m),
        e => WriteError::Internal(e.to_string()),
    }
}

/// The writer's view of table schemas: field name -> (position, type).
#[derive(Default)]
struct Schema {
    tables: HashMap<String, HashMap<String, (usize, ColumnType)>>,
}

impl Schema {
    fn load(&mut self, db: &Db, table: &str) -> Result<(), WriteError> {
        if !self.tables.contains_key(table)
            && let Some(def) = db.table(table).map_err(engine_error)?
        {
            let fields = def
                .fields
                .iter()
                .enumerate()
                .map(|(i, f)| (f.name.clone(), (i, f.column_type)))
                .collect();
            self.tables.insert(table.to_owned(), fields);
        }
        Ok(())
    }
}

fn column_type(v: &Field) -> ColumnType {
    match v {
        Field::F64(_) => ColumnType::F64,
        Field::I64(_) | Field::U64(_) => ColumnType::I64,
        Field::Bool(_) => ColumnType::Bool,
        Field::Str(_) => ColumnType::Str,
        Field::Hist(_) => ColumnType::Histogram,
    }
}

fn type_name(t: ColumnType) -> &'static str {
    match t {
        ColumnType::F64 => "float",
        ColumnType::I64 => "integer",
        ColumnType::Bool => "boolean",
        ColumnType::Str => "string",
        ColumnType::Histogram => "histogram",
    }
}

/// Checks a request against the schema (types agree, within the request too), creates the
/// tables and fields it needs, then appends its points to the writer's batch.
fn stage(
    db: &Db,
    schema: &mut Schema,
    w: &mut tritan::Writer,
    points: &Points,
) -> Result<(), WriteError> {
    // Pass 1: types, each (table, field) pair checked once. New fields: table -> (name, type)
    // in first-seen order.
    let mut seen: HashMap<(u32, u32), ColumnType> = HashMap::new();
    let mut new: Vec<(&str, Vec<(&str, ColumnType)>)> = Vec::new();
    for p in points.rows() {
        for &(name_id, v) in p.fields {
            if let Field::U64(u) = v
                && i64::try_from(u).is_err()
            {
                return Err(WriteError::Invalid(format!(
                    "field {:?}: unsigned value {u} exceeds the integer range",
                    points.name(name_id)
                )));
            }
            let ty = column_type(&v);
            let have = match seen.get(&(p.table, name_id)) {
                Some(&t) => t,
                None => {
                    let (table, name) = (points.name(p.table), points.name(name_id));
                    schema.load(db, table)?;
                    let known = schema
                        .tables
                        .get(table)
                        .and_then(|f| f.get(name))
                        .map(|&(_, t)| t);
                    if known.is_none() {
                        match new.iter_mut().find(|(t, _)| *t == table) {
                            Some((_, fs)) => fs.push((name, ty)),
                            None => new.push((table, vec![(name, ty)])),
                        }
                    }
                    let t = known.unwrap_or(ty);
                    seen.insert((p.table, name_id), t);
                    t
                }
            };
            if have != ty {
                return Err(WriteError::Invalid(format!(
                    "field type conflict: {:?}.{:?} is {}, got {}",
                    points.name(p.table),
                    points.name(name_id),
                    type_name(have),
                    type_name(ty)
                )));
            }
        }
        if p.fields.is_empty() {
            schema.load(db, points.name(p.table))?;
        }
    }
    // Pass 2: schema changes.
    for (table, defs) in new {
        if schema.tables.contains_key(table) {
            db.add_fields(table, &defs).map_err(engine_error)?;
        } else {
            db.create_table(table, &defs).map_err(engine_error)?;
        }
        schema.tables.remove(table);
        schema.load(db, table)?;
    }
    // Pass 3: append. Field positions resolved once per (table, field).
    let mut slots: HashMap<(u32, u32), usize> = HashMap::new();
    let mut row: Vec<Option<Value>> = Vec::new();
    let mut tags: Vec<(&str, &str)> = Vec::new();
    for p in points.rows() {
        let table = points.name(p.table);
        let fields = schema
            .tables
            .get(table)
            .ok_or_else(|| WriteError::Internal("schema out of step".into()))?;
        row.clear();
        row.resize(fields.len(), None);
        for &(name_id, v) in p.fields {
            let i = match slots.get(&(p.table, name_id)) {
                Some(&i) => i,
                None => {
                    let &(i, _) = fields
                        .get(points.name(name_id))
                        .ok_or_else(|| WriteError::Internal("schema out of step".into()))?;
                    slots.insert((p.table, name_id), i);
                    i
                }
            };
            row[i] = Some(match v {
                Field::F64(x) => Value::F64(x),
                Field::I64(x) => Value::I64(x),
                Field::U64(x) => Value::I64(x as i64), // range checked in pass 1
                Field::Bool(x) => Value::Bool(x),
                Field::Str(x) => {
                    Value::Str(points.strs.get(x as usize).cloned().unwrap_or_default())
                }
                Field::Hist(x) => Value::Histogram(Box::new(
                    points.hists.get(x as usize).cloned().unwrap_or_default(),
                )),
            });
        }
        // Trailing nulls need not be sent.
        let n = row.iter().rposition(Option::is_some).map_or(0, |i| i + 1);
        tags.clear();
        tags.extend(
            p.tags
                .iter()
                .map(|&(k, v)| (points.name(k), points.name(v))),
        );
        w.append(table, &tags, p.ts, &row[..n])
            .map_err(engine_error)?;
    }
    Ok(())
}
