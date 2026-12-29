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

/// A point ready to write: table, tags, timestamp (database units) and named fields.
#[derive(Debug, Clone, PartialEq)]
pub struct WritePoint {
    /// Table.
    pub table: String,
    /// Tags.
    pub tags: Vec<(String, String)>,
    /// Timestamp in database units.
    pub ts: i64,
    /// Fields.
    pub fields: Vec<(String, FieldValue)>,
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
    points: Vec<WritePoint>,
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
    pub fn write(&self, points: Vec<WritePoint>) -> Result<(), WriteError> {
        if points.is_empty() {
            return Ok(());
        }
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
        if !self.tables.contains_key(table) {
            if let Some(def) = db.table(table).map_err(engine_error)? {
                let fields = def
                    .fields
                    .iter()
                    .enumerate()
                    .map(|(i, f)| (f.name.clone(), (i, f.column_type)))
                    .collect();
                self.tables.insert(table.to_owned(), fields);
            }
        }
        Ok(())
    }
}

fn column_type(v: &FieldValue) -> ColumnType {
    match v {
        FieldValue::F64(_) => ColumnType::F64,
        FieldValue::I64(_) | FieldValue::U64(_) => ColumnType::I64,
        FieldValue::Bool(_) => ColumnType::Bool,
        FieldValue::Str(_) => ColumnType::Str,
    }
}

fn type_name(t: ColumnType) -> &'static str {
    match t {
        ColumnType::F64 => "float",
        ColumnType::I64 => "integer",
        ColumnType::Bool => "boolean",
        ColumnType::Str => "string",
    }
}

/// Checks a request against the schema (types agree, within the request too), creates the
/// tables and fields it needs, then appends its points to the writer's batch.
fn stage(
    db: &Db,
    schema: &mut Schema,
    w: &mut tritan::Writer,
    points: &[WritePoint],
) -> Result<(), WriteError> {
    // Pass 1: types. New fields: table -> (name, type) in first-seen order.
    let mut new: Vec<(String, Vec<(String, ColumnType)>)> = Vec::new();
    for p in points {
        schema.load(db, &p.table)?;
        let known = schema.tables.get(&p.table);
        for (name, v) in &p.fields {
            if let FieldValue::U64(u) = v {
                if i64::try_from(*u).is_err() {
                    return Err(WriteError::Invalid(format!(
                        "field {name:?}: unsigned value {u} exceeds the integer range"
                    )));
                }
            }
            let ty = column_type(v);
            let have = known
                .and_then(|f| f.get(name))
                .map(|&(_, t)| t)
                .or_else(|| {
                    new.iter()
                        .find(|(t, _)| *t == p.table)
                        .and_then(|(_, fs)| fs.iter().find(|(n, _)| n == name))
                        .map(|&(_, t)| t)
                });
            match have {
                Some(t) if t != ty => {
                    return Err(WriteError::Invalid(format!(
                        "field type conflict: {:?}.{name:?} is {}, got {}",
                        p.table,
                        type_name(t),
                        type_name(ty)
                    )));
                }
                Some(_) => {}
                None => match new.iter_mut().find(|(t, _)| *t == p.table) {
                    Some((_, fs)) => fs.push((name.clone(), ty)),
                    None => new.push((p.table.clone(), vec![(name.clone(), ty)])),
                },
            }
        }
    }
    // Pass 2: schema changes.
    for (table, fields) in new {
        let defs: Vec<(&str, ColumnType)> = fields.iter().map(|(n, t)| (n.as_str(), *t)).collect();
        if schema.tables.contains_key(&table) {
            db.add_fields(&table, &defs).map_err(engine_error)?;
        } else {
            db.create_table(&table, &defs).map_err(engine_error)?;
        }
        schema.tables.remove(&table);
        schema.load(db, &table)?;
    }
    // Pass 3: append.
    let mut row: Vec<Option<Value>> = Vec::new();
    for p in points {
        let fields = schema
            .tables
            .get(&p.table)
            .ok_or_else(|| WriteError::Internal("schema out of step".into()))?;
        row.clear();
        row.resize(fields.len(), None);
        for (name, v) in &p.fields {
            let &(i, _) = fields
                .get(name)
                .ok_or_else(|| WriteError::Internal("schema out of step".into()))?;
            row[i] = Some(match v {
                FieldValue::F64(x) => Value::F64(*x),
                FieldValue::I64(x) => Value::I64(*x),
                FieldValue::U64(x) => Value::I64(*x as i64), // range checked in pass 1
                FieldValue::Bool(x) => Value::Bool(*x),
                FieldValue::Str(x) => Value::Str(x.clone()),
            });
        }
        // Trailing nulls need not be sent.
        let n = row.iter().rposition(Option::is_some).map_or(0, |i| i + 1);
        let tags: Vec<(&str, &str)> = p
            .tags
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        w.append(&p.table, &tags, p.ts, &row[..n])
            .map_err(engine_error)?;
    }
    Ok(())
}
