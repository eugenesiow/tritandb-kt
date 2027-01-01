//! Query results as JSON, JSON Lines, CSV or an Arrow IPC stream, written in chunks of about
//! 1 MB.
//!
//! - `json`: an array of objects, one per row (`[{"time": "...", "host": "a", "v": 1.5}]`).
//! - `jsonl`: one object per line.
//! - `csv`: a header row, then RFC 4180 rows (nulls empty).
//! - `arrow`: an Arrow IPC stream (`application/vnd.apache.arrow.stream`), record batches of
//!   up to 65,536 rows; the time column is a UTC timestamp in the database's unit.
//!
//! In text formats times are RFC 3339 UTC, and NaN and infinities are null.

use crate::arrow::{self, ArrowColumn, ArrowType};
use crate::http::Chunked;
use crate::json_str;
use crate::sql::{OutCol, Plan};
use crate::timefmt::format_rfc3339;
use std::fmt::Write as _;
use std::io;
use tritan::{ColumnType, RecordBatch, Value};

/// An output format.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// JSON array of objects.
    Json,
    /// JSON Lines.
    Jsonl,
    /// CSV.
    Csv,
    /// Arrow IPC stream.
    Arrow,
}

impl Format {
    /// Parses a `format` parameter.
    pub fn parse(s: &str) -> Option<Format> {
        Some(match s.to_ascii_lowercase().as_str() {
            "json" => Format::Json,
            "jsonl" | "ndjson" => Format::Jsonl,
            "csv" => Format::Csv,
            "arrow" => Format::Arrow,
            _ => return None,
        })
    }

    /// The format an `Accept` header asks for, if any.
    pub fn from_accept(accept: &str) -> Option<Format> {
        let a = accept.to_ascii_lowercase();
        if a.contains("application/vnd.apache.arrow.stream") {
            Some(Format::Arrow)
        } else if a.contains("text/csv") {
            Some(Format::Csv)
        } else if a.contains("application/jsonl") || a.contains("application/x-ndjson") {
            Some(Format::Jsonl)
        } else if a.contains("application/json") {
            Some(Format::Json)
        } else {
            None
        }
    }

    /// The response content type.
    pub fn content_type(self) -> &'static str {
        match self {
            Format::Json => "application/json",
            Format::Jsonl => "application/jsonl",
            Format::Csv => "text/csv; charset=utf-8; header=present",
            Format::Arrow => "application/vnd.apache.arrow.stream",
        }
    }
}

pub use crate::sql::row_order;

/// Row `r`'s value of column `c`; `fixed` replaces the time (InfluxQL aggregates without
/// `GROUP BY time` report the range start).
pub(crate) fn cell(c: &OutCol, batch: &RecordBatch, r: usize, fixed: Option<i64>) -> Cell {
    match c {
        OutCol::Time(_) => Cell::Time(fixed.unwrap_or(batch.ts[r])),
        OutCol::Tag { key, .. } => match batch.tags.iter().find(|(k, _)| k == key) {
            Some((_, v)) => Cell::V(Value::Str(v.clone())),
            None => Cell::Null,
        },
        OutCol::Value { index, .. } => match batch.columns.get(*index).and_then(|a| a.get(r)) {
            Some(v) => Cell::V(v),
            None => Cell::Null,
        },
    }
}

/// One output value.
pub(crate) enum Cell {
    /// A timestamp.
    Time(i64),
    /// A value.
    V(Value),
    /// Null.
    Null,
}

fn json_cell(out: &mut String, c: Cell, per_second: i64) {
    match c {
        Cell::Time(t) => out.push_str(&json_str(&format_rfc3339(t, per_second))),
        Cell::Null => out.push_str("null"),
        Cell::V(Value::F64(x)) if x.is_finite() => {
            let _ = write!(out, "{x:?}");
        }
        Cell::V(Value::F64(_)) => out.push_str("null"),
        Cell::V(Value::I64(x)) => {
            let _ = write!(out, "{x}");
        }
        Cell::V(Value::Bool(x)) => out.push_str(if x { "true" } else { "false" }),
        Cell::V(Value::Str(s)) => out.push_str(&json_str(&s)),
        Cell::V(Value::Histogram(h)) => match tritan_sql::histogram_json(&h) {
            Some(j) => out.push_str(&j),
            None => out.push_str("null"),
        },
    }
}

fn csv_field(out: &mut String, s: &str) {
    if s.contains([',', '"', '\n', '\r']) {
        out.push('"');
        out.push_str(&s.replace('"', "\"\""));
        out.push('"');
    } else {
        out.push_str(s);
    }
}

fn csv_cell(out: &mut String, c: Cell, per_second: i64) {
    match c {
        Cell::Time(t) => out.push_str(&format_rfc3339(t, per_second)),
        Cell::Null => {}
        Cell::V(Value::F64(x)) if x.is_finite() => {
            let _ = write!(out, "{x:?}");
        }
        Cell::V(Value::F64(_)) => {}
        Cell::V(Value::I64(x)) => {
            let _ = write!(out, "{x}");
        }
        Cell::V(Value::Bool(x)) => out.push_str(if x { "true" } else { "false" }),
        Cell::V(Value::Str(s)) => csv_field(out, &s),
        Cell::V(Value::Histogram(h)) => {
            if let Some(j) = tritan_sql::histogram_json(&h) {
                csv_field(out, &j);
            }
        }
    }
}

/// Rows per Arrow record batch.
const ARROW_ROWS: usize = 65_536;

fn arrow_type(c: &OutCol, per_second: i64) -> ArrowType {
    match c {
        OutCol::Time(_) => ArrowType::Timestamp(per_second),
        OutCol::Tag { .. } => ArrowType::Utf8,
        OutCol::Value { ty, .. } => match ty {
            ColumnType::F64 => ArrowType::Float64,
            ColumnType::I64 => ArrowType::Int64,
            ColumnType::Bool => ArrowType::Bool,
            ColumnType::Str | ColumnType::Histogram => ArrowType::Utf8,
        },
    }
}

/// Writes the result. `cancelled` is polled between chunks; a write error (the client went
/// away) stops early.
pub fn write(
    format: Format,
    plan: &Plan,
    batches: &[RecordBatch],
    per_second: i64,
    out: &mut Chunked<'_>,
) -> io::Result<()> {
    let rows = row_order(plan, batches);
    let cols = &plan.columns;
    match format {
        Format::Json | Format::Jsonl => {
            let keys: Vec<String> = cols.iter().map(|c| json_str(c.name())).collect();
            let mut s = String::new();
            if format == Format::Json {
                s.push('[');
            }
            for (i, &(b, r)) in rows.iter().enumerate() {
                if format == Format::Json && i > 0 {
                    s.push(',');
                }
                s.push('{');
                for (j, c) in cols.iter().enumerate() {
                    if j > 0 {
                        s.push(',');
                    }
                    s.push_str(&keys[j]);
                    s.push(':');
                    json_cell(&mut s, cell(c, &batches[b], r, plan.fixed_time), per_second);
                }
                s.push('}');
                if format == Format::Jsonl {
                    s.push('\n');
                }
                if s.len() >= 64 << 10 {
                    out.buf().extend_from_slice(s.as_bytes());
                    s.clear();
                    out.maybe_flush()?;
                }
            }
            if format == Format::Json {
                s.push(']');
            }
            out.buf().extend_from_slice(s.as_bytes());
        }
        Format::Csv => {
            let mut s = String::new();
            for (j, c) in cols.iter().enumerate() {
                if j > 0 {
                    s.push(',');
                }
                csv_field(&mut s, c.name());
            }
            s.push_str("\r\n");
            for &(b, r) in &rows {
                for (j, c) in cols.iter().enumerate() {
                    if j > 0 {
                        s.push(',');
                    }
                    csv_cell(&mut s, cell(c, &batches[b], r, plan.fixed_time), per_second);
                }
                s.push_str("\r\n");
                if s.len() >= 64 << 10 {
                    out.buf().extend_from_slice(s.as_bytes());
                    s.clear();
                    out.maybe_flush()?;
                }
            }
            out.buf().extend_from_slice(s.as_bytes());
        }
        Format::Arrow => arrow_rows(plan, batches, &rows, per_second, out)?,
    }
    out.maybe_flush()
}

/// Where an Arrow stream goes: a buffer, drained now and then.
trait Sink {
    fn buf(&mut self) -> &mut Vec<u8>;
    fn maybe_flush(&mut self) -> io::Result<()>;
}

impl Sink for Chunked<'_> {
    fn buf(&mut self) -> &mut Vec<u8> {
        Chunked::buf(self)
    }
    fn maybe_flush(&mut self) -> io::Result<()> {
        Chunked::maybe_flush(self)
    }
}

impl Sink for Vec<u8> {
    fn buf(&mut self) -> &mut Vec<u8> {
        self
    }
    fn maybe_flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn arrow_rows(
    plan: &Plan,
    batches: &[RecordBatch],
    rows: &[(usize, usize)],
    per_second: i64,
    out: &mut impl Sink,
) -> io::Result<()> {
    let cols = &plan.columns;
    let types: Vec<ArrowType> = cols.iter().map(|c| arrow_type(c, per_second)).collect();
    let fields: Vec<(String, ArrowType, bool)> = cols
        .iter()
        .zip(&types)
        .map(|(c, &t)| (c.name().to_owned(), t, !matches!(c, OutCol::Time(_))))
        .collect();
    arrow::schema_message(&fields, out.buf());
    let mut builders: Vec<ArrowColumn> = types.iter().map(|&t| ArrowColumn::new(t)).collect();
    for chunk in rows.chunks(ARROW_ROWS) {
        for (c, col) in cols.iter().zip(&mut builders) {
            col.clear();
            for &(b, r) in chunk {
                push_arrow(col, cell(c, &batches[b], r, plan.fixed_time));
            }
        }
        arrow::batch_message(&builders, out.buf());
        out.maybe_flush()?;
    }
    arrow::end_of_stream(out.buf());
    Ok(())
}

/// The result as one Arrow IPC stream in memory, laid out as `format=arrow` sends it.
pub fn arrow_stream(plan: &Plan, batches: &[RecordBatch], per_second: i64) -> Vec<u8> {
    let rows = row_order(plan, batches);
    let mut out = Vec::new();
    // Writing to a Vec cannot fail.
    let _ = arrow_rows(plan, batches, &rows, per_second, &mut out);
    out
}

fn push_arrow(col: &mut ArrowColumn, c: Cell) {
    match (col, c) {
        (ArrowColumn::I64(d, v), Cell::Time(t))
        | (ArrowColumn::I64(d, v), Cell::V(Value::I64(t))) => {
            d.push(t);
            v.push(true);
        }
        (ArrowColumn::F64(d, v), Cell::V(Value::F64(x))) => {
            d.push(x);
            v.push(true);
        }
        (ArrowColumn::Bool(d, v), Cell::V(Value::Bool(x))) => {
            d.push(x);
            v.push(true);
        }
        (ArrowColumn::Str(d, v), Cell::V(Value::Str(s))) => {
            d.push(s);
            v.push(true);
        }
        (ArrowColumn::Str(d, v), Cell::V(Value::Histogram(h))) => {
            let j = tritan_sql::histogram_json(&h);
            v.push(j.is_some());
            d.push(j.unwrap_or_default());
        }
        (ArrowColumn::I64(d, v), _) => {
            d.push(0);
            v.push(false);
        }
        (ArrowColumn::F64(d, v), _) => {
            d.push(0.0);
            v.push(false);
        }
        (ArrowColumn::Bool(d, v), _) => {
            d.push(false);
            v.push(false);
        }
        (ArrowColumn::Str(d, v), _) => {
            d.push(String::new());
            v.push(false);
        }
    }
}
