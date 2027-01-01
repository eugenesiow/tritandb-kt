//! Writes as the language bindings make them: tables and fields created on first use, and line
//! protocol in one commit. One copy here keeps Python, Node and the Rust tests in step.

use crate::lp::{self, FieldValue};
use std::collections::HashMap;
use tritan::{ColumnSlice, ColumnType, Error, FieldColumn, FieldDef, Histogram, Result, Value};

/// A table's field names -> positions in its rows.
pub type Positions = HashMap<String, usize>;

/// The name of a field type, as errors and the bindings spell it.
pub fn type_name(t: ColumnType) -> &'static str {
    match t {
        ColumnType::F64 => "f64",
        ColumnType::I64 => "i64",
        ColumnType::Bool => "bool",
        ColumnType::Str => "str",
        ColumnType::Histogram => "histogram",
    }
}

/// A table's field positions; an error if there is no such table.
pub fn positions(db: &tritan::Db, table: &str) -> Result<Positions> {
    let def = db
        .table(table)?
        .ok_or_else(|| Error::Invalid(format!("no table {table:?}")))?;
    Ok(def
        .fields
        .into_iter()
        .enumerate()
        .map(|(i, f)| (f.name, i))
        .collect())
}

/// Creates the missing tables and fields `want` names, after checking their types against the
/// catalog and against each other. Returns each table's field positions.
pub fn ensure_schema(
    db: &tritan::Db,
    want: &[(String, Vec<(String, ColumnType)>)],
) -> Result<HashMap<String, Positions>> {
    let mut out = HashMap::new();
    for (table, fields) in want {
        let def = db.table(table)?;
        let have: Vec<FieldDef> = def.as_ref().map(|d| d.fields.clone()).unwrap_or_default();
        let mut new: Vec<(&str, ColumnType)> = Vec::new();
        for (name, ty) in fields {
            let known = have
                .iter()
                .find(|f| f.name == *name)
                .map(|f| f.column_type)
                .or_else(|| new.iter().find(|(n, _)| n == name).map(|&(_, t)| t));
            match known {
                // Histograms arrive in columns as their JSON text (see `append_columns`).
                Some(ColumnType::Histogram) if *ty == ColumnType::Str => {}
                Some(t) if t != *ty => {
                    return Err(Error::Invalid(format!(
                        "field type conflict: {table:?}.{name:?} is {}, got {}",
                        type_name(t),
                        type_name(*ty)
                    )));
                }
                Some(_) => {}
                None => new.push((name, *ty)),
            }
        }
        if def.is_none() {
            db.create_table(table, &new)?;
        } else if !new.is_empty() {
            db.add_fields(table, &new)?;
        }
        out.insert(table.clone(), positions(db, table)?);
    }
    Ok(out)
}

/// [`tritan::Writer::append_columns`], except that a string column for a histogram field may
/// hold each histogram's JSON (as query results print it), which is parsed here.
pub fn append_columns(
    db: &tritan::Db,
    w: &mut tritan::Writer,
    table: &str,
    tags: &[(&str, &[&str])],
    ts: &[i64],
    fields: &[FieldColumn<'_>],
) -> Result<()> {
    let def = db
        .table(table)?
        .ok_or_else(|| Error::Invalid(format!("no table {table:?}")))?;
    let is_hist = |name: &str| {
        def.fields
            .iter()
            .any(|f| f.name == name && f.column_type == ColumnType::Histogram)
    };
    // Parsed histogram columns, for the string columns that need them.
    let mut parsed: Vec<Option<Vec<Histogram>>> = Vec::with_capacity(fields.len());
    for c in fields {
        parsed.push(match c.values {
            ColumnSlice::Str(v) if is_hist(c.name) => Some(
                v.iter()
                    .enumerate()
                    .map(|(i, s)| {
                        if c.validity
                            .is_some_and(|ok| !ok.get(i).copied().unwrap_or(true))
                        {
                            return Ok(Histogram::default());
                        }
                        crate::histogram_from_json(s).map_err(|e| {
                            Error::Invalid(format!("field {:?}, row {i}: {e}", c.name))
                        })
                    })
                    .collect::<Result<_>>()?,
            ),
            _ => None,
        });
    }
    if parsed.iter().all(Option::is_none) {
        return w.append_columns(table, tags, ts, fields);
    }
    let cols: Vec<FieldColumn<'_>> = fields
        .iter()
        .zip(&parsed)
        .map(|(c, p)| match p {
            Some(h) => FieldColumn {
                name: c.name,
                values: ColumnSlice::Histogram(h),
                validity: c.validity,
            },
            None => *c,
        })
        .collect();
    w.append_columns(table, tags, ts, &cols)
}

/// Converts a timestamp from `from` units per second to `to` (both powers of ten), flooring.
/// `None` if out of range.
pub fn convert_ts(t: i64, from: i64, to: i64) -> Option<i64> {
    if to >= from {
        t.checked_mul(to / from)
    } else {
        Some(t.div_euclid(from / to))
    }
}

fn lp_type(v: &FieldValue) -> ColumnType {
    match v {
        FieldValue::F64(_) => ColumnType::F64,
        FieldValue::I64(_) | FieldValue::U64(_) => ColumnType::I64,
        FieldValue::Bool(_) => ColumnType::Bool,
        FieldValue::Str(_) => ColumnType::Str,
        FieldValue::Histogram(_) => ColumnType::Histogram,
    }
}

/// Writes line protocol in one commit: timestamps are in `from` units per second, and points
/// without one take `now_ns` (nanoseconds since the epoch). Missing tables and fields are
/// created; a type that conflicts with the catalog or within the text is an error, and nothing
/// is written. Returns the number of points.
pub fn write_lp(db: &tritan::Db, text: &[u8], from: i64, now_ns: i64) -> Result<usize> {
    let to = db.precision()?.per_second();
    let points = lp::parse(text).map_err(|e| Error::Invalid(e.to_string()))?;
    // Fields each table needs, in first-seen order.
    let mut want: Vec<(String, Vec<(String, ColumnType)>)> = Vec::new();
    for p in &points {
        let i = match want.iter().position(|(t, _)| *t == p.measurement) {
            Some(i) => i,
            None => {
                want.push((p.measurement.to_string(), Vec::new()));
                want.len() - 1
            }
        };
        for (name, v) in &p.fields {
            if let FieldValue::U64(u) = v
                && i64::try_from(*u).is_err()
            {
                return Err(Error::Invalid(format!(
                    "field {name:?}: unsigned value {u} exceeds the integer range"
                )));
            }
            let ty = lp_type(v);
            let fs = &mut want[i].1;
            match fs.iter().find(|(n, _)| n == name) {
                Some(&(_, t)) if t != ty => {
                    return Err(Error::Invalid(format!(
                        "field type conflict: {:?}.{name:?} is {}, got {}",
                        p.measurement,
                        type_name(t),
                        type_name(ty)
                    )));
                }
                Some(_) => {}
                None => fs.push((name.to_string(), ty)),
            }
        }
    }
    let positions = ensure_schema(db, &want)?;
    let now = convert_ts(now_ns, 1_000_000_000, to).unwrap_or(0);
    let out_of_step = || Error::Invalid("the schema changed during the write".into());
    let mut w = db.writer();
    let mut row: Vec<Option<Value>> = Vec::new();
    for p in &points {
        let pos = positions
            .get(p.measurement.as_ref())
            .ok_or_else(out_of_step)?;
        row.clear();
        row.resize(pos.len(), None);
        for (name, v) in &p.fields {
            let i = *pos.get(name.as_ref()).ok_or_else(out_of_step)?;
            row[i] = Some(match v {
                FieldValue::F64(x) => Value::F64(*x),
                FieldValue::I64(x) => Value::I64(*x),
                FieldValue::U64(x) => Value::I64(i64::try_from(*x).unwrap_or(i64::MAX)),
                FieldValue::Bool(x) => Value::Bool(*x),
                FieldValue::Str(x) => Value::Str(x.clone()),
                FieldValue::Histogram(h) => Value::Histogram(h.clone()),
            });
        }
        let ts = match p.ts {
            None => now,
            Some(t) => convert_ts(t, from, to)
                .ok_or_else(|| Error::Invalid("timestamp out of range".into()))?,
        };
        let tags: Vec<(&str, &str)> = p
            .tags
            .iter()
            .map(|(k, v)| (k.as_ref(), v.as_ref()))
            .collect();
        w.append(p.measurement.as_ref(), &tags, ts, &row)?;
    }
    w.commit()?;
    Ok(points.len())
}
