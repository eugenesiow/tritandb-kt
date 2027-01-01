//! Columnar results.

use crate::{ColumnType, Result, SeriesId, Value, Values};
use tritan_storage::Histogram;

/// A column: one dense value per row (nulls hold a default) plus validity, as in Arrow.
#[derive(Debug, Clone, PartialEq)]
pub struct Array {
    /// Values, one per row.
    pub values: Values,
    /// Validity per row (`None` = no nulls).
    pub validity: Option<Vec<bool>>,
}

impl Array {
    pub(crate) fn new(ty: ColumnType) -> Array {
        Array::with_capacity(ty, 0)
    }

    /// An empty array with room for `n` values.
    pub(crate) fn with_capacity(ty: ColumnType, n: usize) -> Array {
        Array {
            values: match ty {
                ColumnType::F64 => Values::F64(Vec::with_capacity(n)),
                ColumnType::I64 => Values::I64(Vec::with_capacity(n)),
                ColumnType::Bool => Values::Bool(Vec::with_capacity(n)),
                ColumnType::Str => Values::Str(Vec::with_capacity(n)),
                ColumnType::Histogram => Values::Histogram(Vec::with_capacity(n)),
            },
            validity: None,
        }
    }

    /// The rows where `keep` is true.
    pub(crate) fn select(&self, keep: &[bool]) -> Array {
        fn pick<T: Clone>(v: &[T], keep: &[bool]) -> Vec<T> {
            v.iter()
                .zip(keep)
                .filter(|&(_, &k)| k)
                .map(|(x, _)| x.clone())
                .collect()
        }
        Array {
            values: match &self.values {
                Values::F64(v) => Values::F64(pick(v, keep)),
                Values::I64(v) => Values::I64(pick(v, keep)),
                Values::Bool(v) => Values::Bool(pick(v, keep)),
                Values::Str(v) => Values::Str(pick(v, keep)),
                Values::Histogram(v) => Values::Histogram(pick(v, keep)),
            },
            validity: self.validity.as_ref().map(|v| pick(v, keep)),
        }
    }

    /// Number of rows.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// True if there are no rows.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// The value at `row` (`None` = null or out of range).
    pub fn get(&self, row: usize) -> Option<Value> {
        if self
            .validity
            .as_ref()
            .is_some_and(|v| !v.get(row).copied().unwrap_or(false))
        {
            return None;
        }
        Some(match &self.values {
            Values::F64(v) => Value::F64(*v.get(row)?),
            Values::I64(v) => Value::I64(*v.get(row)?),
            Values::Bool(v) => Value::Bool(*v.get(row)?),
            Values::Str(v) => Value::Str(v.get(row)?.clone()),
            Values::Histogram(v) => Value::Histogram(Box::new(v.get(row)?.clone())),
        })
    }

    /// Appends a value; a null or a value of another type appends a null.
    pub(crate) fn push(&mut self, v: Option<Value>) {
        let n = self.len();
        let valid = match (&mut self.values, v) {
            (Values::F64(d), Some(Value::F64(x))) => {
                d.push(x);
                true
            }
            (Values::I64(d), Some(Value::I64(x))) => {
                d.push(x);
                true
            }
            (Values::Bool(d), Some(Value::Bool(x))) => {
                d.push(x);
                true
            }
            (Values::Str(d), Some(Value::Str(x))) => {
                d.push(x);
                true
            }
            (Values::Histogram(d), Some(Value::Histogram(x))) => {
                d.push(*x);
                true
            }
            (Values::F64(d), _) => {
                d.push(0.0);
                false
            }
            (Values::I64(d), _) => {
                d.push(0);
                false
            }
            (Values::Bool(d), _) => {
                d.push(false);
                false
            }
            (Values::Str(d), _) => {
                d.push(String::new());
                false
            }
            (Values::Histogram(d), _) => {
                d.push(Histogram::default());
                false
            }
        };
        match (&mut self.validity, valid) {
            (Some(v), _) => v.push(valid),
            (None, false) => {
                let mut v = vec![true; n];
                v.push(false);
                self.validity = Some(v);
            }
            (None, true) => {}
        }
    }

    /// Appends rows `[lo, hi)` of a block column stored compactly (values only for valid rows).
    pub(crate) fn extend_compact(
        &mut self,
        values: &Values,
        validity: Option<&[bool]>,
        lo: usize,
        hi: usize,
    ) {
        match validity {
            None => {
                match (&mut self.values, values) {
                    (Values::F64(d), Values::F64(s)) => d.extend_from_slice(&s[lo..hi]),
                    (Values::I64(d), Values::I64(s)) => d.extend_from_slice(&s[lo..hi]),
                    (Values::Bool(d), Values::Bool(s)) => d.extend_from_slice(&s[lo..hi]),
                    (Values::Str(d), Values::Str(s)) => d.extend_from_slice(&s[lo..hi]),
                    (Values::Histogram(d), Values::Histogram(s)) => d.extend_from_slice(&s[lo..hi]),
                    _ => {
                        for _ in lo..hi {
                            self.push(None);
                        }
                        return;
                    }
                }
                if let Some(v) = &mut self.validity {
                    v.resize(v.len() + (hi - lo), true);
                }
            }
            Some(valid) => {
                // Position of row `lo` among the stored values.
                let mut k = valid[..lo].iter().filter(|&&b| b).count();
                for &ok in &valid[lo..hi] {
                    if ok {
                        self.push(value_at(values, k));
                        k += 1;
                    } else {
                        self.push(None);
                    }
                }
            }
        }
    }

    /// Appends `n` nulls.
    pub(crate) fn push_nulls(&mut self, n: usize) {
        for _ in 0..n {
            self.push(None);
        }
    }
}

fn value_at(values: &Values, k: usize) -> Option<Value> {
    Some(match values {
        Values::F64(v) => Value::F64(*v.get(k)?),
        Values::I64(v) => Value::I64(*v.get(k)?),
        Values::Bool(v) => Value::Bool(*v.get(k)?),
        Values::Str(v) => Value::Str(v.get(k)?.clone()),
        Values::Histogram(v) => Value::Histogram(Box::new(v.get(k)?.clone())),
    })
}

/// The rows of one group: its timestamps (bucket starts for aggregates) and its columns.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordBatch {
    /// The series, when grouped per series.
    pub series: Option<SeriesId>,
    /// The group's tags: the series' tags, or the grouping tags' values.
    pub tags: Vec<(String, String)>,
    /// Timestamps, one per row.
    pub ts: Vec<i64>,
    /// Column names, one per column.
    pub names: Vec<String>,
    /// Columns, each with one entry per row.
    pub columns: Vec<Array>,
}

impl RecordBatch {
    /// Number of rows.
    pub fn len(&self) -> usize {
        self.ts.len()
    }

    /// True if there are no rows.
    pub fn is_empty(&self) -> bool {
        self.ts.is_empty()
    }

    /// The column named `name`.
    pub fn column(&self, name: &str) -> Option<&Array> {
        self.names
            .iter()
            .position(|n| n == name)
            .map(|i| &self.columns[i])
    }
}

/// The result of a query, one batch per group.
#[derive(Debug)]
pub struct Rows {
    batches: std::vec::IntoIter<RecordBatch>,
}

impl Rows {
    pub(crate) fn new(batches: Vec<RecordBatch>) -> Rows {
        Rows {
            batches: batches.into_iter(),
        }
    }

    /// The next batch, or `None` at the end.
    pub fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        Ok(self.batches.next())
    }

    /// Every remaining batch.
    pub fn collect(self) -> Vec<RecordBatch> {
        self.batches.collect()
    }
}
