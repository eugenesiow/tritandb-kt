//! The query builder: `tritan.Query` and the aggregate functions (`tritan.avg("temp")`, ...).
//!
//! A `Query` is immutable: each method returns a new one. Times given as datetimes are
//! converted when the query runs, in the database's unit.

use crate::{InvalidError, convert};
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyString, PyTuple};
use tritan::{Agg, AggKind, CmpOp, Fill, GroupBy, Query, TagFilter, Window};

/// An aggregate over one field: `tritan.avg("temp")`, `tritan.max("wind")`, ...
#[pyclass(frozen, module = "tritan", name = "Agg")]
#[derive(Clone)]
pub(crate) struct PyAgg {
    agg: Agg,
}

#[pymethods]
impl PyAgg {
    fn __repr__(&self) -> String {
        let f = &self.agg.field;
        match self.agg.kind {
            AggKind::HistogramQuantile(q) => format!("tritan.histogram_quantile({:?}, {f:?})", q.0),
            AggKind::HistogramFraction(lo, hi) => {
                format!("tritan.histogram_fraction({:?}, {:?}, {f:?})", lo.0, hi.0)
            }
            k => format!("tritan.{}({f:?})", k.name()),
        }
    }
}

macro_rules! agg_fns {
    ($($name:ident => $ctor:ident: $doc:literal),* $(,)?) => {
        $(
            #[doc = $doc]
            #[pyfunction]
            fn $name(field: String) -> PyAgg {
                PyAgg { agg: Agg::$ctor(field) }
            }
        )*
        /// Adds the aggregate functions to the module.
        pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
            $(m.add_function(wrap_pyfunction!($name, m)?)?;)*
            m.add_function(wrap_pyfunction!(histogram_quantile, m)?)?;
            m.add_function(wrap_pyfunction!(histogram_fraction, m)?)?;
            Ok(())
        }
    };
}

agg_fns! {
    count => count: "Number of non-null values.",
    sum => sum: "Sum of the values.",
    avg => avg: "Mean of the values (compensated summation).",
    min => min: "Smallest value.",
    max => max: "Largest value.",
    first => first: "Earliest value.",
    last => last: "Latest value.",
    time_weighted_avg => time_weighted_avg: "Mean weighted by how long each value held.",
    m4 => m4: "First, last, min and max per bucket (M4 downsampling for charts).",
    increase => increase: "A counter's increase: restarts count from zero; deltas are summed.",
    rate => rate: "A counter's increase per second of the bucket or time range.",
    histogram_count => histogram_count: "Observations a histogram field recorded in the bucket.",
    histogram_sum => histogram_sum: "Sum of the observations a histogram field recorded.",
    histogram_avg => histogram_avg: "Mean of the observations a histogram field recorded.",
}

/// The `q` quantile (0 to 1) of the observations a histogram field recorded.
#[pyfunction]
fn histogram_quantile(q: f64, field: String) -> PyAgg {
    PyAgg {
        agg: Agg::histogram_quantile(q, field),
    }
}

/// The fraction of the observations a histogram field recorded between `lo` and `hi`.
#[pyfunction]
fn histogram_fraction(lo: f64, hi: f64, field: String) -> PyAgg {
    PyAgg {
        agg: Agg::histogram_fraction(lo, hi, field),
    }
}

/// Tag filters from a dict: a value means `=`, a list or tuple of values means `IN` (or, with
/// `negate`, `!=`; a list cannot be negated).
pub(crate) fn tag_filters(d: &Bound<'_, PyDict>, negate: bool) -> PyResult<Vec<TagFilter>> {
    let mut out = Vec::new();
    for (k, v) in d.iter() {
        let k: String = k.extract()?;
        if let Ok(s) = v.cast::<PyString>() {
            let s = s.to_str()?.to_owned();
            out.push(if negate {
                TagFilter::Ne(k, s)
            } else {
                TagFilter::Eq(k, s)
            });
        } else if !negate && (v.is_instance_of::<PyList>() || v.is_instance_of::<PyTuple>()) {
            out.push(TagFilter::In(k, v.extract::<Vec<String>>()?));
        } else {
            return Err(PyTypeError::new_err(format!(
                "tag {k:?}: expected a string{}",
                if negate { "" } else { " or a list of strings" }
            )));
        }
    }
    Ok(out)
}

/// A query on one table, built step by step: each method returns a new query.
///
/// ```python
/// q = (tritan.Query("weather").where(station="KLAS").time(start, end)
///      .bucket("1h", tritan.avg("temp"), tritan.max("wind")).fill("linear"))
/// ```
#[pyclass(frozen, module = "tritan", name = "Query")]
pub(crate) struct PyQuery {
    q: Query,
    start: Option<Py<PyAny>>,
    end: Option<Py<PyAny>>,
}

impl PyQuery {
    fn with(&self, py: Python<'_>, q: Query) -> PyQuery {
        PyQuery {
            q,
            start: self.start.as_ref().map(|s| s.clone_ref(py)),
            end: self.end.as_ref().map(|e| e.clone_ref(py)),
        }
    }

    /// The engine query, with times converted to `per_second` units: `[start, end)`.
    pub(crate) fn build(&self, py: Python<'_>, per_second: i64) -> PyResult<Query> {
        let start = match &self.start {
            Some(s) => Some(convert::time(s.bind(py), per_second)?),
            None => None,
        };
        let end = match &self.end {
            Some(e) => Some(convert::time(e.bind(py), per_second)?),
            None => None,
        };
        let q = self.q.clone();
        Ok(match (start, end) {
            (None, None) => q,
            (Some(a), None) => q.time(a..),
            (None, Some(b)) => q.time(..b),
            (Some(a), Some(b)) => q.time(a..b),
        })
    }
}

fn aggs(items: &Bound<'_, PyTuple>) -> PyResult<Vec<Agg>> {
    items
        .iter()
        .map(|a| Ok(a.extract::<PyRef<'_, PyAgg>>()?.agg.clone()))
        .collect()
}

#[pymethods]
impl PyQuery {
    #[new]
    fn new(table: String) -> PyQuery {
        PyQuery {
            q: Query::table(table),
            start: None,
            end: None,
        }
    }

    /// Keeps series whose tags match: `where(station="KLAS")`, or a list for any of several
    /// values: `where(station=["KLAS", "KSFO"])`.
    #[pyo3(signature = (**tags))]
    fn r#where(&self, py: Python<'_>, tags: Option<&Bound<'_, PyDict>>) -> PyResult<PyQuery> {
        let mut q = self.q.clone();
        if let Some(t) = tags {
            for f in tag_filters(t, false)? {
                q = q.filter(f);
            }
        }
        Ok(self.with(py, q))
    }

    /// Keeps series whose tag differs: `where_not(station="KLAS")`.
    #[pyo3(signature = (**tags))]
    fn where_not(&self, py: Python<'_>, tags: Option<&Bound<'_, PyDict>>) -> PyResult<PyQuery> {
        let mut q = self.q.clone();
        if let Some(t) = tags {
            for f in tag_filters(t, true)? {
                q = q.filter(f);
            }
        }
        Ok(self.with(py, q))
    }

    /// Keeps rows whose field compares to a constant: `filter("temp", ">", 20.0)`. Operators:
    /// `=` (or `==`), `!=`, `<`, `<=`, `>`, `>=`. Null never passes.
    fn filter(
        &self,
        py: Python<'_>,
        field: String,
        op: &str,
        value: &Bound<'_, PyAny>,
    ) -> PyResult<PyQuery> {
        let op = match op {
            "=" | "==" => CmpOp::Eq,
            "!=" => CmpOp::Ne,
            "<" => CmpOp::Lt,
            "<=" => CmpOp::Le,
            ">" => CmpOp::Gt,
            ">=" => CmpOp::Ge,
            _ => return Err(InvalidError::new_err(format!("unknown operator {op:?}"))),
        };
        let v = convert::value(value)?
            .ok_or_else(|| InvalidError::new_err("cannot compare with None"))?;
        Ok(self.with(py, self.q.clone().filter_field(field, op, v)))
    }

    /// The time range `[start, end)`; either end may be None (unbounded).
    #[pyo3(signature = (start=None, end=None))]
    fn time(&self, start: Option<Bound<'_, PyAny>>, end: Option<Bound<'_, PyAny>>) -> PyQuery {
        PyQuery {
            q: self.q.clone(),
            start: start.filter(|s| !s.is_none()).map(Bound::unbind),
            end: end.filter(|e| !e.is_none()).map(Bound::unbind),
        }
    }

    /// Selects these fields (raw queries); by default all.
    #[pyo3(signature = (*names))]
    fn fields(&self, py: Python<'_>, names: Vec<String>) -> PyQuery {
        self.with(py, self.q.clone().fields(names))
    }

    /// Aggregates over the whole range: `aggregate(tritan.max("temp"))`.
    #[pyo3(signature = (*aggs_))]
    fn aggregate(&self, py: Python<'_>, aggs_: &Bound<'_, PyTuple>) -> PyResult<PyQuery> {
        Ok(self.with(py, self.q.clone().aggregate(aggs(aggs_)?)))
    }

    /// Aggregates per time bucket: `bucket("1h", tritan.avg("temp"))`. The width is a string
    /// ("15m", "1h", "1d") or a timedelta.
    #[pyo3(signature = (width, *aggs_))]
    fn bucket(
        &self,
        py: Python<'_>,
        width: &Bound<'_, PyAny>,
        aggs_: &Bound<'_, PyTuple>,
    ) -> PyResult<PyQuery> {
        let w = convert::duration(width)?;
        Ok(self.with(py, self.q.clone().bucket(w, aggs(aggs_)?)))
    }

    /// Groups aggregates by these tags instead of per series; with no tags, one group for all
    /// matching series.
    #[pyo3(signature = (*tags))]
    fn group_by(&self, py: Python<'_>, tags: Vec<String>) -> PyQuery {
        let g = if tags.is_empty() {
            GroupBy::All
        } else {
            GroupBy::Tags(tags)
        };
        self.with(py, self.q.clone().group_by(g))
    }

    /// How empty buckets are filled: "none" (skipped, the default), "null", "previous" or
    /// "linear".
    fn fill(&self, py: Python<'_>, how: &str) -> PyResult<PyQuery> {
        let f = match how {
            "none" => Fill::None,
            "null" => Fill::Null,
            "previous" | "locf" => Fill::Locf,
            "linear" => Fill::Linear,
            _ => {
                return Err(InvalidError::new_err(format!(
                    "fill {how:?}: expected \"none\", \"null\", \"previous\" or \"linear\""
                )));
            }
        };
        Ok(self.with(py, self.q.clone().fill(f)))
    }

    /// Adds a simple moving average of `field` over a time window (raw queries).
    fn sma(&self, py: Python<'_>, field: String, window: &Bound<'_, PyAny>) -> PyResult<PyQuery> {
        let window = convert::duration(window)?;
        Ok(self.with(py, self.q.clone().window(Window::Sma { field, window })))
    }

    /// Adds an exponential moving average of `field` with time constant `tau` (raw queries).
    fn ema(&self, py: Python<'_>, field: String, tau: &Bound<'_, PyAny>) -> PyResult<PyQuery> {
        let tau = convert::duration(tau)?;
        Ok(self.with(py, self.q.clone().window(Window::Ema { field, tau })))
    }

    fn __repr__(&self) -> String {
        format!("tritan.Query({:?})", self.q)
    }
}
