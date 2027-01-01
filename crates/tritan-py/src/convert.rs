//! Python values to engine values and back: field values, timestamps, durations and query
//! parameters.
//!
//! Timestamps in: integers in database units, time-zone-aware `datetime` (and
//! `pandas.Timestamp`, keeping its nanoseconds), `numpy.datetime64` (UTC by convention) and
//! RFC 3339 strings. Naive datetimes are refused: guessing a zone would shift data silently.

use crate::InvalidError;
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple, PyType};
use std::time::Duration;
use tritan::Value;
use tritan_sql::json::Json;
use tritan_sql::timefmt::{parse_duration, parse_rfc3339};

const NS: i128 = 1_000_000_000;

static DATETIME: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static TIMEDELTA: PyOnceLock<Py<PyType>> = PyOnceLock::new();
static EPOCH: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn datetime_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    DATETIME.import(py, "datetime", "datetime")
}

fn timedelta_type(py: Python<'_>) -> PyResult<&Bound<'_, PyType>> {
    TIMEDELTA.import(py, "datetime", "timedelta")
}

/// 1970-01-01T00:00:00Z as an aware datetime.
fn epoch(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>> {
    EPOCH
        .get_or_try_init(py, || {
            let dt = py.import("datetime")?;
            let utc = dt.getattr("timezone")?.getattr("utc")?;
            let kw = PyDict::new(py);
            kw.set_item("tzinfo", utc)?;
            Ok::<_, PyErr>(datetime_type(py)?.call((1970, 1, 1), Some(&kw))?.unbind())
        })
        .map(|e| e.bind(py))
}

/// Nanoseconds since the epoch of a `timedelta` (`days`, `seconds`, `microseconds`).
fn delta_ns(d: &Bound<'_, PyAny>) -> PyResult<i128> {
    let days: i64 = d.getattr("days")?.extract()?;
    let secs: i64 = d.getattr("seconds")?.extract()?;
    let micros: i64 = d.getattr("microseconds")?.extract()?;
    Ok((i128::from(days) * 86_400 + i128::from(secs)) * NS + i128::from(micros) * 1_000)
}

fn units_of_ns(ns: i128, per_second: i64) -> PyResult<i64> {
    let per_unit = NS / i128::from(per_second);
    i64::try_from(ns.div_euclid(per_unit))
        .map_err(|_| InvalidError::new_err("timestamp out of range"))
}

/// A timestamp in database units.
pub(crate) fn time(v: &Bound<'_, PyAny>, per_second: i64) -> PyResult<i64> {
    let py = v.py();
    if v.is_instance_of::<PyBool>() {
        return Err(PyTypeError::new_err("a timestamp cannot be a bool"));
    }
    if v.is_instance_of::<PyInt>() {
        return v
            .extract::<i64>()
            .map_err(|_| InvalidError::new_err("timestamp out of range"));
    }
    if let Ok(s) = v.cast::<PyString>() {
        let s = s.to_str()?;
        return parse_rfc3339(s, per_second)
            .ok_or_else(|| InvalidError::new_err(format!("not an RFC 3339 time: {s:?}")));
    }
    if v.is_instance(datetime_type(py)?)? {
        if v.call_method0("utcoffset")?.is_none() {
            return Err(InvalidError::new_err(format!(
                "naive datetime {}: give it a time zone (tzinfo=timezone.utc)",
                v.str()?
            )));
        }
        let mut ns = delta_ns(&v.sub(epoch(py)?)?)?;
        // pandas.Timestamp keeps nanoseconds below the datetime's microseconds.
        if let Ok(n) = v.getattr("nanosecond")
            && let Ok(n) = n.extract::<i64>()
        {
            ns += i128::from(n);
        }
        return units_of_ns(ns, per_second);
    }
    if v.get_type().name()?.to_str()? == "datetime64" {
        let ns = v.call_method1("astype", ("datetime64[ns]",))?;
        let ns: i64 = ns.call_method1("astype", ("int64",))?.extract()?;
        if ns == i64::MIN {
            return Err(InvalidError::new_err("timestamp is NaT"));
        }
        return units_of_ns(i128::from(ns), per_second);
    }
    Err(PyTypeError::new_err(format!(
        "a timestamp must be an int (database units), an aware datetime, numpy.datetime64 or \
         an RFC 3339 string, not {}",
        v.get_type().name()?
    )))
}

/// A duration: a string such as "15m", "1h" or "1d", or a `timedelta`.
pub(crate) fn duration(v: &Bound<'_, PyAny>) -> PyResult<Duration> {
    let ns = if let Ok(s) = v.cast::<PyString>() {
        let s = s.to_str()?;
        parse_duration(s).ok_or_else(|| InvalidError::new_err(format!("not a duration: {s:?}")))?
    } else if v.is_instance(timedelta_type(v.py())?)? {
        delta_ns(v)?
    } else {
        return Err(PyTypeError::new_err(format!(
            "a duration must be a string (\"15m\") or a timedelta, not {}",
            v.get_type().name()?
        )));
    };
    let ns = u64::try_from(ns).map_err(|_| InvalidError::new_err("a duration must be positive"))?;
    Ok(Duration::from_nanos(ns))
}

/// A field value (`None` = null).
pub(crate) fn value(v: &Bound<'_, PyAny>) -> PyResult<Option<Value>> {
    if v.is_none() {
        return Ok(None);
    }
    if let Ok(b) = v.cast::<PyBool>() {
        return Ok(Some(Value::Bool(b.is_true())));
    }
    if v.is_instance_of::<PyInt>() {
        return v
            .extract::<i64>()
            .map(|x| Some(Value::I64(x)))
            .map_err(|_| InvalidError::new_err(format!("integer {v} exceeds the i64 range")));
    }
    if let Ok(f) = v.cast::<PyFloat>() {
        return Ok(Some(Value::F64(f.value())));
    }
    if let Ok(s) = v.cast::<PyString>() {
        return Ok(Some(Value::Str(s.to_str()?.to_owned())));
    }
    Err(PyTypeError::new_err(format!(
        "a field value must be a float, int, bool, str or None, not {}",
        v.get_type().name()?
    )))
}

/// A histogram field's value: a dict in the shape query results print (`count`, `sum`, `min`,
/// `max`, `scale`, `zero_threshold`, `zero_count`, `positive`/`negative` with `offset` and
/// `counts`), that JSON as a string, or `None`. NaN, like None, means unknown.
pub(crate) fn histogram(v: &Bound<'_, PyAny>) -> Result<Option<Value>, String> {
    if v.is_none() {
        return Ok(None);
    }
    let h = if let Ok(s) = v.cast::<PyString>() {
        tritan_sql::histogram_from_json(s.to_str().map_err(|e| e.to_string())?)?
    } else if v.is_instance_of::<PyDict>() {
        tritan_sql::histogram_of(&to_json(v, 0)?)?
    } else {
        return Err(format!(
            "a histogram must be a dict or its JSON, not {}",
            v.get_type().name().map_err(|e| e.to_string())?
        ));
    };
    Ok(Some(Value::from(h)))
}

/// A Python value as JSON (dicts, lists and tuples, ints, floats, strings, bools, None).
fn to_json(v: &Bound<'_, PyAny>, depth: usize) -> Result<Json, String> {
    if depth > 8 {
        return Err("a histogram nests too deep".into());
    }
    Ok(if v.is_none() {
        Json::Null
    } else if let Ok(b) = v.cast::<PyBool>() {
        Json::Bool(b.is_true())
    } else if v.is_instance_of::<PyInt>() {
        match v.extract::<i64>() {
            Ok(i) => Json::Int(i),
            Err(_) => return Err(format!("integer {v} exceeds the i64 range")),
        }
    } else if let Ok(f) = v.cast::<PyFloat>() {
        let x = f.value();
        if x.is_nan() { Json::Null } else { Json::Num(x) }
    } else if let Ok(s) = v.cast::<PyString>() {
        Json::Str(s.to_str().map_err(|e| e.to_string())?.to_owned())
    } else if let Ok(d) = v.cast::<PyDict>() {
        let mut m = Vec::with_capacity(d.len());
        for (k, x) in d.iter() {
            let k: String = k
                .extract()
                .map_err(|_| "histogram keys must be strings".to_owned())?;
            m.push((k, to_json(&x, depth + 1)?));
        }
        Json::Obj(m)
    } else if v.is_instance_of::<PyList>() || v.is_instance_of::<PyTuple>() {
        let mut a = Vec::new();
        for x in v.try_iter().map_err(|e| e.to_string())? {
            a.push(to_json(&x.map_err(|e| e.to_string())?, depth + 1)?);
        }
        Json::Arr(a)
    } else {
        return Err(format!(
            "unexpected {} in a histogram",
            v.get_type().name().map_err(|e| e.to_string())?
        ));
    })
}

/// A bound parameter: a field value, or an aware datetime (a time in database units).
fn param(v: &Bound<'_, PyAny>, per_second: i64) -> PyResult<Value> {
    if v.is_instance(datetime_type(v.py())?)? || v.get_type().name()?.to_str()? == "datetime64" {
        return Ok(Value::I64(time(v, per_second)?));
    }
    value(v)?.ok_or_else(|| InvalidError::new_err("a parameter cannot be None"))
}

/// Query parameters: a dict binds `$name`, a list or tuple binds `$1`, `$2`, ...
pub(crate) fn params(p: &Bound<'_, PyAny>, per_second: i64) -> PyResult<tritan_sql::Params> {
    let mut out = tritan_sql::Params::new();
    if let Ok(d) = p.cast::<PyDict>() {
        for (k, v) in d.iter() {
            out = out.set(k.extract::<String>()?, param(&v, per_second)?);
        }
    } else if p.is_instance_of::<PyList>() || p.is_instance_of::<PyTuple>() {
        for v in p.try_iter()? {
            out = out.push(param(&v?, per_second)?);
        }
    } else {
        return Err(PyTypeError::new_err(
            "params must be a dict ($name) or a list or tuple ($1, $2, ...)",
        ));
    }
    Ok(out)
}

/// An aware `datetime` (UTC) for a timestamp in database units, to the microsecond.
pub(crate) fn to_datetime<'py>(
    py: Python<'py>,
    units: i64,
    per_second: i64,
) -> PyResult<Bound<'py, PyAny>> {
    let ns = i128::from(units) * (NS / i128::from(per_second));
    let micros = ns.div_euclid(1_000);
    let kw = PyDict::new(py);
    kw.set_item("microseconds", micros)?;
    epoch(py)?.add(timedelta_type(py)?.call((), Some(&kw))?)
}
