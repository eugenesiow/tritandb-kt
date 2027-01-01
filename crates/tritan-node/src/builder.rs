//! The query builder's wire form. JavaScript's `Query` records its method calls and sends them
//! as JSON, the steps of the conformance suite:
//!
//! ```json
//! {"table": "weather", "steps": [["where", {"station": "KLAS"}], ["time", {"i64": "0"}, null],
//!   ["bucket", "1h", ["avg", "temp"]], ["fill", "linear"]]}
//! ```
//!
//! Values are typed explicitly, since JSON has one number type and no bigint: `{"f64": 1.5}`
//! (or `"NaN"`, `"Infinity"`, `"-Infinity"`), `{"i64": "123"}`, strings and booleans. Times are
//! `{"i64": units}` or RFC 3339 strings; durations are strings.

use crate::{duration, invalid};
use napi::Result;
use tritan::{Agg, CmpOp, Fill, GroupBy, Query, TagFilter, Value, Window};
use tritan_server::json::{self, Json};
use tritan_sql::timefmt::parse_rfc3339;

fn bad(what: &str, j: &Json) -> napi::Error {
    invalid(format!("query: bad {what}: {j:?}"))
}

fn arr<'a>(j: &'a Json, what: &str) -> Result<&'a [Json]> {
    match j {
        Json::Arr(v) => Ok(v),
        _ => Err(bad(what, j)),
    }
}

fn s<'a>(j: &'a Json, what: &str) -> Result<&'a str> {
    j.as_str().ok_or_else(|| bad(what, j))
}

fn arg<'a>(args: &'a [Json], i: usize, what: &str) -> Result<&'a Json> {
    args.get(i)
        .ok_or_else(|| invalid(format!("query: missing {what}")))
}

/// A typed value.
fn value(j: &Json) -> Result<Value> {
    Ok(match j {
        Json::Str(x) => Value::Str(x.clone()),
        Json::Bool(b) => Value::Bool(*b),
        Json::Obj(m) if m.len() == 1 => match (m[0].0.as_str(), &m[0].1) {
            ("f64", Json::Str(x)) if x == "NaN" => Value::F64(f64::NAN),
            ("f64", Json::Str(x)) if x == "Infinity" => Value::F64(f64::INFINITY),
            ("f64", Json::Str(x)) if x == "-Infinity" => Value::F64(f64::NEG_INFINITY),
            ("f64", x) => Value::F64(x.as_f64().ok_or_else(|| bad("float", j))?),
            ("i64", Json::Str(x)) => Value::I64(x.parse().map_err(|_| bad("integer", j))?),
            ("i64", Json::Int(x)) => Value::I64(*x),
            _ => return Err(bad("value", j)),
        },
        _ => return Err(bad("value", j)),
    })
}

fn time(j: &Json, per_second: i64) -> Result<i64> {
    match j {
        Json::Str(x) => parse_rfc3339(x, per_second)
            .ok_or_else(|| invalid(format!("not an RFC 3339 time: {x:?}"))),
        _ => match value(j)? {
            Value::I64(t) => Ok(t),
            _ => Err(bad("time", j)),
        },
    }
}

fn agg(j: &Json) -> Result<Agg> {
    let a = arr(j, "aggregate")?;
    let field = s(arg(a, 1, "aggregate field")?, "aggregate field")?.to_owned();
    // Parameters follow the field: ["histogram_quantile", "latency", {"f64": 0.9}].
    let num = |i: usize| match value(arg(a, i, "aggregate parameter")?)? {
        Value::F64(x) => Ok(x),
        Value::I64(x) => Ok(x as f64),
        _ => Err(bad("aggregate parameter", &a[i])),
    };
    Ok(match s(arg(a, 0, "aggregate")?, "aggregate")? {
        "count" => Agg::count(field),
        "sum" => Agg::sum(field),
        "avg" => Agg::avg(field),
        "min" => Agg::min(field),
        "max" => Agg::max(field),
        "first" => Agg::first(field),
        "last" => Agg::last(field),
        "time_weighted_avg" => Agg::time_weighted_avg(field),
        "m4" => Agg::m4(field),
        "increase" => Agg::increase(field),
        "rate" => Agg::rate(field),
        "histogram_count" => Agg::histogram_count(field),
        "histogram_sum" => Agg::histogram_sum(field),
        "histogram_avg" => Agg::histogram_avg(field),
        "histogram_quantile" => Agg::histogram_quantile(num(2)?, field),
        "histogram_fraction" => Agg::histogram_fraction(num(2)?, num(3)?, field),
        other => return Err(invalid(format!("unknown aggregate {other:?}"))),
    })
}

fn tag_filters(j: &Json, negate: bool) -> Result<Vec<TagFilter>> {
    let Json::Obj(m) = j else {
        return Err(bad("tags", j));
    };
    m.iter()
        .map(|(k, v)| match (v, negate) {
            (Json::Str(x), false) => Ok(TagFilter::Eq(k.clone(), x.clone())),
            (Json::Str(x), true) => Ok(TagFilter::Ne(k.clone(), x.clone())),
            (Json::Arr(xs), false) => Ok(TagFilter::In(
                k.clone(),
                xs.iter()
                    .map(|x| s(x, "tag value").map(str::to_owned))
                    .collect::<Result<_>>()?,
            )),
            _ => Err(invalid(format!(
                "tag {k:?}: expected a string{}",
                if negate { "" } else { " or a list of strings" }
            ))),
        })
        .collect()
}

/// The engine query a spec describes; times are in database units.
pub(crate) fn build(spec: &str, per_second: i64) -> Result<Query> {
    let q = json::parse(spec).ok_or_else(|| invalid("query: not JSON"))?;
    let table = s(q.get("table").unwrap_or(&Json::Null), "table")?;
    let mut out = Query::table(table);
    let (mut start, mut end) = (None, None);
    let none = Json::Arr(Vec::new());
    for step in arr(q.get("steps").unwrap_or(&none), "steps")? {
        let a = arr(step, "step")?;
        let method = s(arg(a, 0, "method")?, "method")?;
        let args = &a[1..];
        out = match method {
            "where" | "where_not" => tag_filters(arg(args, 0, "tags")?, method == "where_not")?
                .into_iter()
                .fold(out, Query::filter),
            "filter" => {
                let op = match s(arg(args, 1, "operator")?, "operator")? {
                    "=" | "==" => CmpOp::Eq,
                    "!=" => CmpOp::Ne,
                    "<" => CmpOp::Lt,
                    "<=" => CmpOp::Le,
                    ">" => CmpOp::Gt,
                    ">=" => CmpOp::Ge,
                    o => return Err(invalid(format!("unknown operator {o:?}"))),
                };
                out.filter_field(
                    s(arg(args, 0, "field")?, "field")?,
                    op,
                    value(arg(args, 2, "value")?)?,
                )
            }
            "time" => {
                let t = |i: usize| match args.get(i) {
                    None | Some(Json::Null) => Ok(None),
                    Some(j) => time(j, per_second).map(Some),
                };
                start = t(0)?;
                end = t(1)?;
                out
            }
            "fields" => out.fields(
                args.iter()
                    .map(|f| s(f, "field").map(str::to_owned))
                    .collect::<Result<Vec<_>>>()?,
            ),
            "aggregate" => out.aggregate(args.iter().map(agg).collect::<Result<Vec<_>>>()?),
            "bucket" => out.bucket(
                duration(s(arg(args, 0, "width")?, "width")?)?,
                args[1..].iter().map(agg).collect::<Result<Vec<_>>>()?,
            ),
            "group_by" if args.is_empty() => out.group_by(GroupBy::All),
            "group_by" => out.group_by(GroupBy::Tags(
                args.iter()
                    .map(|t| s(t, "tag").map(str::to_owned))
                    .collect::<Result<_>>()?,
            )),
            "fill" => out.fill(match s(arg(args, 0, "fill")?, "fill")? {
                "none" => Fill::None,
                "null" => Fill::Null,
                "previous" | "locf" => Fill::Locf,
                "linear" => Fill::Linear,
                f => {
                    return Err(invalid(format!(
                        "fill {f:?}: expected \"none\", \"null\", \"previous\" or \"linear\""
                    )));
                }
            }),
            "sma" => out.window(Window::Sma {
                field: s(arg(args, 0, "field")?, "field")?.to_owned(),
                window: duration(s(arg(args, 1, "window")?, "window")?)?,
            }),
            "ema" => out.window(Window::Ema {
                field: s(arg(args, 0, "field")?, "field")?.to_owned(),
                tau: duration(s(arg(args, 1, "tau")?, "tau")?)?,
            }),
            other => return Err(invalid(format!("unknown query step {other:?}"))),
        };
    }
    Ok(match (start, end) {
        (None, None) => out,
        (Some(a), None) => out.time(a..),
        (None, Some(b)) => out.time(..b),
        (Some(a), Some(b)) => out.time(a..b),
    })
}
