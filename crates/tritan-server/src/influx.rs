//! The InfluxDB 1.x query API: `GET|POST /query` with InfluxQL ([`sql::Dialect::InfluxQl`]),
//! answering InfluxDB's JSON (`{"results": [{"statement_id": 0, "series": [...]}]}`), and
//! InfluxDB 3's `/api/v3/query_influxql` (same statements, the SQL endpoint's formats).
//!
//! Parameters: `q` (statements separated by `;`), `db` (accepted, one database), `epoch`
//! (`ns`, `u`/`µ`, `ms`, `s`, `m`, `h`: integer times instead of RFC 3339).

use crate::http::{Request, Response};
use crate::output::{Cell, cell};
use crate::sql::{self, OutCol, Plan, Statement};
use crate::timefmt::format_rfc3339;
use crate::{State, json_str, table_info};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use tritan::{ColumnType, RecordBatch, Value};

fn epoch_divisor(e: Option<&str>, per_second: i64) -> Result<Option<(i128, i128)>, String> {
    // (numerator, denominator) converting database units to the epoch unit.
    let ps = i128::from(per_second);
    Ok(Some(match e {
        None => return Ok(None),
        Some("ns" | "n") => (1_000_000_000, ps),
        Some("u" | "µ" | "us") => (1_000_000, ps),
        Some("ms") => (1_000, ps),
        Some("s") => (1, ps),
        Some("m") => (1, ps * 60),
        Some("h") => (1, ps * 3600),
        Some(x) => return Err(format!("bad epoch {x:?}")),
    }))
}

/// RFC 3339 with the fraction's trailing zeros trimmed, as InfluxDB prints times.
fn influx_time(t: i64, per_second: i64) -> String {
    let s = format_rfc3339(t, per_second);
    match s.find('.') {
        Some(dot) => {
            let frac = s[dot + 1..s.len() - 1].trim_end_matches('0');
            if frac.is_empty() {
                format!("{}Z", &s[..dot])
            } else {
                format!("{}.{frac}Z", &s[..dot])
            }
        }
        None => s,
    }
}

fn json_value(out: &mut String, c: Cell, per_second: i64, epoch: Option<(i128, i128)>) {
    match c {
        Cell::Time(t) => match epoch {
            Some((n, d)) => {
                let _ = write!(out, "{}", (i128::from(t) * n).div_euclid(d));
            }
            None => out.push_str(&json_str(&influx_time(t, per_second))),
        },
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

/// A result series: name, tags, columns and rows of JSON values.
fn series_json(name: &str, tags: &[(String, String)], columns: &[&str], rows: &[String]) -> String {
    let mut s = format!(r#"{{"name":{}"#, json_str(name));
    if !tags.is_empty() {
        let t: Vec<String> = tags
            .iter()
            .map(|(k, v)| format!("{}:{}", json_str(k), json_str(v)))
            .collect();
        let _ = write!(s, r#","tags":{{{}}}"#, t.join(","));
    }
    let cols: Vec<String> = columns.iter().map(|c| json_str(c)).collect();
    let _ = write!(
        s,
        r#","columns":[{}],"values":[{}]}}"#,
        cols.join(","),
        rows.join(",")
    );
    s
}

fn simple(name: &str, columns: &[&str], rows: Vec<Vec<String>>) -> String {
    let rows: Vec<String> = rows
        .into_iter()
        .map(|r| format!("[{}]", r.join(",")))
        .collect();
    series_json(name, &[], columns, &rows)
}

/// The series of a SELECT, grouped as InfluxQL groups them.
fn select_series(
    plan: &Plan,
    batches: &[RecordBatch],
    per_second: i64,
    epoch: Option<(i128, i128)>,
) -> Vec<String> {
    // Group key: the GROUP BY tags' values (a missing tag is "").
    let mut groups: BTreeMap<tritan::Tags, Vec<(usize, usize)>> = BTreeMap::new();
    for (b, batch) in batches.iter().enumerate() {
        let key: tritan::Tags = plan
            .group_tags
            .iter()
            .map(|k| {
                let v = batch
                    .tags
                    .iter()
                    .find(|(n, _)| n == k)
                    .map_or("", |(_, v)| v.as_str());
                (k.clone(), v.to_owned())
            })
            .collect();
        groups
            .entry(key)
            .or_default()
            .extend((0..batch.len()).map(|r| (b, r)));
    }
    let columns: Vec<&str> = plan.columns.iter().map(OutCol::name).collect();
    let mut out = Vec::new();
    for (tags, mut rows) in groups {
        let desc = plan.order == Some(true);
        rows.sort_by_key(|&(b, r)| batches[b].ts[r]); // stable: series order within a time
        if desc {
            rows.reverse();
        }
        let start = plan.offset.min(rows.len());
        let end = plan
            .limit
            .map_or(rows.len(), |l| start.saturating_add(l).min(rows.len()));
        let mut json_rows = Vec::with_capacity(end - start);
        for &(b, r) in &rows[start..end] {
            let mut s = String::from("[");
            for (j, c) in plan.columns.iter().enumerate() {
                if j > 0 {
                    s.push(',');
                }
                json_value(
                    &mut s,
                    cell(c, &batches[b], r, plan.fixed_time),
                    per_second,
                    epoch,
                );
            }
            s.push(']');
            json_rows.push(s);
        }
        if !json_rows.is_empty() {
            // Empty tag values are omitted, as InfluxDB does.
            let tags: Vec<(String, String)> =
                tags.into_iter().filter(|(_, v)| !v.is_empty()).collect();
            out.push(series_json(&plan.table, &tags, &columns, &json_rows));
        }
    }
    out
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

/// Runs one statement; `Ok` holds the result's series (JSON objects).
fn run(
    stmt: &str,
    params: &sql::Params,
    st: &State,
    epoch: Option<(i128, i128)>,
    db_name: &str,
    cancel: &dyn Fn() -> bool,
) -> Result<Vec<String>, String> {
    let ps = st.precision.per_second();
    let now = crate::convert_ts(crate::now_ns(), 1_000_000_000, ps).unwrap_or(0);
    let db = &st.db;
    let table_of = |name: &str| table_info(db, name);
    let tables = || db.tables().map_err(|e| e.to_string());
    let one_or_all = |m: &Option<String>| -> Result<Vec<String>, String> {
        Ok(match m {
            Some(m) => vec![m.clone()],
            None => tables()?.into_iter().map(|t| t.name).collect(),
        })
    };
    Ok(
        match sql::compile_influxql(stmt, params, &table_of, ps, now)? {
            Statement::Select(plan) => {
                let batches = db
                    .query_with(&plan.query, cancel)
                    .map_err(|e| e.to_string())?
                    .collect();
                select_series(&plan, &batches, ps, epoch)
            }
            Statement::ShowDatabases => vec![simple(
                "databases",
                &["name"],
                vec![vec![json_str(db_name)]],
            )],
            Statement::ShowRetentionPolicies => vec![simple(
                "",
                &[
                    "name",
                    "duration",
                    "shardGroupDuration",
                    "replicaN",
                    "default",
                ],
                vec![vec![
                    json_str("autogen"),
                    json_str("0s"),
                    json_str("168h0m0s"),
                    "1".into(),
                    "true".into(),
                ]],
            )],
            Statement::ShowMeasurements(limit) => {
                let mut names: Vec<String> = tables()?.into_iter().map(|t| t.name).collect();
                names.sort();
                names.truncate(limit.unwrap_or(usize::MAX));
                if names.is_empty() {
                    Vec::new()
                } else {
                    vec![simple(
                        "measurements",
                        &["name"],
                        names.iter().map(|n| vec![json_str(n)]).collect(),
                    )]
                }
            }
            Statement::ShowTagKeys(m) => {
                let mut out = Vec::new();
                for t in one_or_all(&m)? {
                    let info = table_of(&t)?;
                    if !info.tags.is_empty() {
                        out.push(simple(
                            &t,
                            &["tagKey"],
                            info.tags.keys().map(|k| vec![json_str(k)]).collect(),
                        ));
                    }
                }
                out
            }
            Statement::ShowTagValues(m, sel) => {
                let mut out = Vec::new();
                for t in one_or_all(&m)? {
                    let info = table_of(&t)?;
                    let rows: Vec<Vec<String>> = info
                        .tags
                        .iter()
                        .filter(|(k, _)| sel.matches(k))
                        .flat_map(|(k, vs)| vs.iter().map(move |v| vec![json_str(k), json_str(v)]))
                        .collect();
                    if !rows.is_empty() {
                        out.push(simple(&t, &["key", "value"], rows));
                    }
                }
                out
            }
            Statement::ShowFieldKeys(m) => {
                let mut out = Vec::new();
                for t in one_or_all(&m)? {
                    let info = table_of(&t)?;
                    if !info.fields.is_empty() {
                        out.push(simple(
                            &t,
                            &["fieldKey", "fieldType"],
                            info.fields
                                .iter()
                                .map(|f| {
                                    vec![json_str(&f.name), json_str(type_name(f.column_type))]
                                })
                                .collect(),
                        ));
                    }
                }
                out
            }
        },
    )
}

/// `GET|POST /query`.
pub(crate) fn query_v1(req: &Request, st: &State, cancel: &dyn Fn() -> bool) -> Response {
    let Some(q) = req.param("q") else {
        return Response::json(400, r#"{"error":"missing required parameter \"q\""}"#);
    };
    let epoch = match epoch_divisor(req.param("epoch"), st.precision.per_second()) {
        Ok(e) => e,
        Err(e) => return Response::json(400, format!(r#"{{"error":{}}}"#, json_str(&e))),
    };
    let params = match crate::params_param(req) {
        Ok(p) => p,
        Err(e) => return Response::json(400, format!(r#"{{"error":{}}}"#, json_str(&e))),
    };
    let db_name = req.param("db").unwrap_or("tritan");
    let mut results = Vec::new();
    for (i, stmt) in sql::split_statements(q).into_iter().enumerate() {
        match run(stmt, &params, st, epoch, db_name, cancel) {
            Ok(series) => {
                st.metrics.inc(&st.metrics.queries);
                if series.is_empty() {
                    results.push(format!(r#"{{"statement_id":{i}}}"#));
                } else {
                    results.push(format!(
                        r#"{{"statement_id":{i},"series":[{}]}}"#,
                        series.join(",")
                    ));
                }
            }
            Err(e) => {
                st.metrics.inc(&st.metrics.query_errors);
                results.push(format!(
                    r#"{{"statement_id":{i},"error":{}}}"#,
                    json_str(&e)
                ));
            }
        }
    }
    Response::json(200, format!(r#"{{"results":[{}]}}"#, results.join(",")))
}
