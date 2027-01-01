//! The Rust runner of the shared conformance suite (`conformance/`, at the repository root).
//! The Python and Node bindings run the same cases and must give the same results.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::path::{Path, PathBuf};
use std::time::Duration;
use tritan::{
    Agg, CmpOp, ColumnType, Db, Fill, GroupBy, Options, Precision, Query, TagFilter, Value, Window,
};
use tritan_server::json::{self, Json};
use tritan_server::sql::{self, OutCol, Params};
use tritan_server::timefmt::{parse_duration, parse_rfc3339};

/// `conformance/cases`, or the directory `TRITAN_CONFORMANCE` names.
fn cases_dir() -> PathBuf {
    std::env::var_os("TRITAN_CONFORMANCE").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conformance/cases"),
        PathBuf::from,
    )
}

/// The binding error name for an engine error.
fn error_name(e: &tritan::Error) -> &'static str {
    match e {
        tritan::Error::Io(_) => "IoError",
        tritan::Error::Corrupt(_) => "CorruptError",
        tritan::Error::Invalid(_) => "InvalidError",
        tritan::Error::Poisoned => "PoisonedError",
        tritan::Error::Locked(_) => "LockedError",
    }
}

/// A failure: the binding error name and its message.
type Failure = (&'static str, String);

fn engine(e: tritan::Error) -> Failure {
    (error_name(&e), e.to_string())
}

fn invalid(m: impl Into<String>) -> Failure {
    ("InvalidError", m.into())
}

fn obj(j: &Json) -> &[(String, Json)] {
    match j {
        Json::Obj(m) => m,
        _ => panic!("expected an object, got {j:?}"),
    }
}

fn arr(j: &Json) -> &[Json] {
    match j {
        Json::Arr(v) => v,
        _ => panic!("expected an array, got {j:?}"),
    }
}

fn s(j: &Json) -> &str {
    j.as_str()
        .unwrap_or_else(|| panic!("expected a string, got {j:?}"))
}

fn per_second(p: Precision) -> i64 {
    p.per_second()
}

fn precision(name: &str) -> Precision {
    match name {
        "s" => Precision::Seconds,
        "ms" => Precision::Millis,
        "us" => Precision::Micros,
        "ns" => Precision::Nanos,
        _ => panic!("unknown precision {name:?}"),
    }
}

fn column_type(name: &str) -> ColumnType {
    match name {
        "f64" => ColumnType::F64,
        "i64" => ColumnType::I64,
        "bool" => ColumnType::Bool,
        "str" => ColumnType::Str,
        _ => panic!("unknown type {name:?}"),
    }
}

/// A value as the bindings take one: integers are i64, other numbers f64.
fn value(j: &Json) -> Option<Value> {
    match j {
        Json::Null => None,
        Json::Bool(b) => Some(Value::Bool(*b)),
        Json::Int(i) => Some(Value::I64(*i)),
        Json::Num(x) => Some(Value::F64(*x)),
        Json::Str(s) => Some(Value::Str(s.clone())),
        // A float JSON cannot spell: {"f64": "NaN" | "Infinity" | "-Infinity" | number}.
        Json::Obj(m) if m.len() == 1 && m[0].0 == "f64" => Some(Value::F64(match &m[0].1 {
            Json::Str(x) if x == "NaN" => f64::NAN,
            Json::Str(x) if x == "Infinity" => f64::INFINITY,
            Json::Str(x) if x == "-Infinity" => f64::NEG_INFINITY,
            x => x.as_f64().unwrap(),
        })),
        _ => panic!("not a value: {j:?}"),
    }
}

/// A time as the bindings take one: an integer in database units or an RFC 3339 string.
fn time(j: &Json, ps: i64) -> Result<i64, Failure> {
    match j {
        Json::Int(t) => Ok(*t),
        Json::Str(t) => parse_rfc3339(t, ps).ok_or_else(|| invalid(format!("bad time {t:?}"))),
        _ => panic!("not a time: {j:?}"),
    }
}

fn duration(j: &Json) -> Result<Duration, Failure> {
    let ns = parse_duration(s(j)).ok_or_else(|| invalid(format!("not a duration: {j:?}")))?;
    let ns = u64::try_from(ns).map_err(|_| invalid("a duration must be positive"))?;
    Ok(Duration::from_nanos(ns))
}

fn params(j: Option<&Json>) -> Params {
    let mut p = Params::new();
    match j {
        None => {}
        Some(Json::Arr(v)) => {
            for x in v {
                p = p.push(value(x).unwrap());
            }
        }
        Some(Json::Obj(m)) => {
            for (k, x) in m {
                p = p.set(k.clone(), value(x).unwrap());
            }
        }
        Some(other) => panic!("params must be an object or array, got {other:?}"),
    }
    p
}

fn setup_op(db: &Db, op: &Json) -> Result<(), Failure> {
    let ps = per_second(db.precision().map_err(engine)?);
    match s(op.get("op").unwrap()) {
        "create_table" | "add_fields" => {
            let table = s(op.get("table").unwrap());
            let fields: Vec<(&str, ColumnType)> = obj(op.get("fields").unwrap())
                .iter()
                .map(|(k, v)| (k.as_str(), column_type(s(v))))
                .collect();
            if s(op.get("op").unwrap()) == "create_table" {
                db.create_table(table, &fields).map_err(engine)
            } else {
                db.add_fields(table, &fields).map_err(engine)
            }
        }
        "write_lp" => {
            let from = per_second(precision(op.get("precision").map_or("ns", |p| s(p))));
            sql::ingest::write_lp(db, s(op.get("text").unwrap()).as_bytes(), from, 0)
                .map(|_| ())
                .map_err(engine)
        }
        "append" => {
            let mut w = db.writer();
            for r in arr(op.get("rows").unwrap()) {
                let table = s(r.get("table").unwrap());
                let tags: Vec<(&str, &str)> = r
                    .get("tags")
                    .map(|t| obj(t).iter().map(|(k, v)| (k.as_str(), s(v))).collect())
                    .unwrap_or_default();
                let ts = time(r.get("time").unwrap(), ps)?;
                let pos = sql::ingest::positions(db, table).map_err(engine)?;
                let mut row: Vec<Option<Value>> = Vec::new();
                for (k, v) in obj(r.get("fields").unwrap()) {
                    let at = *pos
                        .get(k)
                        .ok_or_else(|| invalid(format!("table {table:?} has no field {k:?}")))?;
                    if row.len() <= at {
                        row.resize(at + 1, None);
                    }
                    row[at] = value(v);
                }
                w.append(table, &tags, ts, &row).map_err(engine)?;
            }
            w.commit().map(|_| ()).map_err(engine)
        }
        other => panic!("unknown setup op {other:?}"),
    }
}

fn agg(j: &Json) -> Agg {
    let a = arr(j);
    let field = s(&a[1]).to_owned();
    match s(&a[0]) {
        "count" => Agg::count(field),
        "sum" => Agg::sum(field),
        "avg" => Agg::avg(field),
        "min" => Agg::min(field),
        "max" => Agg::max(field),
        "first" => Agg::first(field),
        "last" => Agg::last(field),
        "time_weighted_avg" => Agg::time_weighted_avg(field),
        "m4" => Agg::m4(field),
        other => panic!("unknown aggregate {other:?}"),
    }
}

fn tag_filters(j: &Json, negate: bool) -> Vec<TagFilter> {
    obj(j)
        .iter()
        .map(|(k, v)| match (v, negate) {
            (Json::Str(x), false) => TagFilter::Eq(k.clone(), x.clone()),
            (Json::Str(x), true) => TagFilter::Ne(k.clone(), x.clone()),
            (Json::Arr(xs), false) => {
                TagFilter::In(k.clone(), xs.iter().map(|x| s(x).to_owned()).collect())
            }
            _ => panic!("bad tag filter {k:?}: {v:?}"),
        })
        .collect()
}

/// A builder query: `{"table": ..., "steps": [[method, args...], ...]}`, the method calls of
/// the bindings' `Query`.
fn build(q: &Json, ps: i64) -> Result<Query, Failure> {
    let mut out = Query::table(s(q.get("table").unwrap()));
    let (mut start, mut end) = (None, None);
    for step in q.get("steps").map(arr).unwrap_or_default() {
        let a = arr(step);
        let args = &a[1..];
        out = match s(&a[0]) {
            m @ ("where" | "where_not") => tag_filters(&args[0], m == "where_not")
                .into_iter()
                .fold(out, Query::filter),
            "filter" => {
                let op = match s(&args[1]) {
                    "=" | "==" => CmpOp::Eq,
                    "!=" => CmpOp::Ne,
                    "<" => CmpOp::Lt,
                    "<=" => CmpOp::Le,
                    ">" => CmpOp::Gt,
                    ">=" => CmpOp::Ge,
                    o => return Err(invalid(format!("unknown operator {o:?}"))),
                };
                out.filter_field(s(&args[0]), op, value(&args[2]).unwrap())
            }
            "time" => {
                start = args.first().filter(|j| **j != Json::Null).cloned();
                end = args.get(1).filter(|j| **j != Json::Null).cloned();
                out
            }
            "fields" => out.fields(args.iter().map(|f| s(f).to_owned())),
            "aggregate" => out.aggregate(args.iter().map(agg)),
            "bucket" => out.bucket(duration(&args[0])?, args[1..].iter().map(agg)),
            "group_by" if args.is_empty() => out.group_by(GroupBy::All),
            "group_by" => out.group_by(GroupBy::Tags(
                args.iter().map(|t| s(t).to_owned()).collect(),
            )),
            "fill" => out.fill(match s(&args[0]) {
                "none" => Fill::None,
                "null" => Fill::Null,
                "previous" | "locf" => Fill::Locf,
                "linear" => Fill::Linear,
                f => return Err(invalid(format!("unknown fill {f:?}"))),
            }),
            "sma" => out.window(Window::Sma {
                field: s(&args[0]).to_owned(),
                window: duration(&args[1])?,
            }),
            "ema" => out.window(Window::Ema {
                field: s(&args[0]).to_owned(),
                tau: duration(&args[1])?,
            }),
            other => panic!("unknown query step {other:?}"),
        };
    }
    let start = start.map(|t| time(&t, ps)).transpose()?;
    let end = end.map(|t| time(&t, ps)).transpose()?;
    Ok(match (start, end) {
        (None, None) => out,
        (Some(a), None) => out.time(a..),
        (None, Some(b)) => out.time(..b),
        (Some(a), Some(b)) => out.time(a..b),
    })
}

/// A result: column names and types, then rows.
struct Table {
    columns: Vec<(String, &'static str)>,
    rows: Vec<Vec<Json>>,
}

fn type_label(c: &OutCol) -> &'static str {
    match c {
        OutCol::Time(_) => "timestamp",
        OutCol::Tag { .. } => "str",
        OutCol::Value { ty, .. } => sql::ingest::type_name(*ty),
    }
}

fn run(db: &Db, plan: &sql::Plan) -> Result<Table, Failure> {
    let batches: Vec<_> = db.query(&plan.query).map_err(engine)?.collect();
    let rows = sql::row_order(plan, &batches)
        .into_iter()
        .map(|(b, r)| {
            let batch = &batches[b];
            plan.columns
                .iter()
                .map(|c| match c {
                    OutCol::Time(_) => Json::Int(batch.ts[r]),
                    OutCol::Tag { key, .. } => batch
                        .tags
                        .iter()
                        .find(|(k, _)| k == key)
                        .map_or(Json::Null, |(_, v)| Json::Str(v.clone())),
                    OutCol::Value { index, .. } => match batch.columns[*index].get(r) {
                        None => Json::Null,
                        Some(Value::F64(x)) if x.is_nan() => Json::Str("NaN".into()),
                        Some(Value::F64(x)) if x.is_infinite() => {
                            Json::Str(if x > 0.0 { "Infinity" } else { "-Infinity" }.into())
                        }
                        Some(Value::F64(x)) => Json::Num(x),
                        Some(Value::I64(x)) => Json::Int(x),
                        Some(Value::Bool(x)) => Json::Bool(x),
                        Some(Value::Str(x)) => Json::Str(x),
                        Some(Value::Histogram(h)) => Json::Str(format!("{h:?}")),
                    },
                })
                .collect()
        })
        .collect();
    Ok(Table {
        columns: plan
            .columns
            .iter()
            .map(|c| (c.name().to_owned(), type_label(c)))
            .collect(),
        rows,
    })
}

fn run_case(db: &Db, case: &Json) -> Result<Table, Failure> {
    let ps = per_second(db.precision().map_err(engine)?);
    let plan = if let Some(q) = case.get("sql") {
        let table_of = |name: &str| sql::table_info(db, name);
        sql::compile(s(q), &params(case.get("params")), &table_of, ps, 0)
            .map_err(|e| ("SqlError", e))?
    } else if let Some(q) = case.get("query") {
        sql::query_plan(db, build(q, ps)?).map_err(engine)?
    } else if let Some(l) = case.get("latest") {
        let table = s(l.get("table").unwrap());
        let fields: Vec<String> = match l.get("fields") {
            Some(f) => arr(f).iter().map(|x| s(x).to_owned()).collect(),
            None => db
                .table(table)
                .map_err(engine)?
                .map(|t| t.fields.into_iter().map(|f| f.name).collect())
                .unwrap_or_default(),
        };
        sql::query_plan(db, Query::latest(table, fields)).map_err(engine)?
    } else {
        panic!("a case needs sql, query or latest: {case:?}");
    };
    run(db, &plan)
}

/// Expected and actual cells agree: integers as JSON integers (or decimal strings, for values
/// beyond 2^53), floats exactly, with "NaN" and "±Infinity" as strings.
fn same(ty: &str, want: &Json, got: &Json) -> bool {
    match (ty, want, got) {
        (_, Json::Null, Json::Null) => true,
        ("f64", Json::Int(a), Json::Num(b)) => (*a as f64) == *b,
        ("f64", Json::Num(a), Json::Num(b)) => {
            a == b && a.is_sign_negative() == b.is_sign_negative()
        }
        ("i64" | "timestamp", Json::Str(a), Json::Int(b)) => a.parse::<i64>().ok() == Some(*b),
        _ => want == got,
    }
}

fn check_result(label: &str, case: &Json, got: Result<Table, Failure>) {
    if let Some(e) = case.get("error") {
        match got {
            Err((name, _)) => assert_eq!(name, s(e), "{label}: wrong error"),
            Ok(t) => panic!("{label}: expected {}, got {} rows", s(e), t.rows.len()),
        }
        return;
    }
    let t = match got {
        Ok(t) => t,
        Err((name, msg)) => panic!("{label}: {name}: {msg}"),
    };
    let want_cols: Vec<(String, String)> = arr(case.get("columns").unwrap())
        .iter()
        .map(|c| {
            let c = arr(c);
            (s(&c[0]).to_owned(), s(&c[1]).to_owned())
        })
        .collect();
    let got_cols: Vec<(String, String)> = t
        .columns
        .iter()
        .map(|(n, ty)| (n.clone(), (*ty).to_owned()))
        .collect();
    assert_eq!(got_cols, want_cols, "{label}: columns");
    let want_rows = arr(case.get("rows").unwrap());
    assert_eq!(
        t.rows.len(),
        want_rows.len(),
        "{label}: row count; got {:?}",
        t.rows
    );
    for (i, (want, got)) in want_rows.iter().zip(&t.rows).enumerate() {
        let want = arr(want);
        assert_eq!(want.len(), got.len(), "{label}: row {i} width");
        for (j, (w, g)) in want.iter().zip(got).enumerate() {
            assert!(
                same(&want_cols[j].1, w, g),
                "{label}: row {i}, column {:?}: want {w:?}, got {g:?}\n  rows: {:?}",
                want_cols[j].0,
                t.rows
            );
        }
    }
}

fn run_file(path: &Path) -> usize {
    let text = std::fs::read_to_string(path).unwrap();
    let doc = json::parse(&text).unwrap_or_else(|| panic!("{}: bad JSON", path.display()));
    let file = path.file_name().unwrap().to_string_lossy().into_owned();
    let dir = std::env::temp_dir().join(format!(
        "tritan-conformance-{}-{}",
        std::process::id(),
        file.trim_end_matches(".json")
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let opts = Options {
        precision: precision(doc.get("precision").map_or("ms", |p| s(p))),
        ..Options::default()
    };
    let db = Db::open(&dir, opts).unwrap();
    for (i, op) in doc
        .get("setup")
        .map(arr)
        .unwrap_or_default()
        .iter()
        .enumerate()
    {
        let label = format!("{file}: setup {i}");
        match (setup_op(&db, op), op.get("error")) {
            (Ok(()), None) => {}
            (Ok(()), Some(e)) => panic!("{label}: expected {}", s(e)),
            (Err((name, _)), Some(e)) => assert_eq!(name, s(e), "{label}: wrong error"),
            (Err((name, msg)), None) => panic!("{label}: {name}: {msg}"),
        }
    }
    let cases = doc.get("cases").map(arr).unwrap_or_default();
    for case in cases {
        let label = format!("{file}: {}", s(case.get("name").unwrap()));
        check_result(&label, case, run_case(&db, case));
    }
    db.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    cases.len()
}

#[test]
fn conformance() {
    let mut files: Vec<PathBuf> = std::fs::read_dir(cases_dir())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    files.sort();
    assert!(!files.is_empty(), "no cases in {}", cases_dir().display());
    let n: usize = files.iter().map(|f| run_file(f)).sum();
    eprintln!("conformance: {n} cases in {} files", files.len());
}
