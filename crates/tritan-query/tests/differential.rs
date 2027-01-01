//! Differential test (M4 gate): random databases and random queries, checked against a naive
//! oracle that computes every answer directly from `Db::scan` rows (the merged points, whose
//! correctness the storage crash simulation checks) without block summaries.
//!
//! Seeds: `TRITAN_QUERY_SEEDS` (default 200), from `TRITAN_QUERY_SEED` (default 0).

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::collections::BTreeMap;
use std::time::Duration;
use tritan_query::{
    Agg, AggKind, CmpOp, FieldFilter, Fill, GroupBy, Query, RecordBatch, Select, TagFilter,
    execute, schema,
};
use tritan_sim::{Rng, SimClock, SimIo};
use tritan_storage::{Batch, ColumnType, Db, Options, Row, SyncMode, Value};

type SimDb = Db<SimIo, SimClock>;

const T0: i64 = 20_815 * 86_400_000;
const FIELDS: [(&str, ColumnType); 4] = [
    ("f", ColumnType::F64),
    ("i", ColumnType::I64),
    ("b", ColumnType::Bool),
    ("s", ColumnType::Str),
];
const HOSTS: u64 = 5;

/// A random database: 2 racks × up to 5 hosts, points over about 3 hours with rewrites,
/// stragglers, nulls and NaNs, small blocks and occasional checkpoints.
fn build(rng: &mut Rng) -> (SimIo, SimDb, Vec<i64>) {
    let io = SimIo::new(rng.next_u64());
    let clock = SimClock::new(T0 + 4 * 3_600_000);
    let opts = Options {
        sync: SyncMode::Never,
        block_rows: 2 + rng.below(30) as usize,
        head_chunk_rows: 1 + rng.below(8) as usize,
        reorder_window: Duration::from_secs(rng.below(600)),
        // The clock stands still: with a quiet period, recently written days never fall due.
        compaction_quiet: if rng.chance(0.5) {
            Duration::ZERO
        } else {
            Options::default().compaction_quiet
        },
        ..Options::default()
    };
    let mut db = Db::open(io.clone(), clock, "db", opts).unwrap();
    // The last field is sometimes added part-way, so older blocks and head chunks lack it.
    let late_field = rng.chance(0.3);
    // Sometimes points spread over two or three days, so closed days get compacted.
    let step = if rng.chance(0.3) { 360_000 } else { 60_000 };
    let batches = rng.below(40);
    let add_at = rng.below(batches + 1);
    let n0 = if late_field {
        FIELDS.len() - 1
    } else {
        FIELDS.len()
    };
    db.create_table("m", &FIELDS[..n0]).unwrap();
    let mut ids = Vec::new();
    for h in 0..1 + rng.below(HOSTS) {
        let host = format!("h{h}");
        let rack = format!("r{}", h % 2);
        let mut tags = vec![("host", host.as_str())];
        if h != 3 {
            tags.push(("rack", rack.as_str())); // h3 has no rack
        }
        ids.push(db.series("m", &tags).unwrap());
    }
    let mut written: Vec<(u64, i64)> = Vec::new();
    let mut clock_ts = T0;
    for batch in 0..batches {
        if late_field && batch == add_at {
            db.add_fields("m", &FIELDS[n0..]).unwrap();
        }
        let arity = if late_field && batch < add_at {
            n0
        } else {
            FIELDS.len()
        };
        let mut b = Batch::new();
        for _ in 0..1 + rng.below(40) {
            let (s, ts) = match rng.below(10) {
                0 if !written.is_empty() => written[rng.below(written.len() as u64) as usize],
                1 => (
                    ids[rng.below(ids.len() as u64) as usize],
                    clock_ts - rng.below(3_600_000) as i64,
                ),
                _ => {
                    clock_ts += rng.below(step) as i64;
                    (ids[rng.below(ids.len() as u64) as usize], clock_ts)
                }
            };
            written.push((s, ts));
            let f = match rng.below(15) {
                0 => f64::NAN,
                _ => (rng.below(200) as f64 - 100.0) / 4.0,
            };
            let i = rng.below(1000) as i64 - 500;
            let (bit, txt) = (rng.chance(0.5), format!("x{}", rng.below(3)));
            let keep = [
                rng.chance(0.85),
                rng.chance(0.8),
                rng.chance(0.8),
                rng.chance(0.5),
            ];
            let row = [
                keep[0].then_some(Value::F64(f)),
                keep[1].then_some(Value::I64(i)),
                keep[2].then_some(Value::Bool(bit)),
                keep[3].then_some(Value::Str(txt)),
            ];
            b.push(s, ts, &row[..arity]);
        }
        db.write(&b).unwrap();
        if rng.chance(0.15) {
            db.checkpoint().unwrap();
        }
    }
    if late_field && add_at == batches {
        db.add_fields("m", &FIELDS[n0..]).unwrap();
    }
    let stamps = written.iter().map(|&(_, ts)| ts).collect();
    (io, db, stamps)
}

/// `stamps`: written timestamps, so range bounds sometimes fall exactly on points.
fn random_query(rng: &mut Rng, stamps: &[i64]) -> Query {
    let mut q = Query::table("m");
    match rng.below(5) {
        0 => q = q.filter_tag("rack", "r0"),
        1 => {
            q = q.filter(TagFilter::In(
                "host".into(),
                vec!["h1".into(), "h3".into(), "h9".into()],
            ))
        }
        2 => q = q.filter(TagFilter::Ne("rack".into(), "r1".into())),
        _ => {}
    }
    let bounded = rng.chance(0.7);
    if bounded {
        let pick = |rng: &mut Rng, fallback: i64| match stamps.len() {
            n if n > 0 && rng.chance(0.4) => stamps[rng.below(n as u64) as usize],
            _ => fallback,
        };
        let fa = T0 - 600_000 + rng.below(4 * 3_600_000) as i64;
        let a = pick(rng, fa);
        let fb = a + rng.below(3 * 3_600_000) as i64;
        let b = pick(rng, fb).max(a);
        q = q.time(a..=b);
    }
    // Field filters: sometimes one or two, against every field type.
    if rng.chance(0.3) {
        let ops = [
            CmpOp::Eq,
            CmpOp::Ne,
            CmpOp::Lt,
            CmpOp::Le,
            CmpOp::Gt,
            CmpOp::Ge,
        ];
        for _ in 0..1 + rng.below(2) {
            let op = ops[rng.below(6) as usize];
            q = match rng.below(5) {
                0 => q.filter_field("f", op, Value::F64((rng.below(200) as f64 - 100.0) / 4.0)),
                1 => q.filter_field("f", op, Value::I64(rng.below(50) as i64 - 25)),
                2 => q.filter_field("i", op, Value::I64(rng.below(1000) as i64 - 500)),
                3 => q.filter_field("s", op, Value::Str(format!("x{}", rng.below(3)))),
                _ => q.filter_field(
                    "b",
                    [CmpOp::Eq, CmpOp::Ne][rng.below(2) as usize],
                    Value::Bool(rng.chance(0.5)),
                ),
            };
        }
    }
    if rng.chance(0.3) {
        let fields: Vec<&str> = FIELDS
            .iter()
            .filter(|_| rng.chance(0.6))
            .map(|f| f.0)
            .collect();
        return q.fields(fields);
    }
    let kinds = [
        AggKind::Count,
        AggKind::Sum,
        AggKind::Avg,
        AggKind::Min,
        AggKind::Max,
        AggKind::First,
        AggKind::Last,
        AggKind::TimeWeightedAvg,
        AggKind::M4,
        AggKind::Increase,
        AggKind::Rate,
    ];
    let group_by = match rng.below(4) {
        0 => GroupBy::Tags(vec!["rack".into()]),
        1 => GroupBy::All,
        _ => GroupBy::Series,
    };
    let mut aggs = Vec::new();
    for _ in 0..1 + rng.below(4) {
        let mut kind = kinds[rng.below(kinds.len() as u64) as usize];
        if kind == AggKind::TimeWeightedAvg && group_by != GroupBy::Series {
            continue;
        }
        if kind == AggKind::Rate && !bounded {
            kind = AggKind::Increase; // rate without buckets needs a bounded range
        }
        let field = match kind {
            AggKind::Count => FIELDS[rng.below(4) as usize].0,
            AggKind::First | AggKind::Last => FIELDS[rng.below(3) as usize].0,
            _ => FIELDS[rng.below(2) as usize].0,
        };
        aggs.push(Agg {
            kind,
            field: field.into(),
        });
    }
    q = match rng.below(3) {
        0 => q.aggregate(aggs),
        _ => {
            let width = [60_000, 600_000, 3_600_000, 7_000_000][rng.below(4) as usize];
            q.bucket(Duration::from_millis(width), aggs)
        }
    };
    q = q.group_by(group_by);
    if bounded
        && matches!(
            q.select,
            Select::Aggregate {
                bucket: Some(_),
                ..
            }
        )
    {
        q = q.fill([Fill::None, Fill::Null, Fill::Locf, Fill::Linear][rng.below(4) as usize]);
    }
    q
}

// ---------------------------------------------------------------------------------------------
// The oracle

/// A comparable cell: floats by bits with one NaN, or approximately for sums and averages.
#[derive(Debug, Clone)]
enum Cell {
    Null,
    Exact(String),
    Approx(f64),
}

impl PartialEq for Cell {
    fn eq(&self, other: &Cell) -> bool {
        match (self, other) {
            (Cell::Null, Cell::Null) => true,
            (Cell::Exact(a), Cell::Exact(b)) => a == b,
            (Cell::Approx(a), Cell::Approx(b)) => close(*a, *b),
            (Cell::Approx(a), Cell::Exact(e)) | (Cell::Exact(e), Cell::Approx(a)) => {
                (a.is_nan() && e == "NaN")
                    || e.strip_prefix('f')
                        .and_then(|h| u64::from_str_radix(h, 16).ok())
                        .is_some_and(|bits| close(*a, f64::from_bits(bits)))
            }
            _ => false,
        }
    }
}

fn close(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a == b || (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
}

fn exact(v: &Option<Value>) -> Cell {
    match v {
        None => Cell::Null,
        Some(Value::F64(x)) if x.is_nan() => Cell::Exact("NaN".into()),
        Some(Value::F64(x)) => Cell::Exact(format!("f{:x}", x.to_bits())),
        Some(v) => Cell::Exact(format!("{v:?}")),
    }
}

fn approx(v: Option<f64>) -> Cell {
    v.map_or(Cell::Null, Cell::Approx)
}

/// One expected batch: series, tags, timestamps, column names and cells.
type Expected = (
    Option<u64>,
    Vec<(String, String)>,
    Vec<i64>,
    Vec<String>,
    Vec<Vec<Cell>>,
);

fn actual(b: &RecordBatch, approx_cols: &[bool]) -> Expected {
    let cols = b
        .columns
        .iter()
        .zip(approx_cols)
        .map(|(c, &ap)| {
            (0..b.len())
                .map(|i| match (c.get(i), ap) {
                    (Some(Value::F64(x)), true) => Cell::Approx(x),
                    (v, _) => exact(&v),
                })
                .collect()
        })
        .collect();
    (
        b.series,
        b.tags.clone(),
        b.ts.clone(),
        b.names.clone(),
        cols,
    )
}

fn field(name: &str) -> (usize, ColumnType) {
    let i = FIELDS.iter().position(|f| f.0 == name).unwrap();
    (i, FIELDS[i].1)
}

/// (ts, series, value) of one field's non-null values in a bucket.
type Points = Vec<(i64, u64, Value)>;

/// An oracle group: series (per-series grouping), tags, and per bucket the points per field.
type OracleGroup = (
    Option<u64>,
    Vec<(String, String)>,
    BTreeMap<i64, Vec<Points>>,
);

fn numeric(v: &Value) -> Option<f64> {
    match v {
        Value::F64(x) => Some(*x),
        Value::I64(x) => Some(*x as f64),
        _ => None,
    }
}

/// The naive aggregate over points sorted by (ts, series).
fn naive(kind: AggKind, ty: ColumnType, pts: &Points) -> Vec<Cell> {
    let real: Vec<&(i64, u64, Value)> = pts
        .iter()
        .filter(|p| numeric(&p.2).is_some_and(|x| !x.is_nan()))
        .collect();
    let first = pts.first().map(|p| p.2.clone());
    // Last in time; among equal timestamps the lowest series id.
    let last = pts
        .iter()
        .rev()
        .find(|p| p.0 == pts.last().unwrap().0)
        .map(|_| {
            let t = pts.last().unwrap().0;
            pts.iter().find(|p| p.0 == t).unwrap().2.clone()
        });
    let lo = real.iter().min_by(|a, b| {
        numeric(&a.2)
            .unwrap()
            .partial_cmp(&numeric(&b.2).unwrap())
            .unwrap()
            .then(a.0.cmp(&b.0))
    });
    let hi = real.iter().min_by(|a, b| {
        numeric(&b.2)
            .unwrap()
            .partial_cmp(&numeric(&a.2).unwrap())
            .unwrap()
            .then(a.0.cmp(&b.0))
    });
    let sum: f64 = real.iter().map(|p| numeric(&p.2).unwrap()).sum();
    let as_ty = |x: Option<&&(i64, u64, Value)>| x.map(|p| p.2.clone());
    match kind {
        AggKind::Increase | AggKind::Rate => unreachable!("per series, in the oracle"),
        AggKind::HistogramCount
        | AggKind::HistogramSum
        | AggKind::HistogramAvg
        | AggKind::HistogramQuantile(_)
        | AggKind::HistogramFraction(..) => unreachable!("no histograms here"),
        AggKind::Count => vec![exact(&Some(Value::I64(pts.len() as i64)))],
        AggKind::Sum => match ty {
            ColumnType::F64 => vec![approx((!real.is_empty()).then_some(sum))],
            _ => {
                let s: i64 = pts
                    .iter()
                    .map(|p| if let Value::I64(x) = p.2 { x } else { 0 })
                    .sum();
                vec![exact(&(!pts.is_empty()).then_some(Value::I64(s)))]
            }
        },
        AggKind::Avg => vec![approx((!real.is_empty()).then(|| sum / real.len() as f64))],
        AggKind::Min => vec![exact(&as_ty(lo))],
        AggKind::Max => vec![exact(&as_ty(hi))],
        AggKind::First => vec![exact(&first)],
        AggKind::Last => vec![exact(&last)],
        AggKind::TimeWeightedAvg => {
            // One series: LOCF integral over consecutive values; NaN steps add nothing.
            let span = pts.last().map_or(0, |p| p.0) - pts.first().map_or(0, |p| p.0);
            let mut integral = 0.0;
            for w in pts.windows(2) {
                let x = numeric(&w[0].2).unwrap();
                if !x.is_nan() {
                    integral += x * (w[1].0 - w[0].0) as f64;
                }
            }
            vec![approx(
                (!real.is_empty() && span > 0).then(|| integral / span as f64),
            )]
        }
        AggKind::M4 => {
            let t = |p: Option<i64>| exact(&p.map(Value::I64));
            vec![
                exact(&first),
                exact(&last),
                exact(&as_ty(lo)),
                exact(&as_ty(hi)),
                t(pts.first().map(|p| p.0)),
                t(pts.last().map(|p| p.0)),
                t(lo.map(|p| p.0)),
                t(hi.map(|p| p.0)),
            ]
        }
    }
}

fn names_of(a: &Agg) -> Vec<String> {
    match a.kind {
        AggKind::M4 => [
            "first",
            "last",
            "min",
            "max",
            "time_first",
            "time_last",
            "time_min",
            "time_max",
        ]
        .iter()
        .map(|k| format!("{k}({})", a.field))
        .collect(),
        AggKind::TimeWeightedAvg => vec![format!("time_weighted_avg({})", a.field)],
        k => vec![format!("{}({})", format!("{k:?}").to_lowercase(), a.field)],
    }
}

fn is_approx(a: &Agg) -> Vec<bool> {
    let (_, ty) = field(&a.field);
    match a.kind {
        AggKind::Avg | AggKind::TimeWeightedAvg | AggKind::Increase | AggKind::Rate => vec![true],
        AggKind::Sum => vec![ty == ColumnType::F64],
        AggKind::M4 => vec![false; 8],
        _ => vec![false],
    }
}

/// A field filter, naively: floats compare as f64 (exact for this data), null fails.
fn keeps(f: &FieldFilter, row: &Row) -> bool {
    let v = row.values.get(field(&f.field).0).cloned().flatten();
    let ord = match (v, &f.value) {
        (None, _) => return false,
        (Some(Value::Str(a)), Value::Str(b)) => a.as_str().partial_cmp(b.as_str()),
        (Some(Value::Bool(a)), Value::Bool(b)) => a.partial_cmp(b),
        (Some(a), b) => numeric(&a).unwrap().partial_cmp(&numeric(b).unwrap()),
    };
    match (ord, f.op) {
        (None, op) => op == CmpOp::Ne,
        (Some(o), CmpOp::Eq) => o.is_eq(),
        (Some(o), CmpOp::Ne) => o.is_ne(),
        (Some(o), CmpOp::Lt) => o.is_lt(),
        (Some(o), CmpOp::Le) => o.is_le(),
        (Some(o), CmpOp::Gt) => o.is_gt(),
        (Some(o), CmpOp::Ge) => o.is_ge(),
    }
}

fn oracle(db: &SimDb, q: &Query) -> Vec<Expected> {
    let ids = db.find_series("m", &q.filters).unwrap();
    let rows: Vec<(u64, Vec<Row>)> = ids
        .iter()
        .map(|&s| {
            let mut r = db.scan(s, q.t0, q.t1).unwrap();
            r.retain(|row| q.field_filters.iter().all(|f| keeps(f, row)));
            (s, r)
        })
        .filter(|(_, r)| !r.is_empty())
        .collect();
    let tags = |s: u64| db.series_def(s).unwrap().tags.clone();
    match &q.select {
        Select::Raw { fields, .. } => {
            let cols: Vec<(usize, ColumnType)> = match fields {
                None => (0..4).map(|i| (i, FIELDS[i].1)).collect(),
                Some(f) => f.iter().map(|n| field(n)).collect(),
            };
            rows.iter()
                .map(|(s, r)| {
                    let cells = cols
                        .iter()
                        .map(|&(f, _)| r.iter().map(|row| exact(&row.values[f])).collect())
                        .collect();
                    let names = cols.iter().map(|&(f, _)| FIELDS[f].0.to_owned()).collect();
                    (
                        Some(*s),
                        tags(*s),
                        r.iter().map(|row| row.ts).collect(),
                        names,
                        cells,
                    )
                })
                .collect()
        }
        Select::Aggregate {
            bucket,
            aggs,
            group_by,
            fill,
        } => {
            let w = bucket.map(|d| d.as_millis() as i64);
            let bucket_of = |t: i64| w.map_or(q.t0, |w| t.div_euclid(w) * w);
            // group key -> (series, tags, bucket -> field -> points)
            let mut groups: BTreeMap<Vec<String>, OracleGroup> = BTreeMap::new();
            // group key -> bucket -> per field: the counter increase, series by series: each pair
            // of consecutive non-NaN values adds its step to the later value's bucket.
            let mut incs: BTreeMap<Vec<String>, BTreeMap<i64, Vec<f64>>> = BTreeMap::new();
            for (s, r) in &rows {
                let t = tags(*s);
                let (key, series, gtags) = match group_by {
                    GroupBy::Series => (vec![format!("{s:020}")], Some(*s), t.clone()),
                    GroupBy::All => (vec![], None, vec![]),
                    GroupBy::Tags(keys) => {
                        let vals: Vec<String> = keys
                            .iter()
                            .map(|k| {
                                t.iter()
                                    .find(|(tk, _)| tk == k)
                                    .map(|(_, v)| v.clone())
                                    .unwrap_or_default()
                            })
                            .collect();
                        let gt = keys.iter().cloned().zip(vals.iter().cloned()).collect();
                        (vals, None, gt)
                    }
                };
                let inc = incs.entry(key.clone()).or_default();
                let mut prev: Vec<Option<f64>> = vec![None; 4];
                for row in r {
                    for (f, v) in row.values.iter().enumerate() {
                        let Some(x) = v.as_ref().and_then(numeric) else {
                            continue;
                        };
                        if let Some(a) = prev[f]
                            && !a.is_nan()
                            && !x.is_nan()
                        {
                            let step = if x >= a { x - a } else { x };
                            inc.entry(bucket_of(row.ts)).or_insert_with(|| vec![0.0; 4])[f] += step;
                        }
                        prev[f] = Some(x);
                    }
                }
                let g = groups
                    .entry(key)
                    .or_insert_with(|| (series, gtags, BTreeMap::new()));
                for row in r {
                    let per_field =
                        g.2.entry(bucket_of(row.ts))
                            .or_insert_with(|| vec![Vec::new(); 4]);
                    for (f, v) in row.values.iter().enumerate() {
                        if let Some(v) = v {
                            per_field[f].push((row.ts, *s, v.clone()));
                        }
                    }
                }
            }
            let mut out = Vec::new();
            for (key, (series, gtags, mut buckets)) in groups {
                for pf in buckets.values_mut() {
                    for p in pf.iter_mut() {
                        p.sort_by_key(|p| (p.0, p.1));
                    }
                }
                // Buckets with a value in some needed field.
                let needed: Vec<usize> = aggs.iter().map(|a| field(&a.field).0).collect();
                buckets.retain(|_, pf| needed.iter().any(|&f| !pf[f].is_empty()));
                if buckets.is_empty() {
                    continue;
                }
                let starts: Vec<i64> = match (fill, w) {
                    (Fill::None, _) | (_, None) => buckets.keys().copied().collect(),
                    (_, Some(w)) => {
                        let (b0, b1) = (bucket_of(q.t0), bucket_of(q.t1));
                        (0..=(b1 - b0) / w).map(|k| b0 + k * w).collect()
                    }
                };
                let (mut names, mut cols) = (Vec::new(), Vec::new());
                for a in aggs {
                    let (f, ty) = field(&a.field);
                    let n = names_of(a).len();
                    let mut agg_cols: Vec<Vec<Cell>> = vec![Vec::new(); n];
                    for b in &starts {
                        let cells = match buckets.get(b) {
                            Some(pf) if matches!(a.kind, AggKind::Increase | AggKind::Rate) => {
                                let real = pf[f]
                                    .iter()
                                    .any(|p| numeric(&p.2).is_some_and(|x| !x.is_nan()));
                                let inc =
                                    incs.get(&key).and_then(|m| m.get(b)).map_or(0.0, |v| v[f]);
                                // Timestamps are in milliseconds.
                                let span = match w {
                                    Some(w) => w as f64 / 1000.0,
                                    None => (q.t1 as f64 - q.t0 as f64 + 1.0) / 1000.0,
                                };
                                let v = if a.kind == AggKind::Rate {
                                    inc / span
                                } else {
                                    inc
                                };
                                vec![approx(real.then_some(v))]
                            }
                            Some(pf) => naive(a.kind, ty, &pf[f]),
                            None => vec![Cell::Null; n],
                        };
                        for (c, cell) in agg_cols.iter_mut().zip(cells) {
                            c.push(cell);
                        }
                    }
                    for c in &mut agg_cols {
                        fill_naive(c, &starts, &buckets, *fill);
                    }
                    names.extend(names_of(a));
                    cols.extend(agg_cols);
                }
                out.push((series, gtags, starts, names, cols));
            }
            out
        }
    }
}

fn fill_naive(c: &mut [Cell], starts: &[i64], buckets: &BTreeMap<i64, Vec<Points>>, fill: Fill) {
    let present: Vec<bool> = starts.iter().map(|b| buckets.contains_key(b)).collect();
    match fill {
        Fill::Locf => {
            for i in 1..c.len() {
                if !present[i] {
                    c[i] = c[i - 1].clone();
                }
            }
        }
        Fill::Linear => {
            let val = |c: &[Cell], i: usize| match &c[i] {
                Cell::Approx(x) if present[i] => Some(*x),
                Cell::Exact(s) if present[i] && s.starts_with('f') => {
                    Some(f64::from_bits(u64::from_str_radix(&s[1..], 16).unwrap()))
                }
                _ => None,
            };
            let snapshot = c.to_vec();
            for i in 0..c.len() {
                if present[i] {
                    continue;
                }
                let a = (0..i).rev().find(|&j| val(&snapshot, j).is_some());
                let b = (i + 1..c.len()).find(|&j| val(&snapshot, j).is_some());
                c[i] = match (a, b) {
                    (Some(a), Some(b)) => {
                        let (xa, xb) = (val(&snapshot, a).unwrap(), val(&snapshot, b).unwrap());
                        let f = (starts[i] - starts[a]) as f64 / (starts[b] - starts[a]) as f64;
                        Cell::Approx(xa + (xb - xa) * f)
                    }
                    _ => Cell::Null,
                };
            }
        }
        Fill::None | Fill::Null => {}
    }
}

#[test]
fn queries_match_the_oracle() {
    let env = |k: &str, d: u64| {
        std::env::var(k)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let (first, n) = (env("TRITAN_QUERY_SEED", 0), env("TRITAN_QUERY_SEEDS", 200));
    let (mut queries, mut compactions) = (0, 0);
    for seed in first..first + n {
        let mut rng = Rng::new(seed);
        let (_io, db, stamps) = build(&mut rng);
        compactions += db.stats().compactions;
        for _ in 0..20 {
            let q = random_query(&mut rng, &stamps);
            let got = match execute(&db, &q) {
                Ok(rows) => rows.collect(),
                Err(e) => panic!("seed {seed}: {q:?}: {e}"),
            };
            // `schema` names and types every batch's columns.
            let cols = schema(db.table("m").unwrap(), &q.select).unwrap();
            for b in &got {
                let have: Vec<(String, ColumnType)> = b
                    .names
                    .iter()
                    .zip(&b.columns)
                    .map(|(n, a)| (n.clone(), a.values.column_type()))
                    .collect();
                assert_eq!(have, cols, "seed {seed}: {q:?}");
            }
            let want = oracle(&db, &q);
            let approx_cols: Vec<bool> = match &q.select {
                Select::Raw { .. } => vec![false; 4],
                Select::Aggregate { aggs, fill, .. } => aggs
                    .iter()
                    .flat_map(|a| {
                        // Linear fill makes float columns approximate.
                        let lin = *fill == Fill::Linear;
                        is_approx(a)
                            .into_iter()
                            .zip(columns_are_f64(a))
                            .map(move |(ap, f)| ap || (lin && f))
                    })
                    .collect(),
            };
            let got: Vec<Expected> = got.iter().map(|b| actual(b, &approx_cols)).collect();
            assert_eq!(
                got.len(),
                want.len(),
                "seed {seed}: {q:?}\ngot {got:?}\nwant {want:?}"
            );
            for (g, w) in got.iter().zip(&want) {
                let ctx = format!("seed {seed}: {q:?}");
                assert_eq!((g.0, &g.1, &g.3), (w.0, &w.1, &w.3), "{ctx}");
                assert_eq!(g.2, w.2, "{ctx}: timestamps");
                for (c, (gc, wc)) in g.4.iter().zip(&w.4).enumerate() {
                    if let Some(i) = (0..gc.len()).find(|&i| gc[i] != wc[i]) {
                        panic!(
                            "{ctx}\ncolumn {} row {i} (ts {}): got {:?}, want {:?}",
                            g.3[c], g.2[i], gc[i], wc[i]
                        );
                    }
                }
            }
            queries += 1;
        }
    }
    assert!(n < 100 || compactions > 0, "no day was ever compacted");
    println!("{queries} queries, {compactions} day compactions");
}

/// Which output columns of `a` are floats.
fn columns_are_f64(a: &Agg) -> Vec<bool> {
    let (_, ty) = field(&a.field);
    let f = ty == ColumnType::F64;
    match a.kind {
        AggKind::Count => vec![false],
        AggKind::Avg | AggKind::TimeWeightedAvg | AggKind::Increase | AggKind::Rate => vec![true],
        AggKind::M4 => vec![f, f, f, f, false, false, false, false],
        _ => vec![f],
    }
}

/// After a checkpoint with blocks inside the query's buckets, an aggregate reads no block: it is
/// answered from the summaries in the index alone.
#[test]
fn aligned_aggregates_read_no_block() {
    let io = SimIo::new(1);
    let opts = Options {
        block_rows: 60,
        ..Options::default()
    };
    let mut db = Db::open(io.clone(), SimClock::new(T0 + 86_400_000), "db", opts).unwrap();
    db.create_table("m", &FIELDS).unwrap();
    let s = db.series("m", &[("host", "a")]).unwrap();
    let mut b = Batch::new();
    for i in 0..3600 {
        b.push(
            s,
            T0 + i * 1000,
            &[Some(Value::F64(i as f64)), Some(Value::I64(i)), None, None],
        );
    }
    db.write(&b).unwrap();
    db.checkpoint().unwrap();
    let q = Query::table("m").time(T0..T0 + 3_600_000).bucket(
        Duration::from_secs(600),
        [
            Agg::avg("f"),
            Agg::max("i"),
            Agg::count("f"),
            Agg::time_weighted_avg("f"),
            Agg::increase("i"),
            Agg::rate("f"),
        ],
    );
    let before = io.stats().ops;
    let out = execute(&db, &q).unwrap().collect();
    assert_eq!(io.stats().ops, before, "no I/O: summaries only");
    assert_eq!(out[0].len(), 6);
    assert_eq!(
        out[0].column("count(f)").unwrap().get(0),
        Some(Value::I64(600))
    );
    assert_eq!(
        out[0].column("max(i)").unwrap().get(5),
        Some(Value::I64(3599))
    );
    assert_eq!(
        out[0].column("avg(f)").unwrap().get(0),
        Some(Value::F64(299.5))
    );
    // A counter rising 1/s: 599 in the first bucket, then 600 each (the step into the bucket
    // counts).
    assert_eq!(
        out[0].column("increase(i)").unwrap().get(0),
        Some(Value::F64(599.0))
    );
    assert_eq!(
        out[0].column("increase(i)").unwrap().get(1),
        Some(Value::F64(600.0))
    );
    assert_eq!(
        out[0].column("rate(f)").unwrap().get(2),
        Some(Value::F64(1.0))
    );
}

/// The paper's aggregation workload on default options, two days, the clock in the second:
/// the open day's blocks never span an hour, so hourly (and coarser, hour-aligned) resampling is
/// answered from summaries alone; the closed day is compacted into 12-hour blocks, so 12-hour and
/// daily buckets still are. An aggregate over an arbitrary range decodes only its two edge blocks
/// per series.
#[test]
fn paper_aggregations_use_summaries() {
    let io = SimIo::new(2);
    let mut db = Db::open(
        io.clone(),
        SimClock::new(T0 + 86_400_000 + 43_200_000),
        "db",
        Options {
            compaction_quiet: Duration::ZERO,
            ..Options::default()
        },
    )
    .unwrap();
    db.create_table("m", &FIELDS).unwrap();
    let ids: Vec<u64> = (0..4)
        .map(|h| db.series("m", &[("host", &format!("h{h}"))]).unwrap())
        .collect();
    let mut rng = Rng::new(5);
    let mut b = Batch::new();
    for i in 0..2 * 8640 {
        for &s in &ids {
            let ts = T0 + i * 10_000 + rng.below(5000) as i64; // jittered, unevenly spaced
            b.push(
                s,
                ts,
                &[
                    Some(Value::F64(rng.below(400) as f64 / 10.0)),
                    Some(Value::I64(i)),
                    None,
                    None,
                ],
            );
        }
        if b.len() >= 5000 {
            db.write(&b).unwrap();
            b.clear();
        }
    }
    db.write(&b).unwrap();
    db.checkpoint().unwrap();
    let reads = |q: &Query| {
        let before = io.stats().ops;
        let out = execute(&db, q).unwrap().collect();
        assert!(!out.is_empty());
        io.stats().ops - before
    };
    let aggs = [
        Agg::avg("f"),
        Agg::min("f"),
        Agg::max("i"),
        Agg::count("f"),
        Agg::time_weighted_avg("f"),
    ];
    // Day 0 is closed and compacted into 12-hour blocks (8640 rows a day fit 12 hours in
    // 8192-row blocks); day 1 is still open, in hourly blocks.
    assert_eq!(db.stats().compactions, 1);
    for width in [12 * 3_600, 86_400] {
        let q = Query::table("m")
            .time(T0..T0 + 2 * 86_400_000)
            .bucket(Duration::from_secs(width), aggs.clone());
        assert_eq!(reads(&q), 0, "{width} s buckets: summaries only");
    }
    for width in [3_600, 6 * 3_600] {
        // Finer buckets decode each compacted block once (2 per series); the open day's
        // hourly blocks still answer from summaries.
        let q = Query::table("m")
            .time(T0..T0 + 2 * 86_400_000)
            .bucket(Duration::from_secs(width), aggs.clone());
        let n = reads(&q);
        let cold = width == 3_600; // later queries find the blocks in the cache
        assert!(
            n == 2 * ids.len() as u64 || (!cold && n == 0),
            "{width} s buckets: {n} reads"
        );
        let day1 = Query::table("m")
            .time(T0 + 86_400_000..T0 + 2 * 86_400_000)
            .bucket(Duration::from_secs(width), aggs.clone());
        assert_eq!(reads(&day1), 0, "{width} s buckets on the open day");
    }
    let whole_days = Query::table("m")
        .time(T0..T0 + 2 * 86_400_000)
        .aggregate(aggs.clone());
    assert_eq!(reads(&whole_days), 0);
    // An arbitrary range: only the first and last hour's blocks are read, per series.
    let odd = Query::table("m")
        .time(T0 + 1_234_567..T0 + 86_400_000 + 7_654_321)
        .aggregate(aggs.clone());
    let edge = reads(&odd);
    assert!(edge > 0 && edge <= 2 * ids.len() as u64, "{edge} reads");
}
