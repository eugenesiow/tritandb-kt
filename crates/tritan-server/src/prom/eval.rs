//! PromQL evaluation over every step of a range at once.
//!
//! Data model: a Prometheus metric is a numeric field of a table. A table with a field named
//! `value` (as Prometheus remote write creates) gives the metric `<table>`; every other numeric
//! field gives `<table>_<field>` (as line protocol from Telegraf is usually queried). Series
//! labels are `__name__` plus the series' tags. Integers and booleans read as floats.
//!
//! Semantics follow Prometheus 3: an instant selector takes the newest sample in
//! `(t - lookback, t]` (a staleness marker ends a series); a range selector `[r]` takes the
//! samples in `(t - r, t]`; `rate`/`increase`/`delta` extrapolate as Prometheus does;
//! arithmetic drops the metric name, filtering comparisons keep it.

use super::parse::{AggOp, BinOp, Expr, Grouping, MatchOp, Matcher, Matching, Selector};
use std::collections::BTreeMap;
use std::sync::Arc;
use tritan::FloatHistogram as FHist;
use tritan::{Array, ColumnType, Db, Histogram, Query, TagFilter, Values};

/// Labels, sorted by name.
pub type Labels = Vec<(String, String)>;

/// One output series: labels and a value per step.
#[derive(Debug, Clone, PartialEq)]
pub struct Series {
    /// Labels.
    pub labels: Labels,
    /// Value per step.
    pub values: Vec<Option<f64>>,
    /// The metric name is to be dropped at the end of evaluation (Prometheus 3's delayed name
    /// removal: `by (__name__)` still sees it).
    pub drop_name: bool,
}

/// The value of an expression.
#[derive(Debug, Clone)]
pub enum Val {
    /// A scalar per step.
    Scalar(Vec<f64>),
    /// An instant vector.
    Vector(Vec<Series>),
    /// A string.
    Str(String),
}

/// A series' samples: (timestamp ms, value), time-ordered.
/// A series' samples in time order, as columns: times in milliseconds and values. The metrics
/// read from one row group share the time column when none of them has a null.
#[derive(Debug, Clone)]
pub struct Samples {
    /// Times, milliseconds since the epoch.
    pub ts: Arc<Vec<i64>>,
    /// Values, one per time.
    pub vs: Vec<f64>,
    /// OTLP reset times (database units, 0 if unknown), one per time, when asked for.
    pub start: Option<Vec<i64>>,
    /// Native histograms, one per time, when histograms were selected (`vs` then holds their
    /// observation counts, or the stale marker).
    pub hs: Option<Vec<Histogram>>,
}

impl Samples {
    /// Number of samples.
    pub fn len(&self) -> usize {
        self.vs.len()
    }

    /// Whether there are none.
    pub fn is_empty(&self) -> bool {
        self.vs.is_empty()
    }

    /// The samples as (time, value) pairs.
    pub fn pairs(&self) -> Vec<(i64, f64)> {
        self.ts
            .iter()
            .copied()
            .zip(self.vs.iter().copied())
            .collect()
    }
}

/// A function of a window's samples, its start (exclusive) and end (inclusive).
/// A range function of a window's times and values, and the window's start and end.
type WindowFn<'a> = dyn Fn(&[i64], &[f64], i64, i64) -> Option<f64> + Sync + 'a;

/// A counter function of a window's times, values and reset times (empty if unknown), and the
/// window's start and end.
type CounterFn<'a> = dyn Fn(&[i64], &[f64], &[i64], i64, i64) -> Option<f64> + Sync + 'a;

/// Prometheus' staleness marker.
pub const STALE_NAN: u64 = 0x7ff0_0000_0000_0002;

fn is_stale(v: f64) -> bool {
    v.to_bits() == STALE_NAN
}

/// Evaluation context. Times are milliseconds since the epoch.
pub struct Ctx<'a> {
    /// The database.
    pub db: &'a Db,
    /// Database units per second.
    pub per_second: i64,
    /// First step.
    pub start: i64,
    /// Step width (> 0).
    pub step: i64,
    /// Number of steps.
    pub steps: usize,
    /// Lookback for instant selectors.
    pub lookback: i64,
    /// Polled between series; true stops the query.
    pub cancel: &'a dyn Fn() -> bool,
}

/// Most samples a query may load.
const MAX_SAMPLES: usize = 50_000_000;

impl Ctx<'_> {
    fn t(&self, i: usize) -> i64 {
        self.start + self.step * i as i64
    }

    fn ms_to_units(&self, ms: i64) -> i64 {
        let u = i128::from(ms) * i128::from(self.per_second) / 1000;
        i64::try_from(u).unwrap_or(if u < 0 { i64::MIN } else { i64::MAX })
    }

    /// Evaluates an expression.
    pub fn eval(&self, e: &Expr) -> Result<Val, String> {
        match e {
            Expr::Num(v) => Ok(Val::Scalar(vec![*v; self.steps])),
            Expr::Str(s) => Ok(Val::Str(s.clone())),
            Expr::Vector(sel) => self.instant(sel),
            Expr::Range(..) => {
                Err("a range vector must be the argument of a function (e.g. rate)".into())
            }
            Expr::Neg(e) => Ok(match self.eval(e)? {
                Val::Scalar(v) => Val::Scalar(v.into_iter().map(|x| -x).collect()),
                Val::Vector(v) => Val::Vector(
                    v.into_iter()
                        .map(|mut s| {
                            s.drop_name = true;
                            s.values.iter_mut().flatten().for_each(|x| *x = -*x);
                            s
                        })
                        .collect(),
                ),
                Val::Str(_) => return Err("unary minus on a string".into()),
            }),
            Expr::Call(name, args) => self.call(name, args),
            Expr::Agg {
                op,
                param,
                expr,
                grouping,
            } => self.aggregate(*op, param.as_deref(), expr, grouping),
            Expr::Binary {
                op,
                lhs,
                rhs,
                return_bool,
                matching,
            } => {
                let l = self.eval(lhs)?;
                let r = self.eval(rhs)?;
                self.binary(*op, l, r, *return_bool, matching)
            }
        }
    }

    /// The series of a selector with their samples in `[from, to]` (milliseconds, inclusive),
    /// time-ordered.
    pub fn select(
        &self,
        sel: &Selector,
        from: i64,
        to: i64,
    ) -> Result<Vec<(Labels, Samples)>, String> {
        self.select_map(sel, from, to, &|labels, samples| Some((labels, samples)))
    }

    /// The native histogram series of a selector with their histograms ([`Samples::hs`]) in
    /// `[from, to]` (milliseconds, inclusive), time-ordered.
    pub fn select_histograms(
        &self,
        sel: &Selector,
        from: i64,
        to: i64,
    ) -> Result<Vec<(Labels, Samples)>, String> {
        self.select_map_with(sel, from, to, false, true, &|labels, samples| {
            Some((labels, samples))
        })
    }

    /// Applies `g` to each series of a selector (its labels and samples in `[from, to]`, in
    /// milliseconds) on the query's worker threads, as each is read, and returns what `g` keeps
    /// in series order.
    pub fn select_map<U: Send>(
        &self,
        sel: &Selector,
        from: i64,
        to: i64,
        g: &(dyn Fn(Labels, Samples) -> Option<U> + Sync),
    ) -> Result<Vec<U>, String> {
        self.select_map_with(sel, from, to, false, false, g)
    }

    /// As [`select_map`](Self::select_map); with `with_start`, samples also carry the OTLP
    /// reset times of their table's `start_time` field, where it has one. With `hist`, only
    /// native histogram metrics are read (into [`Samples::hs`]); without, only numeric ones.
    fn select_map_with<U: Send>(
        &self,
        sel: &Selector,
        from: i64,
        to: i64,
        with_start: bool,
        hist: bool,
        g: &(dyn Fn(Labels, Samples) -> Option<U> + Sync),
    ) -> Result<Vec<U>, String> {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        let mut out = Vec::new();
        let loaded = AtomicUsize::new(0);
        // The selected metrics, per table: one columnar query per table reads them all.
        let mut tables: BTreeMap<String, Vec<MetricRef>> = BTreeMap::new();
        for m in resolve(self.db, &sel.matchers)? {
            // Matchers on a wide row's label (`le`, `quantile`) pick its fields.
            if let Some((k, v)) = &m.label
                && !sel.matchers.iter().all(|x| x.label != *k || x.matches(v))
            {
                continue;
            }
            tables.entry(m.table.clone()).or_default().push(m);
        }
        for (table, metrics) in tables {
            let tag_matchers: Vec<&Matcher> = sel
                .matchers
                .iter()
                .filter(|m| {
                    m.label != "__name__"
                        && !metrics
                            .iter()
                            .any(|r| r.label.as_ref().is_some_and(|(k, _)| *k == m.label))
                })
                .collect();
            let Some(def) = self.db.table(&table).map_err(|e| e.to_string())? else {
                continue;
            };
            // The series the label matchers select, and tag filters that keep the scan to them:
            // equalities, plus for each matched label the values the selected series have
            // (exact when every selected series has the label).
            let mut ids = std::collections::BTreeSet::new();
            let mut values: BTreeMap<&str, std::collections::BTreeSet<String>> = BTreeMap::new();
            let mut all_have = vec![true; tag_matchers.len()];
            for (id, tags) in self
                .db
                .series_list(&table, &[])
                .map_err(|e| e.to_string())?
            {
                let value_of = |k: &str| tags.iter().find(|(n, _)| n == k).map(|(_, v)| v.as_str());
                if !tag_matchers
                    .iter()
                    .all(|m| m.matches(value_of(&m.label).unwrap_or("")))
                {
                    continue;
                }
                ids.insert(id);
                for (i, m) in tag_matchers.iter().enumerate() {
                    match value_of(&m.label) {
                        Some(v) => {
                            values
                                .entry(m.label.as_str())
                                .or_default()
                                .insert(v.to_owned());
                        }
                        None => all_have[i] = false,
                    }
                }
            }
            if ids.is_empty() {
                continue;
            }
            let start_field = with_start
                && def
                    .fields
                    .iter()
                    .any(|f| f.name == "start_time" && f.column_type == ColumnType::I64);
            let mut q = Query::table(&table)
                .time(self.ms_to_units(from)..=self.ms_to_units(to))
                .fields(
                    metrics
                        .iter()
                        .map(|m| def.fields[m.field].name.clone())
                        .chain(start_field.then(|| "start_time".to_owned())),
                );
            for (i, m) in tag_matchers.iter().enumerate() {
                if all_have[i]
                    && let Some(vs) = values.remove(m.label.as_str())
                {
                    q = q.filter(TagFilter::In(m.label.clone(), vs.into_iter().collect()));
                }
            }
            let per_second = self.per_second;
            let (ids, metrics, loaded) = (&ids, &metrics, &loaded);
            let per_series = |b: tritan::RecordBatch| -> Vec<U> {
                if !b.series.is_some_and(|id| ids.contains(&id)) {
                    return Vec::new();
                }
                let n: usize = b
                    .columns
                    .iter()
                    .map(|c| {
                        c.validity
                            .as_ref()
                            .map_or(b.ts.len(), |v| v.iter().filter(|&&x| x).count())
                    })
                    .sum();
                if loaded.fetch_add(n, Relaxed) + n > MAX_SAMPLES {
                    return Vec::new(); // reported once the scan ends
                }
                let ts: Arc<Vec<i64>> =
                    Arc::new(b.ts.iter().map(|&t| units_to_ms(t, per_second)).collect());
                let tags = b.tags;
                let mut columns = b.columns;
                let starts = if start_field { columns.pop() } else { None };
                let mut got = Vec::new();
                for (m, col) in metrics.iter().zip(columns) {
                    let start = starts
                        .as_ref()
                        .map(|s| starts_of(s, col.validity.as_deref()));
                    let mut samples = if hist {
                        hist_samples_of(&ts, col)
                    } else {
                        samples_of(&ts, col)
                    };
                    if samples.vs.len() == start.as_ref().map_or(samples.vs.len(), Vec::len) {
                        samples.start = start;
                    }
                    if samples.is_empty() {
                        continue;
                    }
                    let mut labels: Labels = tags.clone();
                    labels.push(("__name__".into(), m.name.clone()));
                    if let Some((k, v)) = &m.label {
                        labels.retain(|(n, _)| n != k);
                        labels.push(((*k).into(), v.clone()));
                    }
                    labels.sort();
                    got.extend(g(labels, samples));
                }
                got
            };
            let got = self
                .db
                .query_map(&q, self.cancel, &per_series)
                .map_err(|e| e.to_string())?;
            if loaded.load(Relaxed) > MAX_SAMPLES {
                return Err(format!("the query would load over {MAX_SAMPLES} samples"));
            }
            out.extend(got.into_iter().flatten());
        }
        Ok(out)
    }

    fn instant(&self, sel: &Selector) -> Result<Val, String> {
        let from = self.start - sel.offset_ms - self.lookback + 1;
        let to = self.t(self.steps - 1) - sel.offset_ms;
        let (start, step, steps, offset, lookback) = (
            self.start,
            self.step,
            self.steps,
            sel.offset_ms,
            self.lookback,
        );
        let out = self.select_map(sel, from, to, &|labels, samples| {
            let mut values = Vec::with_capacity(steps);
            let mut hi = 0; // samples[..hi] have ts <= t
            for i in 0..steps {
                let t = start + step * i as i64 - offset;
                while hi < samples.len() && samples.ts[hi] <= t {
                    hi += 1;
                }
                values.push(
                    match hi.checked_sub(1).map(|k| (samples.ts[k], samples.vs[k])) {
                        Some((ts, v)) if ts > t - lookback && !is_stale(v) => Some(v),
                        _ => None,
                    },
                );
            }
            values.iter().any(Option::is_some).then_some(Series {
                labels,
                values,
                drop_name: false,
            })
        })?;
        Ok(Val::Vector(out))
    }

    /// Applies `f` to the samples of each window `(t - range, t]` of a range selector.
    fn over_range(&self, e: &Expr, f: &WindowFn<'_>, keep_name: bool) -> Result<Val, String> {
        self.over_range_by(e, f, None, keep_name)
    }

    /// As [`over_range`](Self::over_range), for counters: `cumulative` gets each window's OTLP
    /// reset times too, and `delta` serves OTLP delta series (tagged
    /// `__temporality__="delta"`), whose points are increments rather than totals.
    fn over_counter(
        &self,
        e: &Expr,
        cumulative: &CounterFn<'_>,
        delta: &WindowFn<'_>,
    ) -> Result<Val, String> {
        self.over_range_by(e, delta, Some(cumulative), false)
    }

    /// With `cumulative`, series that are not deltas use it, and `f` serves delta series.
    fn over_range_by(
        &self,
        e: &Expr,
        f: &WindowFn<'_>,
        cumulative: Option<&CounterFn<'_>>,
        keep_name: bool,
    ) -> Result<Val, String> {
        let Expr::Range(sel, range) = e else {
            return Err("expected a range vector (e.g. x[5m])".into());
        };
        let from = self.start - sel.offset_ms - range + 1;
        let to = self.t(self.steps - 1) - sel.offset_ms;
        let (start, step, steps, offset) = (self.start, self.step, self.steps, sel.offset_ms);
        let range = *range;
        let with_start = cumulative.is_some();
        let series =
            self.select_map_with(sel, from, to, with_start, false, &|labels, mut samples| {
                let counter = cumulative.filter(|_| !is_delta(&labels));
                if samples.vs.iter().any(|&v| is_stale(v)) {
                    let keep: Vec<bool> = samples.vs.iter().map(|&v| !is_stale(v)).collect();
                    let pick = |x: &[i64]| -> Vec<i64> {
                        x.iter()
                            .zip(&keep)
                            .filter(|&(_, &k)| k)
                            .map(|(&t, _)| t)
                            .collect()
                    };
                    samples = Samples {
                        ts: Arc::new(pick(&samples.ts)),
                        start: samples.start.as_deref().map(pick),
                        vs: samples.vs.into_iter().filter(|&v| !is_stale(v)).collect(),
                        hs: None,
                    };
                }
                let (ts, vs) = (&samples.ts[..], &samples.vs[..]);
                let st = samples.start.as_deref().unwrap_or(&[]);
                let mut values = Vec::with_capacity(steps);
                let (mut lo, mut hi) = (0, 0);
                for i in 0..steps {
                    let t = start + step * i as i64 - offset;
                    while hi < ts.len() && ts[hi] <= t {
                        hi += 1;
                    }
                    while lo < hi && ts[lo] <= t - range {
                        lo += 1;
                    }
                    values.push(match counter {
                        _ if lo >= hi => None,
                        Some(c) => c(
                            &ts[lo..hi],
                            &vs[lo..hi],
                            st.get(lo..hi).unwrap_or(&[]),
                            t - range,
                            t,
                        ),
                        None => f(&ts[lo..hi], &vs[lo..hi], t - range, t),
                    });
                }
                values.iter().any(Option::is_some).then_some(Series {
                    labels,
                    values,
                    drop_name: !keep_name,
                })
            })?;
        Ok(Val::Vector(series))
    }

    /// Whether a selector matches a native histogram metric.
    fn selects_histograms(&self, sel: &Selector) -> Result<bool, String> {
        for m in resolve(self.db, &sel.matchers)? {
            if let Some(def) = self.db.table(&m.table).map_err(|e| e.to_string())?
                && def.fields.get(m.field).map(|f| f.column_type) == Some(ColumnType::Histogram)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Evaluates a native histogram expression: a selector of histogram metrics, `rate` or
    /// `increase` of one, or `sum` (with any grouping) of those. `None` if `e` is not one.
    pub fn hist_expr(&self, e: &Expr) -> Result<Option<Vec<HSeries>>, String> {
        Ok(match e {
            Expr::Vector(sel) if self.selects_histograms(sel)? => Some(self.hist_instant(sel)?),
            Expr::Call(name, args) if matches!(name.as_str(), "rate" | "increase" | "irate") => {
                match args.as_slice() {
                    [Expr::Range(sel, range)] if self.selects_histograms(sel)? => {
                        let kind = match name.as_str() {
                            "rate" => RangeKind::Rate,
                            "increase" => RangeKind::Increase,
                            _ => RangeKind::Irate,
                        };
                        let mut v = self.hist_range(sel, *range, kind)?;
                        for s in &mut v {
                            s.labels.retain(|(k, _)| k != "__name__");
                        }
                        Some(v)
                    }
                    _ => None,
                }
            }
            Expr::Agg {
                op: op @ (AggOp::Sum | AggOp::Avg),
                param: None,
                expr,
                grouping,
            } => self
                .hist_expr(expr)?
                .map(|v| hist_sum(v, grouping, self.steps, *op == AggOp::Avg)),
            Expr::Binary {
                op: op @ (BinOp::Mul | BinOp::Div),
                lhs,
                rhs,
                ..
            } => {
                // A histogram times or divided by a scalar; a scalar times a histogram.
                let (h, k) = match self.hist_expr(lhs)? {
                    Some(h) => (h, rhs),
                    None if *op == BinOp::Mul => match self.hist_expr(rhs)? {
                        Some(h) => (h, lhs),
                        None => return Ok(None),
                    },
                    None => return Ok(None),
                };
                let Val::Scalar(k) = self.eval(k)? else {
                    return Ok(None);
                };
                let mut h = h;
                for s in &mut h {
                    s.labels.retain(|(n, _)| n != "__name__");
                    for (i, x) in s.values.iter_mut().enumerate() {
                        if let Some(x) = x {
                            x.mul(if *op == BinOp::Div { 1.0 / k[i] } else { k[i] });
                        }
                    }
                }
                Some(h)
            }
            Expr::Binary {
                op: op @ (BinOp::Add | BinOp::Sub),
                lhs,
                rhs,
                matching,
                ..
            } => match (self.hist_expr(lhs)?, self.hist_expr(rhs)?) {
                (Some(a), Some(b)) => Some(hist_binary(
                    a,
                    b,
                    if *op == BinOp::Sub { -1.0 } else { 1.0 },
                    matching,
                )?),
                _ => None,
            },
            _ => None,
        })
    }

    /// An instant selector of histogram metrics.
    fn hist_instant(&self, sel: &Selector) -> Result<Vec<HSeries>, String> {
        let from = self.start - sel.offset_ms - self.lookback + 1;
        let to = self.t(self.steps - 1) - sel.offset_ms;
        let (start, step, steps, offset, lookback) = (
            self.start,
            self.step,
            self.steps,
            sel.offset_ms,
            self.lookback,
        );
        self.select_map_with(sel, from, to, false, true, &|labels, samples| {
            let hs = samples.hs.as_ref()?;
            let mut values = Vec::with_capacity(steps);
            let mut hi = 0;
            for i in 0..steps {
                let t = start + step * i as i64 - offset;
                while hi < samples.len() && samples.ts[hi] <= t {
                    hi += 1;
                }
                values.push(match hi.checked_sub(1) {
                    Some(k) if samples.ts[k] > t - lookback && !hs[k].is_stale() => {
                        Some(FHist::of(&hs[k]))
                    }
                    _ => None,
                });
            }
            values
                .iter()
                .any(Option::is_some)
                .then_some(HSeries { labels, values })
        })
    }

    /// `rate` or `increase` of a histogram range selector: cumulative series extrapolate as
    /// Prometheus does (a fall in count, or a new OTLP reset time, is a reset); delta series
    /// add their points.
    fn hist_range(
        &self,
        sel: &Selector,
        range: i64,
        kind: RangeKind,
    ) -> Result<Vec<HSeries>, String> {
        let rate = kind != RangeKind::Increase;
        let from = self.start - sel.offset_ms - range + 1;
        let to = self.t(self.steps - 1) - sel.offset_ms;
        let (start, step, steps, offset) = (self.start, self.step, self.steps, sel.offset_ms);
        self.select_map_with(sel, from, to, true, true, &|labels, samples| {
            let all = samples.hs.as_ref()?;
            let keep: Vec<usize> = (0..all.len()).filter(|&i| !all[i].is_stale()).collect();
            let ts: Vec<i64> = keep.iter().map(|&i| samples.ts[i]).collect();
            let hs: Vec<&Histogram> = keep.iter().map(|&i| &all[i]).collect();
            let counts: Vec<f64> = hs.iter().map(|h| h.count as f64).collect();
            let st: Vec<i64> = match &samples.start {
                Some(s) => keep.iter().map(|&i| s[i]).collect(),
                None => Vec::new(),
            };
            let delta = is_delta(&labels);
            let mut values = Vec::with_capacity(steps);
            let (mut lo, mut hi) = (0, 0);
            for i in 0..steps {
                let t = start + step * i as i64 - offset;
                while hi < ts.len() && ts[hi] <= t {
                    hi += 1;
                }
                while lo < hi && ts[lo] <= t - range {
                    lo += 1;
                }
                values.push(if lo >= hi {
                    None
                } else if kind == RangeKind::Irate {
                    // The last two points: a delta point over its gap; otherwise their
                    // difference (the last one alone after a reset), per second.
                    let n = hi - lo;
                    if n < 2 {
                        None
                    } else {
                        let (a, b) = (hi - 2, hi - 1);
                        let dt = (ts[b] - ts[a]) as f64 / 1000.0;
                        let mut x = FHist::of(hs[b]);
                        let reset = is_reset(&counts[a..=b], st.get(a..=b).unwrap_or(&[]), 1);
                        if !delta && !reset {
                            x.add(&FHist::of(hs[a]), -1.0);
                        }
                        (dt > 0.0).then(|| {
                            x.mul(1.0 / dt);
                            x
                        })
                    }
                } else if delta {
                    let mut sum = FHist::empty();
                    for h in &hs[lo..hi] {
                        sum.add(&FHist::of(h), 1.0);
                    }
                    if rate {
                        sum.mul(1000.0 / range as f64);
                    }
                    Some(sum)
                } else if hi - lo < 2 {
                    None
                } else {
                    // Last − first, plus the value before each reset.
                    let mut raw = FHist::of(hs[hi - 1]);
                    raw.add(&FHist::of(hs[lo]), -1.0);
                    let (c, s) = (&counts[lo..hi], st.get(lo..hi).unwrap_or(&[]));
                    for k in 1..c.len() {
                        if is_reset(c, s, k) {
                            raw.add(&FHist::of(hs[lo + k - 1]), 1.0);
                        }
                    }
                    let f = extrapolation(&ts[lo..hi], c[0], raw.count, t - range, t, true, rate);
                    raw.mul(f);
                    Some(raw)
                });
            }
            values
                .iter()
                .any(Option::is_some)
                .then_some(HSeries { labels, values })
        })
    }

    fn scalar_arg(&self, args: &[Expr], i: usize, f: &str) -> Result<Vec<f64>, String> {
        match args.get(i).map(|a| self.eval(a)).transpose()? {
            Some(Val::Scalar(v)) => Ok(v),
            _ => Err(format!("{f}: argument {} must be a scalar", i + 1)),
        }
    }

    fn vector_arg(&self, args: &[Expr], i: usize, f: &str) -> Result<Vec<Series>, String> {
        match args.get(i).map(|a| self.eval(a)).transpose()? {
            Some(Val::Vector(v)) => Ok(v),
            _ => Err(format!("{f}: argument {} must be an instant vector", i + 1)),
        }
    }

    fn call(&self, name: &str, args: &[Expr]) -> Result<Val, String> {
        let n_args = |n: usize| {
            if args.len() == n {
                Ok(())
            } else {
                Err(format!("{name} takes {n} argument(s)"))
            }
        };
        let range_fn = |f: &WindowFn<'_>, keep: bool| {
            n_args(1)?;
            self.over_range(&args[0], f, keep)
        };
        // Counters that also read OTLP delta series: the increase is the sum of the points.
        let counter_fn = |f: &CounterFn<'_>, delta: &WindowFn<'_>| {
            n_args(1)?;
            self.over_counter(&args[0], f, delta)
        };
        match name {
            "rate" => counter_fn(
                &|t, v, s, a, b| extrapolated(t, v, s, a, b, true, true),
                &|_, v, a, b| Some(v.iter().sum::<f64>() / ((b - a) as f64 / 1000.0)),
            ),
            "increase" => counter_fn(
                &|t, v, s, a, b| extrapolated(t, v, s, a, b, true, false),
                &|_, v, _, _| Some(v.iter().sum()),
            ),
            "irate" => counter_fn(
                &|t, v, s, _, _| instant_delta(t, v, s, true),
                &|t, v, _, _| {
                    let n = v.len();
                    let dt = (t[n - 1] - t[n.checked_sub(2)?]) as f64 / 1000.0;
                    (dt > 0.0).then(|| v[n - 1] / dt)
                },
            ),
            "delta" => range_fn(
                &|t, v, a, b| extrapolated(t, v, &[], a, b, false, false),
                false,
            ),
            "idelta" => range_fn(&|t, v, _, _| instant_delta(t, v, &[], false), false),
            "changes" => range_fn(
                &|_, v, _, _| {
                    Some(
                        v.windows(2)
                            .filter(|w| w[0] != w[1] && !(w[0].is_nan() && w[1].is_nan()))
                            .count() as f64,
                    )
                },
                false,
            ),
            "resets" => range_fn(
                &|_, v, _, _| Some(v.windows(2).filter(|w| w[1] < w[0]).count() as f64),
                false,
            ),
            "avg_over_time" => range_fn(&|_, v, _, _| Some(mean(v.iter().copied())), false),
            "sum_over_time" => range_fn(&|_, v, _, _| Some(v.iter().sum()), false),
            "min_over_time" => range_fn(&|_, v, _, _| v.iter().copied().reduce(pmin), false),
            "max_over_time" => range_fn(&|_, v, _, _| v.iter().copied().reduce(pmax), false),
            "count_over_time" => range_fn(&|_, v, _, _| Some(v.len() as f64), false),
            "last_over_time" => range_fn(&|_, v, _, _| v.last().copied(), true),
            "present_over_time" => range_fn(&|_, _, _, _| Some(1.0), false),
            "stddev_over_time" => range_fn(
                &|_, v, _, _| Some(variance(v.iter().copied()).sqrt()),
                false,
            ),
            "stdvar_over_time" => range_fn(&|_, v, _, _| Some(variance(v.iter().copied())), false),
            "quantile_over_time" => {
                n_args(2)?;
                let q = self.scalar_arg(args, 0, name)?;
                // φ varies per step: evaluate per step through the window function.
                let Expr::Range(..) = &args[1] else {
                    return Err("quantile_over_time: argument 2 must be a range vector".into());
                };
                let phi = q.first().copied().unwrap_or(f64::NAN);
                if q.iter().any(|x| x.to_bits() != phi.to_bits()) {
                    return Err("quantile_over_time: φ must be constant".into());
                }
                self.over_range(
                    &args[1],
                    &|_, v, _, _| Some(quantile(phi, v.to_vec())),
                    false,
                )
            }
            "abs" | "ceil" | "floor" | "exp" | "ln" | "log2" | "log10" | "sqrt" | "sgn" => {
                n_args(1)?;
                let f: fn(f64) -> f64 = match name {
                    "abs" => f64::abs,
                    "ceil" => f64::ceil,
                    "floor" => f64::floor,
                    "exp" => f64::exp,
                    "ln" => f64::ln,
                    "log2" => f64::log2,
                    "log10" => f64::log10,
                    "sqrt" => f64::sqrt,
                    _ => |x: f64| {
                        if x > 0.0 {
                            1.0
                        } else if x < 0.0 {
                            -1.0
                        } else {
                            x
                        }
                    },
                };
                Ok(Val::Vector(map_values(
                    self.vector_arg(args, 0, name)?,
                    |x, _| Some(f(x)),
                )))
            }
            "round" => {
                if args.is_empty() || args.len() > 2 {
                    return Err("round takes 1 or 2 arguments".into());
                }
                let to = if args.len() == 2 {
                    self.scalar_arg(args, 1, name)?
                } else {
                    vec![1.0; self.steps]
                };
                Ok(Val::Vector(map_values(
                    self.vector_arg(args, 0, name)?,
                    |x, i| {
                        let t = 1.0 / to[i];
                        Some((x * t + 0.5).floor() / t)
                    },
                )))
            }
            "clamp" => {
                n_args(3)?;
                let (lo, hi) = (
                    self.scalar_arg(args, 1, name)?,
                    self.scalar_arg(args, 2, name)?,
                );
                Ok(Val::Vector(map_values(
                    self.vector_arg(args, 0, name)?,
                    |x, i| (lo[i] <= hi[i]).then(|| x.max(lo[i]).min(hi[i])),
                )))
            }
            "clamp_min" | "clamp_max" => {
                n_args(2)?;
                let b = self.scalar_arg(args, 1, name)?;
                let min = name == "clamp_min";
                Ok(Val::Vector(map_values(
                    self.vector_arg(args, 0, name)?,
                    |x, i| Some(if min { x.max(b[i]) } else { x.min(b[i]) }),
                )))
            }
            "scalar" => {
                n_args(1)?;
                let v = self.vector_arg(args, 0, name)?;
                Ok(Val::Scalar(
                    (0..self.steps)
                        .map(|i| {
                            let mut it = v.iter().filter_map(|s| s.values[i]);
                            match (it.next(), it.next()) {
                                (Some(x), None) => x,
                                _ => f64::NAN,
                            }
                        })
                        .collect(),
                ))
            }
            "vector" => {
                n_args(1)?;
                let s = self.scalar_arg(args, 0, name)?;
                Ok(Val::Vector(vec![Series {
                    labels: Vec::new(),
                    values: s.into_iter().map(Some).collect(),
                    drop_name: false,
                }]))
            }
            "time" => {
                n_args(0)?;
                Ok(Val::Scalar(
                    (0..self.steps).map(|i| self.t(i) as f64 / 1000.0).collect(),
                ))
            }
            "sort" | "sort_desc" => {
                n_args(1)?;
                let mut v = self.vector_arg(args, 0, name)?;
                let key = |s: &Series| s.values.first().copied().flatten().unwrap_or(f64::NAN);
                v.sort_by(|a, b| key(a).total_cmp(&key(b)));
                if name == "sort_desc" {
                    v.reverse();
                }
                Ok(Val::Vector(v))
            }
            "absent" => {
                n_args(1)?;
                let v = self.vector_arg(args, 0, name)?;
                let labels: Labels = match &args[0] {
                    Expr::Vector(sel) => {
                        let mut l: Labels = sel
                            .matchers
                            .iter()
                            .filter(|m| m.op == MatchOp::Eq && m.label != "__name__")
                            .map(|m| (m.label.clone(), m.value.clone()))
                            .collect();
                        l.sort();
                        l.dedup_by(|a, b| a.0 == b.0);
                        l
                    }
                    _ => Vec::new(),
                };
                let values: Vec<Option<f64>> = (0..self.steps)
                    .map(|i| (!v.iter().any(|s| s.values[i].is_some())).then_some(1.0))
                    .collect();
                Ok(Val::Vector(if values.iter().any(Option::is_some) {
                    vec![Series {
                        labels,
                        values,
                        drop_name: false,
                    }]
                } else {
                    Vec::new()
                }))
            }
            "histogram_quantile" => {
                n_args(2)?;
                let q = self.scalar_arg(args, 0, name)?;
                // Classic (`le`) buckets and native histograms, side by side.
                let v = self.vector_arg(args, 1, name)?;
                let mut out = histogram_quantile(&q, v, self.steps);
                if let Some(h) = self.hist_expr(&args[1])? {
                    out.extend(hist_map(h, |x, i| x.quantile(q[i])));
                }
                Ok(Val::Vector(out))
            }
            "histogram_count" | "histogram_sum" | "histogram_avg" | "histogram_stddev"
            | "histogram_stdvar" => {
                n_args(1)?;
                let f = |x: &FHist, _: usize| match name {
                    "histogram_count" => x.count,
                    "histogram_sum" => x.sum,
                    "histogram_avg" => x.sum / x.count,
                    "histogram_stddev" => x.stdvar().sqrt(),
                    _ => x.stdvar(),
                };
                Ok(Val::Vector(
                    self.hist_expr(&args[0])?
                        .map(|h| hist_map(h, f))
                        .unwrap_or_default(),
                ))
            }
            "histogram_fraction" => {
                n_args(3)?;
                let lo = self.scalar_arg(args, 0, name)?;
                let hi = self.scalar_arg(args, 1, name)?;
                Ok(Val::Vector(
                    self.hist_expr(&args[2])?
                        .map(|h| hist_map(h, |x, i| x.fraction(lo[i], hi[i])))
                        .unwrap_or_default(),
                ))
            }
            _ => Err(format!("unknown or unsupported function {name}")),
        }
    }

    fn aggregate(
        &self,
        op: AggOp,
        param: Option<&Expr>,
        expr: &Expr,
        grouping: &Grouping,
    ) -> Result<Val, String> {
        let Val::Vector(input) = self.eval(expr)? else {
            return Err("aggregations take an instant vector".into());
        };
        let param = match param {
            Some(p) => match self.eval(p)? {
                Val::Scalar(v) => Some(v),
                _ => return Err("the aggregation parameter must be a scalar".into()),
            },
            None => None,
        };
        let group_of = |l: &Labels| group_key(l, grouping);
        let mut groups: BTreeMap<Labels, Vec<usize>> = BTreeMap::new();
        for (i, s) in input.iter().enumerate() {
            groups.entry(group_of(&s.labels)).or_default().push(i);
        }
        if matches!(op, AggOp::Topk | AggOp::Bottomk) {
            let k = param.ok_or("topk/bottomk need k")?;
            let mut out: Vec<Series> = input
                .iter()
                .map(|s| Series {
                    labels: s.labels.clone(),
                    values: vec![None; self.steps],
                    drop_name: s.drop_name,
                })
                .collect();
            for members in groups.values() {
                for step in 0..self.steps {
                    let kk = k[step];
                    if kk.is_nan() || kk < 1.0 {
                        continue;
                    }
                    let mut vals: Vec<(f64, usize)> = members
                        .iter()
                        .filter_map(|&i| input[i].values[step].map(|v| (v, i)))
                        .collect();
                    // NaN sorts last either way.
                    vals.sort_by(|a, b| {
                        let o = if op == AggOp::Topk {
                            b.0.total_cmp(&a.0)
                        } else {
                            a.0.total_cmp(&b.0)
                        };
                        match (a.0.is_nan(), b.0.is_nan()) {
                            (true, false) => std::cmp::Ordering::Greater,
                            (false, true) => std::cmp::Ordering::Less,
                            _ => o,
                        }
                    });
                    for &(v, i) in vals.iter().take(kk.min(1e9) as usize) {
                        out[i].values[step] = Some(v);
                    }
                }
            }
            out.retain(|s| s.values.iter().any(Option::is_some));
            return Ok(Val::Vector(out));
        }
        let mut out = Vec::new();
        for (labels, members) in groups {
            let mut values = Vec::with_capacity(self.steps);
            for step in 0..self.steps {
                // The step's values, as an iterator: no allocation per group and step.
                let xs = || members.iter().filter_map(|&i| input[i].values[step]);
                if xs().next().is_none() {
                    values.push(None);
                    continue;
                }
                values.push(Some(match op {
                    AggOp::Sum => xs().sum(),
                    AggOp::Avg => mean(xs()),
                    AggOp::Min => xs().reduce(pmin).unwrap_or(f64::NAN),
                    AggOp::Max => xs().reduce(pmax).unwrap_or(f64::NAN),
                    AggOp::Count => xs().count() as f64,
                    AggOp::Group => 1.0,
                    AggOp::Stddev => variance(xs()).sqrt(),
                    AggOp::Stdvar => variance(xs()),
                    AggOp::Quantile => {
                        quantile(param.as_ref().map_or(f64::NAN, |p| p[step]), xs().collect())
                    }
                    AggOp::Topk | AggOp::Bottomk => unreachable!("handled above"),
                }));
            }
            if values.iter().any(Option::is_some) {
                out.push(Series {
                    labels,
                    values,
                    drop_name: false,
                });
            }
        }
        Ok(Val::Vector(out))
    }

    fn binary(
        &self,
        op: BinOp,
        l: Val,
        r: Val,
        return_bool: bool,
        m: &Matching,
    ) -> Result<Val, String> {
        match (l, r) {
            (Val::Scalar(a), Val::Scalar(b)) => {
                if op.is_comparison() && !return_bool {
                    return Err("comparisons between scalars need the bool modifier".into());
                }
                if op.is_set() {
                    return Err("set operators need vectors".into());
                }
                Ok(Val::Scalar(
                    a.iter()
                        .zip(&b)
                        .map(|(&x, &y)| arith(op, x, y).unwrap_or(f64::NAN))
                        .collect(),
                ))
            }
            (Val::Vector(v), Val::Scalar(s)) | (Val::Scalar(s), Val::Vector(v)) if op.is_set() => {
                let _ = (v, s);
                Err("set operators need vectors on both sides".into())
            }
            (Val::Vector(v), Val::Scalar(s)) => {
                Ok(Val::Vector(vector_scalar(op, v, &s, return_bool, false)))
            }
            (Val::Scalar(s), Val::Vector(v)) => {
                Ok(Val::Vector(vector_scalar(op, v, &s, return_bool, true)))
            }
            (Val::Vector(a), Val::Vector(b)) => {
                if op.is_set() {
                    Ok(Val::Vector(set_op(op, a, b, m, self.steps)))
                } else {
                    vector_vector(op, a, b, return_bool, m, self.steps).map(Val::Vector)
                }
            }
            _ => Err("operands must be numbers or vectors".into()),
        }
    }
}

/// A metric: a numeric field of a table, under its PromQL name, with the label a wide OTLP
/// row adds (`le` for a histogram bucket, `quantile` for a summary quantile).
#[derive(Debug, Clone, PartialEq)]
pub struct MetricRef {
    /// PromQL name.
    pub name: String,
    /// Table.
    pub table: String,
    /// Field index.
    pub field: usize,
    /// Extra label.
    pub label: Option<(&'static str, String)>,
}

/// The metrics a selector's `__name__` matchers select.
fn resolve(db: &Db, matchers: &[Matcher]) -> Result<Vec<MetricRef>, String> {
    let names: Vec<&Matcher> = matchers.iter().filter(|m| m.label == "__name__").collect();
    // A plain name: look it up directly.
    if let Some(m) = names.iter().find(|m| m.op == MatchOp::Eq) {
        let hits = resolve_name(db, &m.value)?;
        return Ok(
            if hits
                .iter()
                .all(|h| names.iter().all(|m| m.matches(&h.name)))
            {
                hits
            } else {
                Vec::new()
            },
        );
    }
    Ok(metric_names(db)?
        .into_iter()
        .filter(|h| names.iter().all(|m| m.matches(&h.name)))
        .collect())
}

/// A column's non-null values as samples (integers and booleans as floats). Float values move
/// over without a copy, and the times are shared when the column has no nulls.
fn samples_of(ts: &Arc<Vec<i64>>, col: Array) -> Samples {
    let vs: Vec<f64> = match col.values {
        Values::F64(v) => v,
        Values::I64(v) => v.into_iter().map(|x| x as f64).collect(),
        Values::Bool(v) => v.into_iter().map(|b| f64::from(u8::from(b))).collect(),
        Values::Str(_) | Values::Histogram(_) => Vec::new(),
    };
    match col.validity {
        _ if vs.is_empty() => Samples {
            ts: Arc::new(Vec::new()),
            vs,
            start: None,
            hs: None,
        },
        None => Samples {
            ts: Arc::clone(ts),
            vs,
            start: None,
            hs: None,
        },
        Some(valid) => {
            let (t, v) = ts
                .iter()
                .zip(vs)
                .zip(valid)
                .filter(|&(_, k)| k)
                .map(|((&t, v), _)| (t, v))
                .unzip();
            Samples {
                ts: Arc::new(t),
                vs: v,
                start: None,
                hs: None,
            }
        }
    }
}

/// A histogram column's non-null values as samples: `hs` holds the histograms, `vs` their
/// counts (the stale marker for a stale one). Other columns give no samples.
fn hist_samples_of(ts: &Arc<Vec<i64>>, col: Array) -> Samples {
    let Values::Histogram(v) = col.values else {
        return Samples {
            ts: Arc::new(Vec::new()),
            vs: Vec::new(),
            start: None,
            hs: None,
        };
    };
    let (t, hs): (Vec<i64>, Vec<Histogram>) = match &col.validity {
        None => (ts.to_vec(), v),
        Some(valid) => ts
            .iter()
            .zip(v)
            .zip(valid)
            .filter(|&(_, &k)| k)
            .map(|((&t, h), _)| (t, h))
            .unzip(),
    };
    let vs = hs
        .iter()
        .map(|h| {
            if h.is_stale() {
                f64::from_bits(STALE_NAN)
            } else {
                h.count as f64
            }
        })
        .collect();
    Samples {
        ts: Arc::new(t),
        vs,
        start: None,
        hs: Some(hs),
    }
}

/// A `start_time` column's values at the rows where `valid` (all rows if `None`) has a value;
/// 0 where it has none.
fn starts_of(col: &Array, valid: Option<&[bool]>) -> Vec<i64> {
    let Values::I64(v) = &col.values else {
        return Vec::new();
    };
    let has = |i: usize| col.validity.as_ref().is_none_or(|m| m[i]);
    (0..v.len())
        .filter(|&i| valid.is_none_or(|m| m[i]))
        .map(|i| if has(i) { v[i] } else { 0 })
        .collect()
}

/// Values a thread should have to itself, at least (as in the query engine).
const VALUES_PER_THREAD: usize = 64 * 1024;

/// Database units to milliseconds (floor), without 128-bit division for the usual precisions.
fn units_to_ms(u: i64, per_second: i64) -> i64 {
    if per_second % 1000 == 0 {
        u.div_euclid(per_second / 1000)
    } else if 1000 % per_second == 0
        && let Some(ms) = u.checked_mul(1000 / per_second)
    {
        ms
    } else {
        (i128::from(u) * 1000).div_euclid(i128::from(per_second)) as i64
    }
}

/// Maps `f` over `items` on up to the machine's parallelism, keeping their order. `weight` is
/// an item's work in values: inputs too small to repay starting threads stay on this thread.
/// Threads take small chunks in turn, so a slower core (or a busy hyperthread) takes fewer.
pub(super) fn par_map<T: Send, U: Send>(
    items: Vec<T>,
    weight: impl Fn(&T) -> usize,
    f: impl Fn(T) -> U + Sync,
) -> Vec<U> {
    static THREADS: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    let n = *THREADS.get_or_init(|| std::thread::available_parallelism().map_or(1, usize::from));
    let work: usize = items.iter().map(weight).sum();
    let threads = n.min(items.len()).min(work / VALUES_PER_THREAD).max(1);
    if threads == 1 {
        return items.into_iter().map(f).collect();
    }
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::sync::{Mutex, PoisonError};
    let chunk = items.len().div_ceil(threads * 8);
    let mut chunks = Vec::new();
    let mut it = items.into_iter();
    loop {
        let c: Vec<T> = it.by_ref().take(chunk).collect();
        if c.is_empty() {
            break;
        }
        chunks.push(Mutex::new(c));
    }
    let next = AtomicUsize::new(0);
    let (f, chunks, next) = (&f, &chunks, &next);
    // Copy (it holds only shared references): one per thread, the calling thread included.
    let work = move || {
        let mut got = Vec::new();
        loop {
            let i = next.fetch_add(1, Relaxed);
            let Some(slot) = chunks.get(i) else { break };
            let c = std::mem::take(&mut *slot.lock().unwrap_or_else(PoisonError::into_inner));
            got.push((i, c.into_iter().map(f).collect::<Vec<U>>()));
        }
        got
    };
    let mut done = std::thread::scope(|sc| {
        let handles: Vec<_> = (1..threads).map(|_| sc.spawn(work)).collect();
        let mut done = work();
        for h in handles {
            match h.join() {
                Ok(g) => done.extend(g),
                Err(p) => std::panic::resume_unwind(p),
            }
        }
        done
    });
    done.sort_unstable_by_key(|(i, _)| *i);
    done.into_iter().flat_map(|(_, v)| v).collect()
}

fn numeric(t: ColumnType) -> bool {
    t != ColumnType::Str
}

/// `x` if it is a bound as OTLP rows store them (`0.25`, `+Inf`).
fn bound(x: &str) -> Option<&str> {
    (x == "+Inf" || x.parse::<f64>().is_ok_and(f64::is_finite)).then_some(x)
}

/// A table's metrics: `value` under the table's name; `le_<b>` (OTLP histogram buckets) as
/// `<table>_bucket{le="<b>"}`; `quantile_<q>` (OTLP summaries) as `<table>{quantile="<q>"}`;
/// `start_time` (OTLP's reset time) not at all; any other field as `<table>_<field>`.
fn metrics_of(t: &tritan::TableDef) -> Vec<MetricRef> {
    let mut out = Vec::new();
    for (i, f) in t.fields.iter().enumerate() {
        if !numeric(f.column_type) || f.name == "start_time" {
            continue;
        }
        let (name, label) = if f.name == "value" {
            (t.name.clone(), None)
        } else if let Some(b) = f.name.strip_prefix("le_").and_then(bound) {
            (format!("{}_bucket", t.name), Some(("le", b.to_owned())))
        } else if let Some(q) = f.name.strip_prefix("quantile_").and_then(bound) {
            (t.name.clone(), Some(("quantile", q.to_owned())))
        } else {
            (format!("{}_{}", t.name, f.name), None)
        };
        out.push(MetricRef {
            name,
            table: t.name.clone(),
            field: i,
            label,
        });
    }
    out
}

/// Every metric.
pub fn metric_names(db: &Db) -> Result<Vec<MetricRef>, String> {
    let mut out = Vec::new();
    for t in db.tables().map_err(|e| e.to_string())? {
        out.extend(metrics_of(&t));
    }
    Ok(out)
}

/// The metrics named `name`: from the table `name`, else from the longest table name that is
/// a prefix of it at an underscore.
fn resolve_name(db: &Db, name: &str) -> Result<Vec<MetricRef>, String> {
    let prefixes = name.match_indices('_').rev().map(|(pos, _)| &name[..pos]);
    for table in std::iter::once(name).chain(prefixes) {
        if let Some(def) = db.table(table).map_err(|e| e.to_string())? {
            let hits: Vec<MetricRef> = metrics_of(&def)
                .into_iter()
                .filter(|m| m.name == name)
                .collect();
            if !hits.is_empty() {
                return Ok(hits);
            }
        }
    }
    Ok(Vec::new())
}

/// Ends evaluation: drops the metric names marked for removal; series whose labels then
/// coincide merge, unless both have a value at one step (Prometheus: "vector cannot contain
/// metrics with the same labelset").
pub fn finish(v: Vec<Series>) -> Result<Vec<Series>, String> {
    let mut out: BTreeMap<Labels, Vec<Option<f64>>> = BTreeMap::new();
    for mut s in v {
        if s.drop_name {
            s.labels.retain(|(k, _)| k != "__name__");
        }
        match out.get_mut(&s.labels) {
            None => {
                out.insert(s.labels, s.values);
            }
            Some(acc) => {
                for (a, x) in acc.iter_mut().zip(s.values) {
                    if x.is_some() {
                        if a.is_some() {
                            return Err(
                                "vector cannot contain metrics with the same labelset".into()
                            );
                        }
                        *a = x;
                    }
                }
            }
        }
    }
    Ok(out
        .into_iter()
        .map(|(labels, values)| Series {
            labels,
            values,
            drop_name: false,
        })
        .collect())
}

fn map_values(v: Vec<Series>, f: impl Fn(f64, usize) -> Option<f64>) -> Vec<Series> {
    v.into_iter()
        .filter_map(|mut s| {
            s.drop_name = true;
            for (i, x) in s.values.iter_mut().enumerate() {
                *x = x.and_then(|v| f(v, i));
            }
            s.values.iter().any(Option::is_some).then_some(s)
        })
        .collect()
}

fn pmin(a: f64, b: f64) -> f64 {
    if a.is_nan() || b < a { b } else { a }
}

fn pmax(a: f64, b: f64) -> f64 {
    if a.is_nan() || b > a { b } else { a }
}

/// The mean, as in Prometheus 3: a compensated (Kahan–Neumaier) sum over the count, or an
/// incremental mean should the sum overflow.
fn mean(xs: impl Iterator<Item = f64> + Clone) -> f64 {
    let (mut n, mut sum, mut c) = (0.0, 0.0, 0.0);
    for x in xs.clone() {
        n += 1.0;
        let t = sum + x;
        c += if f64::abs(sum) >= f64::abs(x) {
            (sum - t) + x
        } else {
            (x - t) + sum
        };
        sum = t;
    }
    if n == 0.0 {
        return f64::NAN;
    }
    if !sum.is_infinite() {
        return (sum + c) / n;
    }
    let (mut n, mut m) = (0.0, 0.0);
    for x in xs {
        n += 1.0;
        m += (x - m) / n; // incremental: no overflow for large values
    }
    m
}

fn variance(xs: impl Iterator<Item = f64>) -> f64 {
    let (mut n, mut m, mut m2) = (0.0, 0.0, 0.0);
    for x in xs {
        n += 1.0;
        let d = x - m;
        m += d / n;
        m2 += d * (x - m);
    }
    if n == 0.0 { f64::NAN } else { m2 / n }
}

/// Prometheus' quantile: linear interpolation between closest ranks.
fn quantile(q: f64, mut xs: Vec<f64>) -> f64 {
    if xs.is_empty() || q.is_nan() {
        return f64::NAN;
    }
    if q < 0.0 {
        return f64::NEG_INFINITY;
    }
    if q > 1.0 {
        return f64::INFINITY;
    }
    xs.sort_by(f64::total_cmp);
    let n = xs.len() as f64;
    let rank = q * (n - 1.0);
    let lo = rank.floor().max(0.0) as usize;
    let hi = (lo + 1).min(xs.len() - 1);
    let w = rank - rank.floor();
    xs[lo] * (1.0 - w) + xs[hi] * w
}

/// Prometheus' extrapolatedRate (rate, increase, delta) over `(range_start, range_end]`.
/// For counters, a value below the one before is a reset; so is a change of OTLP reset time
/// (`starts`, empty if unknown, 0 where unknown), even when the value rose.
fn extrapolated(
    ts: &[i64],
    vs: &[f64],
    starts: &[i64],
    range_start: i64,
    range_end: i64,
    counter: bool,
    rate: bool,
) -> Option<f64> {
    let n = vs.len();
    if n < 2 {
        return None;
    }
    let mut result = vs[n - 1] - vs[0];
    if counter {
        for i in 1..n {
            if is_reset(vs, starts, i) {
                result += vs[i - 1];
            }
        }
    }
    Some(result * extrapolation(ts, vs[0], result, range_start, range_end, counter, rate))
}

/// Prometheus' extrapolation factor for a window's raw change `result` (first value `first_v`):
/// the sampled interval stretched towards the window's ends, per second for a rate.
fn extrapolation(
    ts: &[i64],
    first_v: f64,
    result: f64,
    range_start: i64,
    range_end: i64,
    counter: bool,
    rate: bool,
) -> f64 {
    let n = ts.len();
    let (first, last) = ((ts[0], first_v), (ts[n - 1], 0.0));
    let secs = |ms: i64| ms as f64 / 1000.0;
    let mut to_start = secs(first.0 - range_start);
    let to_end = secs(range_end - last.0);
    let sampled = secs(last.0 - first.0);
    let avg = sampled / (n - 1) as f64;
    if counter && result > 0.0 && first.1 >= 0.0 {
        let to_zero = sampled * (first.1 / result);
        if to_zero < to_start {
            to_start = to_zero;
        }
    }
    let threshold = avg * 1.1;
    let mut interval = sampled;
    interval += if to_start < threshold {
        to_start
    } else {
        avg / 2.0
    };
    interval += if to_end < threshold {
        to_end
    } else {
        avg / 2.0
    };
    let mut factor = interval / sampled;
    if rate {
        factor /= secs(range_end - range_start);
    }
    factor
}

/// Whether a counter reset between samples `i - 1` and `i`: its value fell, or its OTLP reset
/// time changed (both known).
fn is_reset(vs: &[f64], starts: &[i64], i: usize) -> bool {
    vs[i] < vs[i - 1]
        || matches!(
            (starts.get(i - 1), starts.get(i)),
            (Some(&a), Some(&b)) if a != 0 && b != 0 && a != b
        )
}

/// True for an OTLP delta series.
fn is_delta(labels: &Labels) -> bool {
    labels
        .iter()
        .any(|(k, v)| k == crate::otlp::TEMPORALITY_TAG && v == "delta")
}

/// A native histogram series: labels and a histogram per step.
#[derive(Debug, Clone)]
pub struct HSeries {
    /// Labels.
    pub labels: Labels,
    /// Histogram per step.
    pub values: Vec<Option<FHist>>,
}

/// The labels an aggregation groups by.
fn group_key(l: &Labels, grouping: &Grouping) -> Labels {
    match grouping {
        Grouping::None => Vec::new(),
        Grouping::By(keys) => l
            .iter()
            .filter(|(k, _)| keys.contains(k))
            .cloned()
            .collect(),
        Grouping::Without(keys) => l
            .iter()
            .filter(|(k, _)| k != "__name__" && !keys.contains(k))
            .cloned()
            .collect(),
    }
}

/// Which range function of histograms.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RangeKind {
    Rate,
    Increase,
    Irate,
}

/// `sum` (or with `avg`, the mean) of histogram series by group, step by step.
fn hist_sum(v: Vec<HSeries>, grouping: &Grouping, steps: usize, avg: bool) -> Vec<HSeries> {
    let mut groups: BTreeMap<Labels, Vec<(Option<FHist>, u32)>> = BTreeMap::new();
    for s in v {
        let acc = groups
            .entry(group_key(&s.labels, grouping))
            .or_insert_with(|| vec![(None, 0); steps]);
        for ((a, n), x) in acc.iter_mut().zip(s.values) {
            if let Some(x) = x {
                *n += 1;
                match a {
                    Some(a) => a.add(&x, 1.0),
                    None => *a = Some(x),
                }
            }
        }
    }
    groups
        .into_iter()
        .map(|(labels, values)| HSeries {
            labels,
            values: values
                .into_iter()
                .map(|(x, n)| {
                    x.map(|mut x| {
                        if avg {
                            x.mul(1.0 / f64::from(n));
                        }
                        x
                    })
                })
                .collect(),
        })
        .collect()
}

/// `a + sign · b`, series matched one to one on their labels (`on`/`ignoring` applied); the
/// metric name is dropped. Steps where either side has no histogram have none.
fn hist_binary(
    a: Vec<HSeries>,
    b: Vec<HSeries>,
    sign: f64,
    m: &Matching,
) -> Result<Vec<HSeries>, String> {
    if m.group.is_some() {
        return Err("group_left/group_right are not supported between histograms".into());
    }
    let mut right: BTreeMap<Labels, HSeries> = BTreeMap::new();
    for s in b {
        if right.insert(signature(&s.labels, m), s).is_some() {
            return Err("many-to-many matching between histograms".into());
        }
    }
    let mut out = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for s in a {
        let key = signature(&s.labels, m);
        let Some(r) = right.get(&key) else { continue };
        if !seen.insert(key.clone()) {
            return Err("many-to-one matching between histograms needs group_left".into());
        }
        let labels = match &m.on {
            Some((true, _)) => key,
            _ => s
                .labels
                .into_iter()
                .filter(|(k, _)| k != "__name__")
                .collect(),
        };
        let values = s
            .values
            .into_iter()
            .zip(&r.values)
            .map(|(x, y)| match (x, y) {
                (Some(mut x), Some(y)) => {
                    x.add(y, sign);
                    Some(x)
                }
                _ => None,
            })
            .collect();
        out.push(HSeries { labels, values });
    }
    Ok(out)
}

/// A float per step from each histogram series; the metric name is dropped.
fn hist_map(v: Vec<HSeries>, f: impl Fn(&FHist, usize) -> f64) -> Vec<Series> {
    v.into_iter()
        .map(|s| Series {
            labels: s.labels,
            values: s
                .values
                .iter()
                .enumerate()
                .map(|(i, x)| x.as_ref().map(|x| f(x, i)))
                .collect(),
            drop_name: true,
        })
        .collect()
}

/// irate / idelta from the last two samples.
fn instant_delta(ts: &[i64], vs: &[f64], starts: &[i64], rate: bool) -> Option<f64> {
    let n = vs.len();
    if n < 2 {
        return None;
    }
    let (a, b) = ((ts[n - 2], vs[n - 2]), (ts[n - 1], vs[n - 1]));
    if !rate {
        return Some(b.1 - a.1);
    }
    let d = if is_reset(vs, starts, n - 1) {
        b.1
    } else {
        b.1 - a.1
    };
    let dt = (b.0 - a.0) as f64 / 1000.0;
    (dt > 0.0).then(|| d / dt)
}

/// `a op b`; `None` for a false comparison.
fn arith(op: BinOp, a: f64, b: f64) -> Option<f64> {
    Some(match op {
        BinOp::Add => a + b,
        BinOp::Sub => a - b,
        BinOp::Mul => a * b,
        BinOp::Div => a / b,
        BinOp::Mod => a % b,
        BinOp::Pow => a.powf(b),
        BinOp::Eq => return (a == b).then_some(1.0),
        BinOp::Ne => return (a != b).then_some(1.0),
        BinOp::Gt => return (a > b).then_some(1.0),
        BinOp::Lt => return (a < b).then_some(1.0),
        BinOp::Ge => return (a >= b).then_some(1.0),
        BinOp::Le => return (a <= b).then_some(1.0),
        BinOp::And | BinOp::Or | BinOp::Unless => return None,
    })
}

/// A binary operation's result for one pair: `None` = dropped.
fn combine(op: BinOp, l: f64, r: f64, return_bool: bool) -> Option<f64> {
    if op.is_comparison() {
        let hit = arith(op, l, r).is_some();
        if return_bool {
            Some(f64::from(u8::from(hit)))
        } else {
            hit.then_some(l)
        }
    } else {
        arith(op, l, r)
    }
}

fn vector_scalar(
    op: BinOp,
    v: Vec<Series>,
    s: &[f64],
    return_bool: bool,
    scalar_left: bool,
) -> Vec<Series> {
    v.into_iter()
        .filter_map(|mut ser| {
            if !op.is_comparison() || return_bool {
                ser.drop_name = true;
            }
            for (i, x) in ser.values.iter_mut().enumerate() {
                *x = x.and_then(|v| {
                    let (l, r) = if scalar_left { (s[i], v) } else { (v, s[i]) };
                    // A filtering comparison keeps the vector's value.
                    if op.is_comparison() && !return_bool {
                        arith(op, l, r).map(|_| v)
                    } else {
                        combine(op, l, r, return_bool)
                    }
                });
            }
            ser.values.iter().any(Option::is_some).then_some(ser)
        })
        .collect()
}

/// The labels vector matching compares.
fn signature(l: &Labels, m: &Matching) -> Labels {
    match &m.on {
        Some((true, keys)) => l
            .iter()
            .filter(|(k, _)| keys.contains(k))
            .cloned()
            .collect(),
        Some((false, keys)) => l
            .iter()
            .filter(|(k, _)| k != "__name__" && !keys.contains(k))
            .cloned()
            .collect(),
        None => l.iter().filter(|(k, _)| k != "__name__").cloned().collect(),
    }
}

fn set_op(op: BinOp, a: Vec<Series>, b: Vec<Series>, m: &Matching, steps: usize) -> Vec<Series> {
    let sb: Vec<Labels> = b.iter().map(|s| signature(&s.labels, m)).collect();
    let sa: Vec<Labels> = a.iter().map(|s| signature(&s.labels, m)).collect();
    let present = |sigs: &[Labels], v: &[Series], sig: &Labels, step: usize| {
        sigs.iter()
            .zip(v)
            .any(|(s, ser)| s == sig && ser.values[step].is_some())
    };
    let mut out = Vec::new();
    for (i, s) in a.iter().enumerate() {
        let mut values = s.values.clone();
        for (step, x) in values.iter_mut().enumerate() {
            let hit = present(&sb, &b, &sa[i], step);
            let keep = match op {
                BinOp::And => hit,
                BinOp::Unless => !hit,
                _ => true,
            };
            if !keep {
                *x = None;
            }
        }
        if values.iter().any(Option::is_some) {
            out.push(Series {
                labels: s.labels.clone(),
                values,
                drop_name: s.drop_name,
            });
        }
    }
    if op == BinOp::Or {
        for (j, s) in b.iter().enumerate() {
            let values: Vec<Option<f64>> = (0..steps)
                .map(|step| {
                    if present(&sa, &a, &sb[j], step) {
                        None
                    } else {
                        s.values[step]
                    }
                })
                .collect();
            if values.iter().any(Option::is_some) {
                out.push(Series {
                    labels: s.labels.clone(),
                    values,
                    drop_name: s.drop_name,
                });
            }
        }
    }
    out
}

fn vector_vector(
    op: BinOp,
    a: Vec<Series>,
    b: Vec<Series>,
    return_bool: bool,
    m: &Matching,
    steps: usize,
) -> Result<Vec<Series>, String> {
    // The "many" side and the "one" side; `swap` when group_right.
    let (many, one, swap) = match &m.group {
        Some((false, _)) => (b, a, true),
        _ => (a, b, false),
    };
    let sig_one: Vec<Labels> = one.iter().map(|s| signature(&s.labels, m)).collect();
    let sig_many: Vec<Labels> = many.iter().map(|s| signature(&s.labels, m)).collect();
    let mut out: BTreeMap<(Labels, bool), Vec<Option<f64>>> = BTreeMap::new();
    for step in 0..steps {
        // Signature -> the one-side series with a value now.
        let mut idx: BTreeMap<&Labels, usize> = BTreeMap::new();
        for (j, s) in one.iter().enumerate() {
            if s.values[step].is_some() && idx.insert(&sig_one[j], j).is_some() {
                return Err(format!(
                    "many-to-many matching not allowed: several series on the {} side match {:?}",
                    if swap { "left" } else { "right" },
                    sig_one[j]
                ));
            }
        }
        let mut seen: BTreeMap<&Labels, usize> = BTreeMap::new();
        for (i, s) in many.iter().enumerate() {
            let Some(x) = s.values[step] else { continue };
            let Some(&j) = idx.get(&sig_many[i]) else {
                continue;
            };
            if m.group.is_none() {
                let n = seen.entry(&sig_many[i]).or_insert(0);
                *n += 1;
                if *n > 1 {
                    return Err("found duplicate series for the match group; use group_left/group_right for many-to-one matching".into());
                }
            }
            let y = one[j].values[step].unwrap_or(f64::NAN);
            let (l, r) = if swap { (y, x) } else { (x, y) };
            let Some(v) = combine(op, l, r, return_bool) else {
                continue;
            };
            // A filtering comparison keeps the left side's value.
            let v = if op.is_comparison() && !return_bool {
                l
            } else {
                v
            };
            let mut labels = s.labels.clone();
            let drop = s.drop_name || !op.is_comparison() || return_bool;
            match &m.group {
                None => match &m.on {
                    Some((true, keys)) => labels.retain(|(k, _)| keys.contains(k)),
                    Some((false, keys)) => labels.retain(|(k, _)| !keys.contains(k)),
                    None => {}
                },
                Some((_, extra)) => {
                    for k in extra {
                        labels.retain(|(n, _)| n != k);
                        if let Some(p) = one[j].labels.iter().find(|(n, _)| n == k) {
                            labels.push(p.clone());
                        }
                    }
                    labels.sort();
                }
            }
            out.entry((labels, drop))
                .or_insert_with(|| vec![None; steps])[step] = Some(v);
        }
    }
    Ok(out
        .into_iter()
        .map(|((labels, drop_name), values)| Series {
            labels,
            values,
            drop_name,
        })
        .collect())
}

/// Classic-histogram quantiles from `_bucket` series with `le` labels.
fn histogram_quantile(q: &[f64], v: Vec<Series>, steps: usize) -> Vec<Series> {
    let mut groups: BTreeMap<Labels, Vec<(f64, usize)>> = BTreeMap::new();
    for (i, s) in v.iter().enumerate() {
        let Some(le) = s.labels.iter().find(|(k, _)| k == "le").and_then(|(_, v)| {
            if v == "+Inf" || v == "Inf" {
                Some(f64::INFINITY)
            } else {
                v.parse::<f64>().ok()
            }
        }) else {
            continue;
        };
        let key: Labels = s
            .labels
            .iter()
            .filter(|(k, _)| k != "le" && k != "__name__")
            .cloned()
            .collect();
        groups.entry(key).or_default().push((le, i));
    }
    let mut out = Vec::new();
    for (labels, mut buckets) in groups {
        buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
        let values: Vec<Option<f64>> = (0..steps)
            .map(|step| {
                let bs: Vec<(f64, f64)> = buckets
                    .iter()
                    .filter_map(|&(le, i)| v[i].values[step].map(|c| (le, c)))
                    .collect();
                bucket_quantile(q[step], &bs)
            })
            .collect();
        if values.iter().any(Option::is_some) {
            out.push(Series {
                labels,
                values,
                drop_name: false,
            });
        }
    }
    out
}

/// Prometheus' bucketQuantile over (upper bound, cumulative count), sorted by bound.
fn bucket_quantile(q: f64, b: &[(f64, f64)]) -> Option<f64> {
    if q.is_nan() {
        return Some(f64::NAN);
    }
    if q < 0.0 {
        return Some(f64::NEG_INFINITY);
    }
    if q > 1.0 {
        return Some(f64::INFINITY);
    }
    if b.len() < 2 || b.last()?.0 != f64::INFINITY {
        return if b.is_empty() { None } else { Some(f64::NAN) };
    }
    // Counts must be monotonic: fix small decreases as Prometheus does.
    let mut b = b.to_vec();
    for i in 1..b.len() {
        if b[i].1 < b[i - 1].1 {
            b[i].1 = b[i - 1].1;
        }
    }
    let total = b.last()?.1;
    if total == 0.0 {
        return Some(f64::NAN);
    }
    let rank = q * total;
    let k = b.iter().position(|x| x.1 >= rank).unwrap_or(b.len() - 1);
    if k == b.len() - 1 {
        return Some(b[b.len() - 2].0);
    }
    if k == 0 && b[0].0 <= 0.0 {
        return Some(b[0].0);
    }
    let (start, count_start) = if k == 0 {
        (0.0, 0.0)
    } else {
        (b[k - 1].0, b[k - 1].1)
    };
    let (end, count_end) = b[k];
    let in_bucket = count_end - count_start;
    if in_bucket == 0.0 {
        return Some(end);
    }
    Some(start + (end - start) * ((rank - count_start) / in_bucket))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn mean_is_compensated_and_survives_overflow() {
        assert!(mean(std::iter::empty()).is_nan());
        assert_eq!(mean([f64::MAX, f64::MAX].into_iter()), f64::MAX);
        // 1e16 + 1 + 1 - 1e16: a plain sum loses both ones.
        assert_eq!(mean([1e16, 1.0, 1.0, -1e16].into_iter()), 0.5);
        assert!(mean([1.0, f64::NAN].into_iter()).is_nan());
        assert_eq!(mean([1.0, f64::INFINITY].into_iter()), f64::INFINITY);
    }

    #[test]
    fn par_map_keeps_order() {
        // Heavy enough to run on several threads, in uneven chunks.
        let items: Vec<usize> = (0..10_000).collect();
        let out = par_map(items, |_| 1_000, |i| i * 2);
        assert_eq!(out, (0..10_000).map(|i| i * 2).collect::<Vec<_>>());
        // Light inputs stay on this thread, with the same result.
        assert_eq!(par_map(vec![1, 2, 3], |_| 1, |i| i + 1), vec![2, 3, 4]);
        assert!(par_map(Vec::<u8>::new(), |_| 1, |i| i).is_empty());
    }

    #[test]
    #[should_panic(expected = "boom")]
    fn par_map_passes_panics_on() {
        let _ = par_map(
            (0..10_000).collect(),
            |_| 1_000,
            |i: usize| {
                assert!(i != 7_777, "boom");
                i
            },
        );
    }

    fn cols(s: &[(i64, f64)]) -> (Vec<i64>, Vec<f64>) {
        s.iter().copied().unzip()
    }

    #[test]
    fn rate_extrapolation_matches_prometheus() {
        // A counter rising 1/s, sampled every 10 s from t=5 s to t=55 s, window (0, 60 s].
        let s: Vec<(i64, f64)> = (0..6)
            .map(|i| (5_000 + i * 10_000, (5 + i * 10) as f64))
            .collect();
        // sampled 50 s, avg 10 s; to_start 5 s and to_end 5 s are under 11 s: extrapolate to 60 s.
        let (t, v) = cols(&s);
        let inc = extrapolated(&t, &v, &[], 0, 60_000, true, false).unwrap();
        assert!((inc - 60.0).abs() < 1e-9, "{inc}");
        let r = extrapolated(&t, &v, &[], 0, 60_000, true, true).unwrap();
        assert!((r - 1.0).abs() < 1e-9, "{r}");
        // A reset: 0..50 then back to 5: increase counts the reset.
        let s = [(0, 40.0), (10_000, 50.0), (20_000, 5.0)];
        let (t, v) = cols(&s);
        let inc = extrapolated(&t, &v, &[], -5_000, 25_000, true, false).unwrap();
        // raw 15 (10 + 5 after reset); interval 20 s + 5 + 5 = 30 s.
        assert!((inc - 15.0 * 30.0 / 20.0).abs() < 1e-9, "{inc}");
        assert_eq!(
            instant_delta(&[0, 2_000], &[10.0, 4.0], &[], true),
            Some(2.0)
        );
    }

    #[test]
    fn quantiles() {
        assert_eq!(quantile(0.5, vec![1.0, 2.0, 3.0, 4.0]), 2.5);
        assert_eq!(quantile(1.0, vec![3.0, 1.0]), 3.0);
        let b = [
            (0.1, 10.0),
            (0.5, 50.0),
            (1.0, 90.0),
            (f64::INFINITY, 100.0),
        ];
        assert_eq!(bucket_quantile(0.5, &b), Some(0.5));
        let p9 = bucket_quantile(0.9, &b).unwrap();
        assert!((p9 - 1.0).abs() < 1e-9);
        // Rank in the +Inf bucket: the highest finite bound.
        assert_eq!(bucket_quantile(0.99, &b), Some(1.0));
    }
}
