//! TritanDB query engine.
//!
//! A [`Query`] selects the series of one table by tag filters ([`TagFilter`], answered from the
//! catalog's postings) and a time range, then either returns their points ([`Select::Raw`],
//! optionally with Eckner SMA/EMA [`Window`] columns) or aggregates them ([`Select::Aggregate`]:
//! count, sum, avg, min, max, first, last, time-weighted average and M4, per `time_bucket`,
//! grouped per series, per tag values or overall, with optional [`Fill`]).
//!
//! Aggregates run on block summaries: every series becomes a time-ordered list of pieces, each
//! a [`Summary`](tritan_format::Summary) per field. A sealed block that lies inside one bucket
//! and the query range and overlaps no other data of its series (so last-write-wins merging
//! cannot change it) contributes its stored summary without being read. Everything else is
//! decoded, merged and summarised on the fly. Pieces are appended per bucket
//! ([`Summary::append`](tritan_format::Summary::append)), so both paths give the same answer
//! (up to floating-point rounding of sums).
//!
//! Semantics, over each field's non-null values:
//! - `count` counts values (NaN included); `sum`, `avg`, `min`, `max` ignore NaN; `first` and
//!   `last` are the first and last values (NaN possible).
//! - `time_weighted_avg` is the last-observation-carried-forward integral between the bucket's
//!   first and last value, divided by that span (null when the span is 0); like the summaries,
//!   it does not extrapolate to the bucket edges.
//! - An empty result (no value) is null. Integer sums that overflow `i64` are an error.
//!
//! [`FieldFilter`]s keep only the rows whose field values pass every comparison (a null never
//! does). They are applied after last-write-wins merging and before aggregation or moving
//! averages, so an aggregate with field filters decodes its rows instead of using summaries.
//!
//! Results are [`RecordBatch`]es: one per group, timestamps plus dense typed columns with
//! validity, which map one to one onto Arrow arrays.

mod batch;
mod exec;
mod window;

pub use batch::{Array, RecordBatch, Rows};
pub use exec::{execute, execute_map, execute_with, schema};
pub use tritan_storage::{ColumnType, Error, Result, SeriesId, TagFilter, Value, Values};

use std::ops::{Bound, RangeBounds};
use std::time::Duration;

/// A comparison operator of a [`FieldFilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    /// `=`
    Eq,
    /// `!=`
    Ne,
    /// `<`
    Lt,
    /// `<=`
    Le,
    /// `>`
    Gt,
    /// `>=`
    Ge,
}

/// Keeps rows whose `field` compares to `value` by `op`. Numbers compare numerically across
/// float and integer (NaN fails every comparison but `!=`), strings by bytes, booleans only by
/// `=` and `!=`. A null field never passes.
#[derive(Debug, Clone)]
pub struct FieldFilter {
    /// Field name.
    pub field: String,
    /// Operator.
    pub op: CmpOp,
    /// The constant compared against.
    pub value: Value,
}

impl PartialEq for FieldFilter {
    fn eq(&self, o: &FieldFilter) -> bool {
        let same = match (&self.value, &o.value) {
            (Value::F64(a), Value::F64(b)) => a.to_bits() == b.to_bits(),
            (a, b) => a == b,
        };
        self.field == o.field && self.op == o.op && same
    }
}

impl Eq for FieldFilter {}

/// What an aggregate computes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggKind {
    /// Number of non-null values.
    Count,
    /// Sum (floats ignore NaN; integer overflow is an error).
    Sum,
    /// Mean of the non-NaN values.
    Avg,
    /// Minimum.
    Min,
    /// Maximum.
    Max,
    /// First value in time.
    First,
    /// Last value in time.
    Last,
    /// LOCF time-weighted average (per series only).
    TimeWeightedAvg,
    /// M4 (first, last, min, max and their timestamps): eight columns.
    M4,
    /// A counter's increase, per series then summed: restarts (a fall in value) count from
    /// zero, and from one bucket to the next the step between them counts in the later one.
    /// For OTLP delta series (tag [`TEMPORALITY_TAG`] = `delta`), the sum of the points.
    Increase,
    /// [`Increase`](AggKind::Increase) per second of the bucket, or of the query's time range
    /// without buckets.
    Rate,
    /// Native histograms: the observations recorded in the bucket (per series, as for
    /// [`Increase`](AggKind::Increase): a delta series' points added up, a cumulative series'
    /// differences, a fall in count or a new `start_time` being a reset), merged over the
    /// group. This one: their count.
    HistogramCount,
    /// Their sum.
    HistogramSum,
    /// Their mean (sum / count).
    HistogramAvg,
    /// Their estimated `q`-quantile, interpolated exponentially within a bucket.
    HistogramQuantile(Num),
    /// The estimated fraction of them between the two bounds.
    HistogramFraction(Num, Num),
}

/// A number parameter of an aggregate, compared by its bits (so `Agg` stays `Eq`).
#[derive(Debug, Clone, Copy)]
pub struct Num(pub f64);

impl PartialEq for Num {
    fn eq(&self, o: &Num) -> bool {
        self.0.to_bits() == o.0.to_bits()
    }
}

impl Eq for Num {}

/// The tag that marks OTLP delta series, whose points are increments rather than totals.
pub const TEMPORALITY_TAG: &str = "__temporality__";

impl AggKind {
    /// The function's name, as SQL spells it.
    pub fn name(self) -> &'static str {
        match self {
            AggKind::Count => "count",
            AggKind::Sum => "sum",
            AggKind::Avg => "avg",
            AggKind::Min => "min",
            AggKind::Max => "max",
            AggKind::First => "first",
            AggKind::Last => "last",
            AggKind::TimeWeightedAvg => "time_weighted_avg",
            AggKind::M4 => "m4",
            AggKind::Increase => "increase",
            AggKind::Rate => "rate",
            AggKind::HistogramCount => "histogram_count",
            AggKind::HistogramSum => "histogram_sum",
            AggKind::HistogramAvg => "histogram_avg",
            AggKind::HistogramQuantile(_) => "histogram_quantile",
            AggKind::HistogramFraction(..) => "histogram_fraction",
        }
    }

    /// True for the native histogram aggregates.
    pub fn is_histogram(self) -> bool {
        matches!(
            self,
            AggKind::HistogramCount
                | AggKind::HistogramSum
                | AggKind::HistogramAvg
                | AggKind::HistogramQuantile(_)
                | AggKind::HistogramFraction(..)
        )
    }
}

/// An aggregate of one field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Agg {
    /// What to compute.
    pub kind: AggKind,
    /// The field.
    pub field: String,
}

macro_rules! agg_ctor {
    ($($fn:ident => $kind:ident),*) => {$(
        #[doc = concat!("`", stringify!($fn), "(field)`.")]
        pub fn $fn(field: impl Into<String>) -> Agg {
            Agg { kind: AggKind::$kind, field: field.into() }
        }
    )*};
}

impl Agg {
    agg_ctor!(count => Count, sum => Sum, avg => Avg, min => Min, max => Max, first => First,
        last => Last, time_weighted_avg => TimeWeightedAvg, m4 => M4, increase => Increase,
        rate => Rate, histogram_count => HistogramCount, histogram_sum => HistogramSum,
        histogram_avg => HistogramAvg);

    /// `histogram_quantile(q, field)`.
    pub fn histogram_quantile(q: f64, field: impl Into<String>) -> Agg {
        Agg {
            kind: AggKind::HistogramQuantile(Num(q)),
            field: field.into(),
        }
    }

    /// `histogram_fraction(lo, hi, field)`.
    pub fn histogram_fraction(lo: f64, hi: f64, field: impl Into<String>) -> Agg {
        Agg {
            kind: AggKind::HistogramFraction(Num(lo), Num(hi)),
            field: field.into(),
        }
    }
}

/// How aggregated series are grouped.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum GroupBy {
    /// One group per series.
    #[default]
    Series,
    /// One group per combination of these tags' values (a missing tag is `""`).
    Tags(Vec<String>),
    /// One group for every matching series.
    All,
}

/// How buckets without data are reported (needs a bucket and a bounded time range).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Fill {
    /// Buckets without data are omitted.
    #[default]
    None,
    /// Every bucket of the range is reported, empty ones as nulls.
    Null,
    /// Empty buckets repeat the previous bucket's values.
    Locf,
    /// Empty buckets interpolate float columns linearly between the nearest buckets with a
    /// non-NaN value (other columns stay null; so do buckets before the first or after the last
    /// such value).
    Linear,
}

/// A computed column over a field's values, for raw queries (Eckner 2017, last-point
/// interpolation: a value holds until the next one). Computed over the non-null, non-NaN values
/// of a float or integer field, and reported at those rows (null elsewhere).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Window {
    /// Simple moving average: the time average over the preceding `window` (or over the history
    /// so far, while shorter); at the first value, that value. Column `sma(field)`.
    Sma {
        /// The field.
        field: String,
        /// Window length.
        window: Duration,
    },
    /// Exponential moving average with time constant `tau`: at each value, the previous average
    /// decays by `exp(-Δt/tau)` towards the previous value. Column `ema(field)`.
    Ema {
        /// The field.
        field: String,
        /// Time constant.
        tau: Duration,
    },
}

/// What a query returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Select {
    /// The points of every matching series.
    Raw {
        /// Fields to return, in order (`None` = all).
        fields: Option<Vec<String>>,
        /// Computed columns, appended after the fields.
        windows: Vec<Window>,
    },
    /// Aggregates.
    Aggregate {
        /// Bucket width (`time_bucket`, aligned to the epoch); `None` = one bucket.
        bucket: Option<Duration>,
        /// The aggregates, in column order.
        aggs: Vec<Agg>,
        /// Grouping.
        group_by: GroupBy,
        /// Empty buckets.
        fill: Fill,
    },
}

/// A query over one table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Query {
    /// Table name.
    pub table: String,
    /// Tag filters (all must match).
    pub filters: Vec<TagFilter>,
    /// Field filters (every row must pass all).
    pub field_filters: Vec<FieldFilter>,
    /// First timestamp (inclusive).
    pub t0: i64,
    /// Last timestamp (inclusive).
    pub t1: i64,
    /// What to return.
    pub select: Select,
}

impl Query {
    /// All points of `table`.
    pub fn table(name: impl Into<String>) -> Query {
        Query {
            table: name.into(),
            filters: Vec::new(),
            field_filters: Vec::new(),
            t0: i64::MIN,
            t1: i64::MAX,
            select: Select::Raw {
                fields: None,
                windows: Vec::new(),
            },
        }
    }

    /// Keeps series whose tag `key` equals `value`.
    pub fn filter_tag(self, key: impl Into<String>, value: impl Into<String>) -> Query {
        self.filter(TagFilter::Eq(key.into(), value.into()))
    }

    /// Keeps series matching `f`.
    pub fn filter(mut self, f: TagFilter) -> Query {
        self.filters.push(f);
        self
    }

    /// Keeps rows whose `field` compares to `value` by `op` (see [`FieldFilter`]).
    pub fn filter_field(mut self, field: impl Into<String>, op: CmpOp, value: Value) -> Query {
        self.field_filters.push(FieldFilter {
            field: field.into(),
            op,
            value,
        });
        self
    }

    /// Restricts timestamps to `range`.
    pub fn time(mut self, range: impl RangeBounds<i64>) -> Query {
        let t0 = match range.start_bound() {
            Bound::Included(&a) => Some(a),
            Bound::Excluded(&a) => a.checked_add(1),
            Bound::Unbounded => Some(i64::MIN),
        };
        let t1 = match range.end_bound() {
            Bound::Included(&b) => Some(b),
            Bound::Excluded(&b) => b.checked_sub(1),
            Bound::Unbounded => Some(i64::MAX),
        };
        // A bound past the i64 range leaves nothing: an empty range.
        (self.t0, self.t1) = match (t0, t1) {
            (Some(a), Some(b)) => (a, b),
            _ => (i64::MAX, i64::MIN),
        };
        self
    }

    /// Returns only these fields (raw queries).
    pub fn fields<S: Into<String>>(mut self, names: impl IntoIterator<Item = S>) -> Query {
        let names = names.into_iter().map(Into::into).collect();
        match &mut self.select {
            Select::Raw { fields, .. } => *fields = Some(names),
            Select::Aggregate { .. } => {
                self.select = Select::Raw {
                    fields: Some(names),
                    windows: Vec::new(),
                }
            }
        }
        self
    }

    /// Adds a computed column (raw queries).
    pub fn window(mut self, w: Window) -> Query {
        if let Select::Raw { windows, .. } = &mut self.select {
            windows.push(w);
        }
        self
    }

    /// Aggregates over the whole range (one bucket).
    pub fn aggregate(self, aggs: impl IntoIterator<Item = Agg>) -> Query {
        self.set_aggregate(None, aggs)
    }

    /// Aggregates per bucket of `width`.
    pub fn bucket(self, width: Duration, aggs: impl IntoIterator<Item = Agg>) -> Query {
        self.set_aggregate(Some(width), aggs)
    }

    fn set_aggregate(
        mut self,
        bucket: Option<Duration>,
        aggs: impl IntoIterator<Item = Agg>,
    ) -> Query {
        let (group_by, fill) = match &self.select {
            Select::Aggregate { group_by, fill, .. } => (group_by.clone(), *fill),
            Select::Raw { .. } => (GroupBy::Series, Fill::None),
        };
        self.select = Select::Aggregate {
            bucket,
            aggs: aggs.into_iter().collect(),
            group_by,
            fill,
        };
        self
    }

    /// Groups aggregates (call after [`aggregate`](Self::aggregate) or [`bucket`](Self::bucket)).
    pub fn group_by(mut self, g: GroupBy) -> Query {
        if let Select::Aggregate { group_by, .. } = &mut self.select {
            *group_by = g;
        }
        self
    }

    /// Fills empty buckets (call after [`bucket`](Self::bucket)).
    pub fn fill(mut self, f: Fill) -> Query {
        if let Select::Aggregate { fill, .. } = &mut self.select {
            *fill = f;
        }
        self
    }

    /// The last value of every field of every matching series (`last(*)`), answered from block
    /// summaries where possible.
    pub fn latest(table: impl Into<String>, fields: impl IntoIterator<Item = String>) -> Query {
        Query::table(table).aggregate(fields.into_iter().map(Agg::last))
    }
}
