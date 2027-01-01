//! The server's own metrics, served at `/metrics` in the Prometheus text format.

use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use tritan::DbStats;

/// Counters, updated with relaxed atomics.
#[derive(Debug, Default)]
pub struct Metrics {
    /// Points committed.
    pub ingest_points: AtomicU64,
    /// Write requests committed.
    pub ingest_requests: AtomicU64,
    /// Commits (one per group of requests).
    pub ingest_commits: AtomicU64,
    /// Write requests refused because the queue was full.
    pub ingest_rejected_busy: AtomicU64,
    /// Write requests refused as invalid.
    pub ingest_rejected_invalid: AtomicU64,
    /// OTLP data points refused within accepted requests (partial success).
    pub ingest_rejected_points: AtomicU64,
    /// Queries answered.
    pub queries: AtomicU64,
    /// Queries that failed.
    pub query_errors: AtomicU64,
    /// HTTP requests read.
    pub http_requests: AtomicU64,
    /// Connections refused at the connection limit.
    pub http_refused: AtomicU64,
    /// Open connections.
    pub http_open: AtomicU64,
    /// Time spent compacting, in microseconds.
    pub compaction_micros: AtomicU64,
    /// Compactions that failed.
    pub compaction_failures: AtomicU64,
}

impl Metrics {
    /// Adds one.
    pub fn inc(&self, c: &AtomicU64) {
        c.fetch_add(1, Ordering::Relaxed);
    }

    /// Adds `n`.
    pub fn add(&self, c: &AtomicU64, n: u64) {
        c.fetch_add(n, Ordering::Relaxed);
    }

    /// The text exposition, with the database's stats.
    pub fn render(&self, db: Option<DbStats>) -> String {
        let mut out = String::new();
        let mut put = |name: &str, kind: &str, help: &str, v: u64| {
            let _ = writeln!(
                out,
                "# HELP {name} {help}\n# TYPE {name} {kind}\n{name} {v}"
            );
        };
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        put(
            "tritan_ingest_points_total",
            "counter",
            "Points committed.",
            get(&self.ingest_points),
        );
        put(
            "tritan_ingest_requests_total",
            "counter",
            "Write requests committed.",
            get(&self.ingest_requests),
        );
        put(
            "tritan_ingest_commits_total",
            "counter",
            "Commits (one per group of write requests).",
            get(&self.ingest_commits),
        );
        put(
            "tritan_ingest_rejected_busy_total",
            "counter",
            "Write requests refused with 429 (queue full).",
            get(&self.ingest_rejected_busy),
        );
        put(
            "tritan_ingest_rejected_invalid_total",
            "counter",
            "Write requests refused as invalid.",
            get(&self.ingest_rejected_invalid),
        );
        put(
            "tritan_ingest_rejected_points_total",
            "counter",
            "OTLP data points refused in partially accepted requests.",
            get(&self.ingest_rejected_points),
        );
        put(
            "tritan_queries_total",
            "counter",
            "Queries answered.",
            get(&self.queries),
        );
        put(
            "tritan_query_errors_total",
            "counter",
            "Queries that failed.",
            get(&self.query_errors),
        );
        put(
            "tritan_http_requests_total",
            "counter",
            "HTTP requests read.",
            get(&self.http_requests),
        );
        put(
            "tritan_http_refused_total",
            "counter",
            "Connections refused at the connection limit.",
            get(&self.http_refused),
        );
        put(
            "tritan_http_open_connections",
            "gauge",
            "Open HTTP connections.",
            get(&self.http_open),
        );
        put(
            "tritan_compaction_failures_total",
            "counter",
            "Compactions that failed.",
            get(&self.compaction_failures),
        );
        if let Some(s) = db {
            put("tritan_tables", "gauge", "Tables.", u64::from(s.tables));
            put("tritan_series", "gauge", "Series.", s.series);
            put(
                "tritan_head_rows",
                "gauge",
                "Unsealed points in memory.",
                s.head_rows as u64,
            );
            put(
                "tritan_head_bytes",
                "gauge",
                "Estimated memory of unsealed points.",
                s.head_bytes as u64,
            );
            put("tritan_blocks", "gauge", "Sealed blocks.", s.blocks as u64);
            put(
                "tritan_wal_bytes",
                "gauge",
                "WAL bytes since the last checkpoint.",
                s.wal_bytes,
            );
            put(
                "tritan_wal_written_bytes_total",
                "counter",
                "Bytes appended to the WAL.",
                s.wal_bytes_written,
            );
            put(
                "tritan_segment_written_bytes_total",
                "counter",
                "Block bytes written to segments.",
                s.segment_bytes_written,
            );
            put(
                "tritan_checkpoints_total",
                "counter",
                "Checkpoints.",
                s.checkpoints,
            );
            put(
                "tritan_compactions_total",
                "counter",
                "Days compacted.",
                s.compactions,
            );
            put(
                "tritan_last_lsn",
                "gauge",
                "Last WAL record written.",
                s.last_lsn,
            );
            put(
                "tritan_durable_lsn",
                "gauge",
                "Last WAL record known durable.",
                s.durable_lsn,
            );
        }
        let secs = get(&self.compaction_micros) as f64 / 1e6;
        let name = "tritan_compaction_seconds_total";
        let _ = writeln!(
            out,
            "# HELP {name} Time spent compacting.\n# TYPE {name} counter\n{name} {secs}"
        );
        out
    }
}
