# Changelog

All crates in the workspace share one version. Versions before 1.0 may break the API in any minor
release; breaking changes are listed under each release.

## 0.3.1 (2027-01-01)

- Prometheus remote read returns native histograms, in Prometheus' bucket layout, beside float
  series.
- The Python and Node packages write histogram fields: create them with type `"histogram"`, and
  give `Writer.append` a dict (Python) or object (Node) in the shape queries return
  (`count`, `scale`, and optionally `sum`, `min`, `max`, `zero_threshold`, `zero_count`,
  `positive` and `negative` with `offset` and `counts`), or that JSON as text, so values read
  back can be written again. Invalid histograms are refused.
- Columnar and Arrow writes take histograms too: in Python's and Node's `db.write`, a string
  column for a histogram field holds each histogram's JSON (Node also takes an array of
  objects), so a query's Arrow result writes straight back. In Rust, `ColumnSlice::Histogram`.
- `tritan_sql::histogram_from_json` reads that JSON; the JSON reader moved from `tritan-server`
  to `tritan-sql` (`tritan_server::json` still works).

### Breaking changes

- `tritan::ColumnSlice` gains a `Histogram` variant and is now `#[non_exhaustive]`: a `match`
  on it needs a wildcard arm. Code that only builds `ColumnSlice` values is unaffected.

## 0.3.0 (2027-01-01)

### OpenTelemetry metrics

- `tritan-server` accepts OTLP metrics over HTTP on `POST /v1/metrics` (also
  `/api/v1/otlp/v1/metrics`, Prometheus' path), in protobuf or JSON, gzip allowed. Point an
  OpenTelemetry Collector's `otlphttp` exporter or an SDK's `http/protobuf` exporter at the
  server. gRPC is not supported; put a Collector in front of gRPC-only senders.
- Names follow Prometheus' OTLP conventions, so OTLP and remote-write data share tables and
  PromQL: `http.server.duration` in `s` becomes `http_server_duration_seconds`, monotonic sums
  gain `_total`, and attribute names become `http_method`. `service.name` becomes `job`,
  `service.instance.id` becomes `instance`, and the other resource attributes go to
  `target_info`. `--otlp-promote` adds resource attributes to every point;
  `--otlp-translation none` keeps names as sent.
- Both temporalities are stored as sent, with no conversion state. Delta sums and histograms
  carry `__temporality__="delta"`, and PromQL's `rate`, `increase` and `irate` sum their points,
  so a delta and a cumulative copy of a counter give the same answers. Each point also keeps
  its reset time in `start_time`, and `rate`, `increase` and `irate` count a changed reset time
  as a restart even when the value rose, which Prometheus' value-drop rule misses.
- Explicit-bucket histograms are stored as one row per point, not one series per bucket. PromQL
  reads the buckets as `<name>_bucket{le="..."}`, so `histogram_quantile` works unchanged.
  Summaries read as `<name>{quantile="..."}`.
- Exponential histograms are stored as native histograms (see below).
- Checked end to end with an OpenTelemetry Collector (`bench/otel/run.sh`): host metrics sent
  as cumulative and as delta copies give the same counter increases.
- Per point, OTLP ingest is as fast as line protocol with one value per line (3.3M values/s
  against 2.7M on a laptop, 100 hosts × 10 gauges).

### Native histograms

- A new field type, `histogram`: one whole exponential histogram per value (scale, count, sum,
  min, max, zero bucket, positive and negative buckets), exact, in OpenTelemetry's bucket layout.
  Stored at about 40 bytes per histogram for a 40-bucket cumulative stream, less than half the
  size of one float column per bucket.
- OTLP exponential histograms and Prometheus native histograms (remote write 1.0 and 2.0,
  integer and float) are stored this way; 2.0's start timestamp goes to `start_time`.
  Custom-bucket histograms (schema −53) and float histograms with fractional counts cannot be
  stored exactly: they are skipped, counted in `tritan_ingest_rejected_points_total`, and left
  out of 2.0's `X-Prometheus-Remote-Write-Histograms-Written`.
- SQL, HTTP and the Python and Node packages return a histogram as a JSON object (`count`,
  `sum`, `min`, `max`, `scale`, `zero_threshold`, `zero_count`, `positive` and `negative` with
  `offset` and `counts`); a stale marker is null. `count(field)` works on histogram fields.
- PromQL: `histogram_quantile`, `histogram_count`, `histogram_sum`, `histogram_avg` and
  `histogram_fraction` over native histograms, their `rate` and `increase` (delta streams
  summed, cumulative ones extrapolated as Prometheus does, resets by a fall in count or a new
  start time) and `sum` with any grouping. Quantiles and fractions interpolate exponentially
  within a bucket, as Prometheus 3 does; histograms at different scales merge exactly.
  `histogram_quantile` answers classic `le` buckets and native histograms side by side. Queries
  that return histograms (`sum(rate(x[5m]))`) answer in Prometheus' `histogram`/`histograms`
  form, which Grafana's heatmaps read. Also `histogram_stddev`, `histogram_stdvar`, `irate`,
  `avg`, `*` and `/` by a scalar, and `+`/`-` between histogram series (with `on`/`ignoring`).
- SQL and the query builder: `histogram_count(f)`, `histogram_sum(f)`, `histogram_avg(f)`,
  `histogram_quantile(q, f)` and `histogram_fraction(lo, hi, f)` aggregate the observations a
  histogram field recorded in each bucket or time range (`Agg::histogram_quantile` and the rest;
  `tritan.histogram_quantile(0.9, "latency")` in Python, `histogramQuantile(0.9, 'latency')` in
  Node). Delta series add their points; cumulative series count each change, the later point
  alone after a reset (a fall in count or a new `start_time`). Groups merge histograms at
  different scales exactly.

### Counters in SQL

- New aggregates `increase(field)` and `rate(field)` in SQL, the query builder
  (`Agg::increase`, `Agg::rate`) and the Python and Node packages. Each series' increase counts a
  fall in value as a restart from zero, and the step from one bucket to the next counts in the
  later bucket, so hourly increases add up to the day's. OTLP delta series are summed instead.
  `rate` divides by the bucket width, or by the query's time range without buckets.
- Both come from block summaries like `sum` and `avg`: hour-aligned `increase` over settled data
  reads no blocks.
- **Block format 2.** Numeric block summaries gain the reset-adjusted increase (8 bytes per
  field per block; writes are 2–3% slower). Databases written by earlier versions open as
  before. Their blocks answer `increase` and `rate` by decoding, and every other query as
  before. A test opens a database written by 0.2.5. **Breaking for downgrades:** 0.2.x cannot
  read format 2 blocks, so a database this version has written no longer opens with 0.2.x.

## 0.2.5 (2026-12-31)

### Faster queries

- Queries read their series on all cores. PromQL converts and evaluates each series on the
  thread that read it, and writes JSON results in parallel, with far fewer copies. On TSBS
  devops (m6id.4xlarge) every query type is now faster than in 0.2.4, up to 8×:
  double-groupby-all takes 10 ms instead of 81 ms. Every type is also at or ahead of
  VictoriaMetrics' best run on the same machine (double-groupby-all 14 ms).
- New `Db::query_map` runs a function on each series as a query reads it, in parallel, and
  keeps only what it returns.
- The block cache is sharded, so parallel scans do not wait on one lock.

## 0.2.4 (2026-12-31)

### Faster server binaries

- `tritan-server` now uses mimalloc as its allocator. The static Linux binaries loaded TSBS
  devops 1.6× faster (2.8M to 4.4M values/s on an m6id.4xlarge) and ran the heavy queries in
  half the time; glibc builds also load about 30% faster. Peak memory rises from about 230 MB to
  450 MB on that workload. Building with `--no-default-features` keeps the system allocator.

### Fixed

- The Homebrew formula's `brew test` failed: it expected `\n` line endings from the server's CSV
  output, which uses `\r\n`.

## 0.2.3 (2026-12-31)

### New: the server without Rust

- **Prebuilt `tritan-server` binaries** on each GitHub Release: static Linux builds for
  x86_64, aarch64 and armv7, and macOS builds for arm64 and x86_64. Each archive has a
  checksum and a GitHub build attestation (`gh attestation verify`).
- **Shell installer:** `curl --proto '=https' --tlsv1.2 -LsSf
  https://github.com/eugenesiow/tritandb-kt/releases/latest/download/tritan-server-installer.sh | sh`
- **Homebrew:** `brew install eugenesiow/tap/tritandb`, with `brew services start tritandb`.
- **Container:** `ghcr.io/eugenesiow/tritandb` for amd64 and arm64, on an empty base image,
  running as a non-root user with data in `/data`.

### Changed

- The READMEs for crates.io, PyPI and npm link to the documentation at
  [tritandb.com/docs](https://tritandb.com/docs/). Package metadata names tritandb.com as the
  homepage.
- Release workflows: crates.io publishing moves from `release.yml` to `crates.yml`, because
  `release.yml` is now generated by dist for the server binaries.

## 0.2.2 (2026-12-31)

### New: the Node package

- **`tritandb` on npm**: TritanDB embedded in Node.js 22+, with no server. See
  `crates/tritan-node/README.md`.
  - **API:** Promise-based `open`, writers and `transaction`, columnar and Arrow IPC writes,
    line protocol, SQL with bound parameters, the `Query` builder, `latest`, and
    `AbortSignal` cancellation. Errors carry `TRITAN_*` codes. Types in `index.d.ts`.
  - **Results** come as rows, typed-array columns (handed over from Rust without a copy) or
    Arrow IPC.
  - **Packages:** `tritandb` plus a native `@tritandb/<platform>` package for Linux (glibc
    2.28+ and musl, x64 and arm64) and macOS (x64 and arm64). npm installs only the one that
    matches. Each is tested after installation in CI, and published from CI with provenance
    (`npm.yml`).
  - 0.2.1 was the first npm version, published by hand to create the packages; 0.2.2 is the
    first published from CI.

### Fixed

- Opening a directory from one thread while another closes it no longer fails with `Locked`
  (Python and Node). Open and close now happen under the handle registry's lock.

### Changed

- `tritan-sql` gains what the bindings shared by copying: `table_info`, `query_plan` (the
  output layout of a builder query), the `ingest` module (`write_lp`, `ensure_schema`,
  `positions`, `convert_ts`, `type_name`) and `handle` (one shared database handle per
  directory and process). Additive.
- `tritan-server` gains `output::arrow_stream`, a result as one Arrow IPC stream in memory.

### Testing

- **Conformance suite** (`conformance/`): 50 cases in JSON that the Rust library, the Python
  binding and the Node binding must answer identically (SQL, the query builder, `latest`,
  writes and their errors, edge values).
- Lifetime, leak and many-thread tests for both bindings, including free-threaded Python 3.14
  in CI.
- CI type-checks the Node types (`tsc --strict`) and the Python stubs (`mypy --strict`)
  against an example for each, and runs both examples.

## 0.2.1 (2026-12-30)

### New: the Python package

- **`tritandb` on PyPI** (import `tritan`): TritanDB embedded in Python, with no server. See
  `crates/tritan-py/README.md`.
  - **Writes:** a context-manager writer, columnar `Db.write` from any Arrow producer (pyarrow,
    Polars, pandas 2.2+), and line protocol.
  - **Queries:** `Db.sql` with bound parameters, a `Query` builder, and `latest`.
  - **Results** are Arrow PyCapsule streams, handed to pyarrow, pandas or Polars without a
    copy, and they stay readable after the database closes.
  - **Errors** follow PEP 249. Every call releases the GIL.
  - **Wheels:**
    - CPython 3.10 and later, on Linux (glibc and musl, x86_64 and aarch64) and macOS (arm64
      and x86_64);
    - free-threaded CPython 3.14 on Linux and macOS arm64;
    - an sdist.

### Crates

- `tritan_sql::row_order`, moved from the server so the bindings share it. The server
  re-exports it, so this is not a breaking change.
- New example `bulk_ingest`, the Rust baseline for the Python overhead benchmark.

## 0.2.0 (2026-12-30)

### New crate

- **`tritan-sql`**: the SQL and InfluxQL subset, the InfluxDB line-protocol parser and the time
  helpers, moved out of `tritan-server` so the language bindings can share them. The server
  re-exports it (`tritan_server::sql`, `lp`, `timefmt`), so existing paths keep working.

### Library (`tritan`, `tritan-storage`)

- **Day-close compaction.** A UTC day whose late-write window has passed is rewritten into one
  segment of blocks aligned to k hours. On TSBS devops (100 hosts, 1 day), 160 MB of segments
  become 56 MB, and 35,700 blocks become 1,800.
  - The work runs in three phases: plan, build and commit. Only plan and commit hold the
    database, so a build can run beside writes.
  - `CompactionMode::Auto` (the default) compacts at checkpoints and on `close`. `Manual` leaves
    it to the caller: `Db::compact`, `compact_range(t0, t1)`, `compact_next(Compaction)` and
    `compaction_due_in()`.
  - A size ratio stops repeated rewrites when old data is backfilled.
  - `Options::compaction_quiet` waits until a day has had no writes for this long (60 s by
    default).
- **Columnar writes**: `Writer::append_columns(table, tags, timestamps, fields)` takes whole
  columns (`ColumnSlice`, and `FieldColumn` with an optional validity mask). It ran at 65M rows/s,
  against 10M through `append`.
- **Field filters**: `Query::field_filters` keeps rows where a field compares to a constant (`=`,
  `!=`, `<`, `<=`, `>`, `>=`), after last-write-wins merging.
- **Projected reads**: queries decode only the fields they use (`Db::read_block_fields`). A block
  that crosses the edge of the query range is copied column by column.
- **Directory lock**: a second handle on the same directory fails with `Error::Locked`, in this
  process or another (`File::try_lock`). On filesystems without locks, the database runs
  unlocked.
- `Value` has `From` impls for `f64`, `i64`, `bool`, `&str` and `String`.

### Server (`tritan-server`)

- **Background compactor**: it runs after checkpoints, at `--compaction-interval` (300 s by
  default) and when a day turns quiet. `--compaction manual` turns it off.
  - `POST /api/v1/admin/compact` compacts on request, either every closed day or the days
    between `start` and `end`.
  - New metrics: `tritan_compactions_total`, `tritan_compaction_seconds_total` and
    `tritan_compaction_failures_total`.
- **Bound parameters** (`$1`, `$name`) in SQL and InfluxQL. Send them as `params`: a JSON object
  or array in the request body, or a query-string parameter. A value is never parsed as query
  text.
- **WHERE on fields** in SQL and InfluxQL. TSBS `high-cpu-*` now runs, so all 15 devops query
  types run.
- **PromQL**:
  - Metric names are removed late, as in Prometheus 3, so `by (__name__)` works after functions.
  - Label sets that clash are refused instead of merged.
  - Selectors read through the columnar engine (double-groupby-all 306 → 64 ms).
  - Means use a compensated sum, and match VictoriaMetrics bit for bit.
- **Lower write memory**: each write request is decoded into one compact batch (peak RSS
  168 → 115 MB for 1.8M points over 4 clients).

### Breaking changes

- MSRV is now **Rust 1.89** (for `File::try_lock`).
- `Options` gains `compaction` and `compaction_quiet`. Struct literals need
  `..Options::default()`.
- `Error` gains `Locked(PathBuf)`. An exhaustive `match` needs a new arm.
- `Io` gains `try_lock`. It has a default implementation, which locks nothing.
- `tritan_sql::compile` and `compile_influxql` take a `&Params` argument. Pass
  `&Params::default()` to keep the old behaviour.
- The server's `Json` has an `Int(i64)` variant for exact integers. Use `Json::as_f64` to read
  any number.

## 0.1.0 (2026-12-29)

First release: codecs, the block and segment format, the storage engine with WAL and
crash simulation, the query engine, the `tritan` library and `tritan-server` (InfluxDB line
protocol and InfluxQL, Prometheus remote write and PromQL, SQL, Arrow IPC).
