# Changelog

All crates in the workspace share one version. Versions before 1.0 may break the API in any minor
release; breaking changes are listed under each release.

## Unreleased

- The READMEs for crates.io, PyPI and npm link to the documentation at
  [tritandb.com/docs](https://tritandb.com/docs/), and their wording is plainer. The server
  quick start installs with `cargo install tritan-server`.
- Package metadata names tritandb.com as the homepage on crates.io, PyPI and npm.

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
