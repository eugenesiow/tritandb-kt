---
title: Python and Node API design (M5b bindings)
type: synthesis
tags: [api, bindings, python, nodejs, arrow, pyo3, napi-rs, plan]
sources: [rebuild-plan, query-wire-format-recommendation, duckdb, https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html, https://peps.python.org/pep-0249/, https://peps.python.org/pep-0803/, https://napi.rs/docs/concepts/async-task, https://duckdb.org/docs/stable/clients/node_neo/overview]
updated: 2026-12-31
---

# Python and Node API design (M5b bindings)

**TL;DR.** Ship two thin, idiomatic wrappers over the `tritan` crate that keep its concepts (database, writer, query, columnar results) and follow each language's conventions. The API follows the industry pattern that DuckDB, Polars, LanceDB and QuestDB's clients have converged on:
- **Arrow at the boundary.** Results implement the Arrow PyCapsule stream protocol in Python, and are Arrow IPC or typed arrays in Node. Converting to pandas, Polars or `apache-arrow` is one call and copies nothing.
- **Three ways to query:** a SQL string (the same dialect as the server), a typed query builder, and `latest`.
- **Three ways to write:** point by point, columnar bulk (DataFrame or Arrow), and line protocol.
- **Transactions as a context manager or callback,** which commit on success and roll back on error.
- **Python is synchronous** and releases the GIL. **Node is Promise-based** and runs work off the event loop, with `AbortSignal` cancellation.
- **Python's Arrow, pandas and Polars integrations are optional.** The core Python wheel has no Python dependencies.

Before M5b starts, four Rust changes are needed (§6). The most important are moving the SQL and line-protocol parsers out of `tritan-server` and adding a lock on the database directory.

## 1. Precedents: what "industry standard" means here
| Library | Language | Shape | What we take |
|---|---|---|---|
| DuckDB (`duckdb`) | Python | `duckdb.connect(path)`; `con.sql(q)` returns a relation with `.arrow()`, `.df()`, `.pl()`, `.fetchall()`; DB-API 2.0 as well | Connection-centric API; one-call conversions to Arrow, pandas and Polars |
| sqlite3 / PEP 249 | Python | `connect`, cursor, `execute`, `fetch*`; the connection is a transaction context manager | `with` = commit or rollback; exception hierarchy under one base `Error` |
| QuestDB client | Python | `Sender.row(table, symbols=, columns=, at=)` and `Sender.dataframe(df, table_name=, symbols=, at=)` | Tags and fields named separately; a DataFrame write that names its tag and time columns |
| Polars / DataFusion / LanceDB | Python (Rust core) | PyO3 + maturin, Arrow PyCapsule import and export, `.pyi` stubs | Zero-copy Arrow and a typed surface |
| DuckDB Node Neo (`@duckdb/node-api`) | Node | `DuckDBInstance.create(path)`, `instance.connect()`, `await conn.runAndReadAll(sql)`, then `getRows()` / `getColumns()`, plus streaming readers | Promise API; rows *or* columns; streaming reads |
| better-sqlite3, `node:sqlite` | Node | Synchronous; `db.transaction(fn)` | Transaction-as-callback; a synchronous path is legitimate for small calls |
| LanceDB (Node) | Node (napi-rs) | Async, Arrow results consumed by `apache-arrow` | napi-rs + Arrow as the Rust-in-Node pattern |

**DB-API 2.0 (PEP 249): next bindings version, not v1** (owner, 2026-12-29). v1 is designed so the module can be added later without breaking anything; §10 lists the implications.

## 2. Principles
1. **Same concepts, native spelling.** Python uses `snake_case` and keyword arguments. Node uses `camelCase` and options objects. Names map one to one onto the Rust API, so the docs stay parallel.
2. **Arrow is the result type; the rest are views.** Each binding has one result object, which converts to other forms. It is not a separate API for each format.
3. **No per-row crossing for bulk work.** Bulk writes and reads cross the language boundary once per batch and are converted in Rust.
4. **Never block the host runtime.** Python releases the GIL for every call that does I/O or computation. Node runs that work on the libuv thread pool.
5. **Safe by default.** Every Rust error becomes a typed exception. Rust panics never cross FFI: they are caught and raised as `InternalError`. "Poisoned" is distinct from other errors because the remedy differs (reopen).
6. **Minimal installs.** The Python wheel depends on nothing; pandas, Polars and pyarrow are optional extras. Node's `apache-arrow` is an optional peer dependency.
7. **Typed.** Python ships `.pyi` stubs and `py.typed`, and CI runs mypy and pyright on the examples. Node ships the `.d.ts` file that napi-rs generates, and CI runs `tsc --noEmit` on the examples.

## 3. Shared semantics (both languages)
- **Opening.** `connect(path, *, precision, sync, read_only=False)`. `precision` applies only when the database is created; opening with a different precision is an error. `sync` is `"always"`, `"never"` or an interval (`"1s"`).
- **One open per directory per process.** Opening the same path again returns the existing database handle (a process-wide registry, as DuckDB does). Another *process* that tries to open it fails with `LockedError` (§6).
- **Timestamps.**
  - Inputs accepted: integers in database units; time-zone-aware datetimes (Python `datetime`, `numpy.datetime64`, `pandas.Timestamp`; JS `Date`, `bigint`); and RFC 3339 strings.
  - Naive datetimes are rejected, because guessing a zone loses data silently.
  - Outputs are Arrow `timestamp[unit, tz=UTC]`, in the database's unit.
- **Durations.** Strings in the same grammar as SQL `INTERVAL` (`"15m"`, `"1h"`, `"1 day"`), plus `timedelta` in Python and a number of milliseconds in Node.
- **Values.** Field types are `f64`, `i64`, `bool` and `str`. Python `int` → i64 (out-of-range values raise an error), `float` → f64. Node `number` → f64, `bigint` → i64. A JS `number` written to an i64 field must be a safe integer.
- **Result layout.** A result is one flat table: `time`, then tag columns (dictionary-encoded strings), then fields or aggregates. Groups are concatenated, matching the server's SQL output and `/api/v1/sql?format=arrow` byte for byte. Results stream in batches of up to 65,536 rows.
- **Errors.** One base error with these subclasses or codes. In Python, each class also inherits the matching PEP 249 class (`tritan.ProgrammingError`, `OperationalError`, …, all defined in v1), so the later DB-API module (§10) reuses them unchanged.

  | Class (Python) | PEP 249 parent | `code` (Node) | Cause | Caller action |
  |---|---|---|---|---|
  | `InvalidError` | `ProgrammingError` | `TRITAN_INVALID` | Bad schema, type mismatch, retention floor, … | Fix the request |
  | `SqlError` (⊂ `InvalidError`) | `ProgrammingError` | `TRITAN_SQL` | Parse or compile error, with line and column | Fix the query |
  | `CorruptError` | `OperationalError` | `TRITAN_CORRUPT` | Damaged data on disk | Restore; report |
  | `IoError` (not `IOError`, which would shadow the built-in) | `OperationalError` | `TRITAN_IO` | OS I/O error | Retry is possible only on the read path |
  | `PoisonedError` | `OperationalError` | `TRITAN_POISONED` | An earlier write-path failure | Close and reopen (WAL replay) |
  | `LockedError` | `OperationalError` | `TRITAN_LOCKED` | Another process holds the directory | — |
  | — (Ctrl-C raises `KeyboardInterrupt`; no class, to avoid clashing with `asyncio.CancelledError`) | — | `ABORT_ERR` (`AbortError`) | An `AbortSignal` was aborted | — |
  | `InternalError` | `InternalError` | `TRITAN_INTERNAL` | A panic was caught at the boundary | Report a bug |

## 4. Python API (`tritandb` package, import name `tritan`)
```python
import tritan
from datetime import datetime, timezone

with tritan.connect("data/", precision="ms", sync="1s") as db:      # close() on exit
    db.create_table("weather", fields={"temp": "f64", "wind": "f64"})

    # 1. Point by point. `with` commits on success, rolls back on an exception.
    with db.writer() as w:
        w.append("weather", tags={"station": "KLAS"},
                 time=datetime(2026, 1, 1, tzinfo=timezone.utc),
                 fields={"temp": 23.4, "wind": 5.1})        # fields by name; missing = null

    # 2. Columnar bulk: anything with __arrow_c_stream__ (pyarrow, Polars, DuckDB),
    #    or a pandas DataFrame. One atomic commit, converted in Rust.
    db.write("weather", df, tags=["station"], time="ts")

    # 3. Line protocol (the server's parser).
    db.write_lp(open("dump.lp").read())

    # Query by SQL (the server's dialect) ...
    r = db.sql("""SELECT time_bucket(INTERVAL '1 hour', time) AS t, station, avg(temp)
                  FROM weather WHERE time >= $since AND station = $station GROUP BY t, station""",
               {"since": start, "station": "KLAS"})   # bound parameters, never string formatting
    # ... or with the builder (no string building, typed).
    q = (tritan.Query("weather").where(station="KLAS").time(start, end)
         .bucket("1h", tritan.avg("temp"), tritan.max("wind")).fill("linear"))
    r = db.query(q)
    latest = db.latest("weather", ["temp"])

    r.to_arrow()          # pyarrow.Table (requires pyarrow)
    r.to_pandas()         # requires pandas
    r.to_polars()         # requires polars
    r.fetchall()          # list[tuple], no dependencies
    pl.DataFrame(r)       # any PyCapsule consumer works directly, zero copy
    for batch in r: ...   # streams batches; r is single-pass like a cursor
```
- **Result object.** `Result` implements `__arrow_c_stream__(requested_schema=None)`, the PyCapsule stream protocol. It is a one-shot stream: the `to_*` methods and iteration consume it, and `r.schema` is available without consuming it.
- **Concurrency.** `Db` is shareable across threads, and queries run in parallel while the GIL is released. A `Writer` belongs to one thread. Under the free-threaded build (3.14t), `Writer` keeps a per-object lock.
- **Ctrl-C.** A long query or write checks for pending signals through the `query_with` cancel hook. The check takes the GIL briefly every few batches, and a pending signal raises `KeyboardInterrupt`.
- **No asyncio API in v1.** Synchronous with the GIL released is the norm (DuckDB, Polars, sqlite3), and `await asyncio.to_thread(db.query, q)` already works. Add `tritan.aio` only on demand.
- **Admin:** `db.tables()`, `db.table(name)`, `db.add_fields`, `db.series(table, where=...)`, `db.sync()`, `db.checkpoint()`, `db.drop_before(t)`, `db.stats()`.

## 5. Node API (`tritandb` on npm, ESM and CJS)
```ts
import { open } from "tritandb";

await using db = await open("data/", { precision: "ms", sync: "1s" });   // Symbol.asyncDispose closes it
await db.createTable("weather", { temp: "f64", wind: "f64" });

// Transaction as a callback: commits when it resolves, rolls back if it throws.
await db.transaction(async (w) => {
  w.append("weather", { station: "KLAS" }, new Date("2026-01-01T00:00:00Z"), { temp: 23.4, wind: 5.1 });
});
await db.write("weather", arrowTableOrIpcBytes, { tags: ["station"], time: "ts" });  // columnar bulk
await db.writeLp(text);

const ac = new AbortController();
const r = await db.sql("SELECT ... FROM weather WHERE station = $station", { params: { station: "KLAS" }, signal: ac.signal });
const r2 = await db.query(Query.table("weather").where({ station: "KLAS" }).bucket("1h", avg("temp")));

r.toArrowIPC();      // Uint8Array; pass it to apache-arrow's tableFromIPC
r.getColumns();      // { time: BigInt64Array, station: string[], "avg(temp)": Float64Array }, with null masks
r.getRows();         // Array<Record<string, unknown>>
for await (const batch of db.stream(sql)) { ... }   // streaming, with backpressure
```
- **Async by default.** Opening, writing, querying, syncing and checkpointing return Promises backed by napi-rs `AsyncTask`, so they run on the libuv thread pool and accept an `AbortSignal`. Writer `append` is synchronous because it only buffers in memory; only `commit` touches disk.
- **Typed-array columns.** Numeric columns are handed to JS as external `Float64Array`/`BigInt64Array`/`Uint8Array` views of Rust memory, without copying. Strings are copied, because JS strings must be.
- **Runtimes.** The maintained Node lines through Node-API, which also covers Bun and Deno's npm compatibility. CI tests Node; Bun and Deno are best-effort. (Updated 2026-12-30: Node 20 reached end of life in April 2026, so the package needs Node 22+, and CI runs 22, 24 and 26.)

## 6. Rust prerequisites (do in M5 so M5b only wraps)
1. **Shared SQL and line protocol.** Move `sql.rs`, `timefmt.rs` and `lp.rs` from `tritan-server` into a core-side crate (`tritan-sql`), so the server and both bindings share one dialect and one parser. Add **bound parameters** (`$name` and positional `$1`, values typed as in §3) so no caller has to build SQL strings from user input. The server's `/api/v1/sql` gets them too, and the DB-API `paramstyle` later maps onto them. It keeps the `regex-lite` dependency it has now, which stays out of `tritan` itself. **Done (2026-12-30):** `tritan-sql` (crate root = the SQL/InfluxQL compiler, with `lp` and `timefmt`); `Params` binds `$1`/`$name` as literal tokens that only constant positions accept, so a value can never become query text; the server takes InfluxDB-style `params` (JSON object or array) on every query endpoint.
2. **Directory lock.** Today nothing stops two processes from opening one directory. Bindings make that likely: Jupyter kernels re-run cells, and test runners fork. Add an exclusive `flock` (`fcntl` on Linux and macOS) on a `LOCK` file at open, held until close, with `Error::Locked`. **Done (2026-12-30):** `std::fs::File::try_lock` (flock on Unix, LockFileEx on Windows) through `Io::try_lock`; the owner raised the MSRV to 1.89 for it rather than add a dependency.
3. **Arrow C Data Interface export** of `RecordBatch` (`ArrowSchema`, `ArrowArray`, `ArrowArrayStream`), hand-written like the IPC writer and behind a `tritan` feature. Python capsules use it, and so could future C or Go users. The server's IPC writer should share its type mapping. **Decision (owner, 2026-12-30): moved out of M5 into the bindings.** The core crates stay free of `unsafe`. `tritan-py` uses PyO3 with the `arrow` crate's FFI, a binding-only dependency that never reaches a core crate. `tritan-node` takes Arrow IPC bytes, which the server's writer already produces.
4. **Columnar write path.** `Writer::append_columns(table, tags_cols, ts, field_cols)` takes column slices, so bulk writes from DataFrames or Arrow never build a `Vec<Option<Value>>` per row. **Done (2026-12-30):** `ColumnSlice` + `FieldColumn` (borrowed slices, optional validity), checked before buffering; 65M rows/s buffered against 10M through `append`.

Streaming `Rows` (already in M5) completes the set.

## 7. Packaging and release
- **Python:** maturin; `abi3-py310` wheels (one per platform covers CPython 3.10+), plus **version-specific `cp314t` wheels for free-threaded 3.14**, because abi3 does not cover free-threaded builds until the `abi3t` stable ABI (PEP 803, targeting 3.15). Wheels: manylinux_2_28 and musllinux_1_2 for x86_64 and aarch64, and macOS x86_64 and arm64. An sdist builds with a Rust toolchain. Optional extras: `tritandb[pandas]`, `[polars]`, `[arrow]`. Publish with PyPI Trusted Publishing (OIDC) and attestations.
- **Node:** napi-rs v3; one npm package per platform (`@tritandb/linux-x64-gnu`, `-musl`, `linux-arm64-*`, `darwin-x64`, `darwin-arm64`) as `optionalDependencies` of `tritandb`, with Node-API ≥ 8. Publish with npm provenance.
- **Windows** follows the project's "Linux and macOS first" rule and is added on demand.
- **Versioning:** binding versions equal the `tritan` crate version. While the version is 0.x, breaking changes are allowed in minor releases and are listed in a changelog.

## 8. Testing (the M5b gate, made concrete)
- **One conformance suite for all three languages.** Cases live in YAML or JSON (data, operation, expected Arrow result), and runners in Rust, Python and Node must produce identical results. This keeps the three APIs from drifting apart.
- **Property tests** for timestamp and value conversion at the edges: naive datetimes, i64 extremes, NaN and −0.0, `bigint` vs `number`, and time zones.
- **Zero-copy checks:** buffer addresses for Python capsules and Node typed arrays; allocation counts for bulk writes.
- **Overhead benchmarks** against the Rust API on M4's cold-query and ingest examples. Target: within 10% on bulk paths. Point-by-point appends are expected to be slower and are reported, not gated.
- **Leak and lifetime tests:** results outliving `close()`, a writer dropped mid-transaction, GC under load (Python `tracemalloc`, Node `--expose-gc`).

## 9. Decisions (owner, 2026-12-29)
| # | Question | Decision |
|---|---|---|
| 1 | Package names | **`tritandb`** on PyPI (import `tritan`) and npm, with the `@tritandb/*` npm scope for the per-platform binary packages |
| 2 | Do results outlive `close()`? | **Yes.** Results own their buffers, so they stay valid after the database is closed |
| 3 | DB-API 2.0 module | **Next bindings version**, not v1. v1 keeps it cheap to add (PEP 249 error parents, bound parameters); see §10 |
| 4 | Node synchronous variants (`querySync`, …) | **Next bindings version**, not v1; see §10 |

## 10. Marked for the next bindings version
### 10.1 `tritan.dbapi` (PEP 249)
**What it unlocks.** Tools that take a "DB-API connection" or need a SQLAlchemy dialect built on one:
- `pandas.read_sql`: it accepts any DB-API connection with a warning, and warning-free through SQLAlchemy.
- JupySQL `%sql` magic, Apache Superset, dbt adapters (dbt-duckdb is built on DuckDB's DB-API), and data-quality tools.

Most of these need a **SQLAlchemy dialect** too, which is a separate piece of work: type mapping, reflection of tables and columns, and SQL compilation for our dialect.

**How TritanDB fits PEP 249, and what each mismatch costs:**

| PEP 249 requirement | TritanDB reality | Implication |
|---|---|---|
| `connect()`, `Connection`, `Cursor`, `execute`, `fetchone/many/all` | Arrow results, one-shot stream | Cursor wraps a `Result`; row fetches convert per batch. Row access is slower than Arrow, so add DuckDB-style `fetch_arrow_table()` / `fetch_df()` extensions for the fast path |
| `commit()` / `rollback()` on the connection | SQL is read-only; writes go through `Writer` | `commit()` is a no-op and `rollback()` does nothing, which is allowed. If SQL `INSERT` is added later, they would wrap a `Writer` |
| `paramstyle` | Bound `$name` parameters (v1, §6) | Declare `paramstyle = "named"` with a `:name` → `$name` rewrite, or `"numeric"`. This is why parameters are in v1 |
| `cursor.description` with type codes, plus `STRING`, `NUMBER`, `DATETIME` type objects | Four field types plus tags and time | Small and mechanical: map `str`/tags → `STRING`, `f64`/`i64` → `NUMBER`, time → `DATETIME`, `bool` → `NUMBER` |
| Exception hierarchy (`Error`, `DatabaseError`, `ProgrammingError`, `OperationalError`, `InternalError`, …) | Our own classes | **Already handled in v1:** our classes inherit the PEP 249 ones (§3), so no exception changes later |
| `threadsafety` | `Db` is `Send + Sync` | Declare level 2: threads may share the module and connections, not cursors |
| `rowcount`, `lastrowid` | Not meaningful for a read-only TSDB | `rowcount = -1` while streaming; `lastrowid = None` (both allowed) |

**Cost estimate:** the DB-API module alone is small, a few hundred lines of Python over the v1 API with no Rust changes. A SQLAlchemy dialect is larger, and only worth building when a specific tool (likely Superset or JupySQL) is wanted.

**Alternatives:** ADBC through Flight SQL (M7) serves BI tools and Arrow-native clients over the network; `adbc-driver-flightsql` already ships a DB-API layer. An in-process DB-API is still worth having for notebooks and scripts that want no server.

**Gate:** pass a PEP 249 compliance suite (for example, the `dbapi20.py` tests, adapted for read-only SQL), and a `pandas.read_sql` round trip.

### 10.2 Node synchronous variants
**What it unlocks.** Scripts, CLIs, tests and serverless handlers that prefer straight-line code, in the style of better-sqlite3 and `node:sqlite`. Synchronous calls are also faster for tiny queries, because nothing is scheduled on the thread pool.

**Implications:**
- A sync call blocks the event loop for its whole run, so it is only safe for small queries and in processes without other I/O. The docs must say so, and the names must be explicit (`querySync`, `sqlSync`, `commitSync`), as in Node's own `fs` API.
- A blocked thread cannot react to an `AbortSignal`, so sync calls cannot be cancelled. A `timeout` option could instead use the Rust cancel hook.
- A sync commit under `sync: "always"` waits for an fsync on the main thread.
- Since every `AsyncTask` already wraps a synchronous Rust call, the Rust side is mostly done; the cost is a larger API surface, `.d.ts` file and test matrix.

**Gate:** the conformance suite (§8) runs in sync mode too, and a benchmark shows the gain for small queries (to justify the extra API).

## 11. Progress: Python v1 slice (2026-12-30)
`crates/tritan-py` (branch `rebuild/m5b`). It is built by maturin and kept out of the Cargo workspace, so the core's tests, cross builds and `cargo publish` need no Python. It has its own lock file and an unwinding release profile.

**Built:**
- `connect`, with one shared handle per directory and process (a registry of weak handles), and the precision check.
- The §3 error classes, with their PEP 249 parents.
- `Db`: tables, series, `writer()`, `write` (Arrow in), `write_lp`, `sql` (bound parameters), `query` (builder), `latest`, plus the admin calls.
- `Writer` as a context manager.
- `Result`:
  - exports `__arrow_c_stream__` and `__arrow_c_schema__`;
  - converts with `to_arrow`, `to_pandas`, `to_polars` and `fetchall`;
  - has `len()` and `columns`;
  - stays readable after `close()`.
- `.pyi` stubs and `py.typed`.

**Behaviour:**
- Every call releases the GIL, and panics become `InternalError`.
- Queries check for Ctrl-C through `query_with`: every 64 cancel-hook calls, they take the GIL briefly.
- The Arrow C Data Interface comes from `arrow-array`'s FFI (DEPENDENCIES.md). The one `unsafe` block imports a caller's stream.
- `Db.write` hands 64-bit numeric columns without nulls to `append_columns` as borrowed slices. Narrower integers and `float32` are widened, and booleans are unpacked.

**Departures from §3 and §4, and why:**
- **Tag columns are `utf8`, not dictionary-encoded.** This matches the server's Arrow output byte for byte, as §3 also asks; the two requirements conflicted. Dictionary encoding can come later, as an option.
- **Iterating a `Result` yields rows (tuples), not batches.** That works without pyarrow and behaves like a DB-API cursor. Batch iteration is one `pyarrow.RecordBatchReader.from_stream(r)` away.
- **Builder aggregates over the whole range have no time column.** The engine reports the start of the range there, which is `i64::MIN` when the range is unbounded. SQL `SELECT avg(x) FROM t` has no time column either.
- **No `read_only` option yet**, because the engine has no read-only open.
- `write_lp` defaults to nanosecond timestamps, as in InfluxDB.
- `numpy.datetime64` is taken as UTC.

**Tests:**
- 36 `unittest` cases.
- One of them is the Arrow round trip `Result` → C stream → `Db.write`, which exercises export and import through the C Data Interface without pyarrow.
- Another opens the directory from a second process and expects a lock error.
- Tests that need pyarrow, pandas or Polars skip when those packages are missing.
- CI runs the suite on Linux and macOS with Python 3.10 and 3.14, first without them and then with them. Python 3.10 gets older pyarrow and pandas releases (pandas 3 needs 3.11), so both old and new versions are covered. Local run: pyarrow 27.0, pandas 3.1, Polars 2.2.
- **Zero copy, verified:** the test `test_results_reach_pyarrow_without_a_copy` compares each column's data-buffer address in Rust (`Result._value_addresses()`, a test hook) with the address pyarrow reports after importing the stream. They are equal for time, tag (offsets), float and integer columns.

**Overhead against Rust** (our measurements, Apple M-series, ARM, 2026-12-30). Harness: `crates/tritan-py/bench/overhead.py` against `examples/bulk_ingest` and `examples/cold_query`, on 50 series × 2 days at 1 s (8.64M rows).

| Path | Rust (`panic = "abort"`) | Rust (`unwind`) | Python | Overhead |
|---|---|---|---|---|
| Bulk ingest, chunks of 100k rows, one commit each | 7.1–7.6 M rows/s | 6.8–7.0 M rows/s | 6.2–6.5 M rows/s | **7–9%** against the like-for-like `unwind` build; 12–15% against `abort` |
| Cold raw 1 h (3,600 rows), p50 | 53–63 µs | — | 120–160 µs | +60–100 µs |
| Cold 1-min buckets (60 rows), p50 | 94–98 µs | — | 126–176 µs | +30–80 µs |
| Cold whole-hour aggregate (1 row), p50 | 38–40 µs | — | 70–117 µs | +30–80 µs |

- **Ingest: the 10% target is met.** The binding's own work is small: reading the Arrow stream and converting columns take 22 ms of the 1.33 s, about 1.6%.
  - Most of the remaining gap is unwinding. The same Rust program built with `panic = "unwind"` is about 7% slower than with `abort`.
  - The binding keeps unwinding on purpose: with `abort`, any panic would kill the Python process. That is the price of principle 5 (panics never cross FFI).
- **Queries: about 30 µs fixed, plus a cost per row.** The per-row part is building the Arrow result.
  - Copying whole runs of rows as slices took that build from 55 to 34 µs for 3,600 rows × 5 columns. Most of what is left is copying the tag string into each row.
  - Dictionary-encoded tag columns would remove that copy, but the server's Arrow output (§3) uses plain strings.
  - Query times are noisy on this machine: the same Rust example varies by up to 20% between runs. Pinned runs come with the benchmark environment ([[benchmark-environment]]).

**Released (2026-12-30): `tritandb` 0.2.1 on PyPI** (https://pypi.org/p/tritandb), along with the crates at 0.2.1. One `v*` tag publishes both.
- `python.yml` builds and tests every wheel through `python-wheels.yml`, then uploads to TestPyPI and then PyPI. Each upload uses trusted publishing, with signed provenance, behind an environment approval.
- Checked after the release: `pip install tritandb` in a fresh environment passes the test suite, with and without the pandas and Polars extras.

**Conformance suite (2026-12-30), §8 made concrete:** `conformance/cases/*.json`, format in `conformance/README.md`.
- 50 cases in 6 files:
  - SQL with named and positional parameters, including an injection attempt;
  - every builder step, and `latest`;
  - writes: type conflicts, atomic line protocol, unit conversion, i64 extremes;
  - edge values: NaN, ±∞, −0.0, Unicode, escaped tags;
  - fills, time-weighted average, M4 and SMA, with expected values worked by hand from the engine's documented semantics;
  - a nanosecond database.
- Runners: Rust (`crates/tritan-server/tests/conformance.rs`, in `cargo test`) and Python (`tests/test_conformance.py`, through pyarrow, so Arrow types are checked too). Both pass; a broken expectation fails both (checked by mutating a copy).
- JSON, not YAML: the server's JSON reader serves the Rust runner, so no dependency was added.
- To keep the bindings from drifting, the logic they shared by copying moved into `tritan-sql`:
  - `table_info`;
  - `query_plan`, the builder's output layout;
  - `ingest::write_lp`, `ensure_schema` and related helpers.

  Python, Node and the Rust runner now call one copy.
- `latest` returns each field's last value per series (`last(field)` columns, no time column), as `Query::latest` defines it. The cases pin that down.

**M5b gate (Python): met.**
- Wheels are built and tested in CI (`python-wheels.yml`): abi3 for manylinux_2_28 and musllinux_1_2 on x86_64 and aarch64, macOS arm64 and x86_64, `cp314t` for Linux x86_64 and aarch64 and macOS arm64, and an sdist that builds outside the repository. Each wheel runs the test suite after it is installed.
- Free-threaded stress: the tests below passed in CI on the `cp314t` wheels (first run 2026-12-31). No free-threaded interpreter has run them locally.
- Released: 0.2.1 (2026-12-30) and 0.2.2 (2026-12-31) on PyPI, with provenance.

**Lifetime, leak and thread tests (2026-12-30), `tests/test_lifetime.py`, 15 cases:**
- **Lifetimes:**
  - a writer dropped mid-transaction writes nothing;
  - a writer outliving `close()` fails with a `tritan.Error`, not a crash;
  - a live writer keeps the directory open, so reconnecting shares the handle;
  - an exported Arrow stream outlives both its `Result` and its database;
  - unconsumed capsules are released.
- **Leaks:** memory must stay within 24 MB while a workload runs 800 more rounds after warming up. Workloads: queries of every kind (including errors and never-consumed results), Arrow round trips, rolled-back and dropped writers, and open/close cycles.
  - Memory is read as current RSS on Linux and peak RSS on macOS.
  - Calibrated on 2026-12-30 (Apple M): the clean workload grew 1 MB; keeping one unconsumed 3,600-row result per round grew 66 MB and failed.
- **Threads:**
  - 8 writer threads commit while 3 readers query; readers never see part of a commit, and every row arrives;
  - one writer shared by 8 threads;
  - one result raced by 8 threads: exactly one consumes it;
  - connect/close races;
  - on free-threaded builds, the GIL stays off under that load.
- Found on the way: `SELECT count(v)` on a table with no series returns no row, not a row with 0. With no series there is no group. SQL databases return 0, so this is worth revisiting in the engine.

## 12. Progress: Node v1 slice (2026-12-30)
`crates/tritan-node` (branch `rebuild/m5b`). Like the Python binding, it sits outside the Cargo workspace, with its own lock file. It has two layers:
- **The native core (Rust, napi-rs 3):** `open`, `NativeDb`, `NativeWriter` and `NativeResult`.
  - Every call that touches disk or runs a query is an `AsyncTask` on the libuv pool.
  - Panics become `TRITAN_INTERNAL`.
- **The public API (`index.js`, plus `index.mjs` and `index.d.ts`):**
  - `open`, `Db`, `Writer`, `transaction(fn)`, the `Query` builder and its aggregates, `Result`, `TritanError` and `AbortError`;
  - time and duration conversion;
  - `Symbol.asyncDispose`.
- A local build needs only cargo (`scripts/build.mjs`); `native.js` loads a local build or the platform package.

**Shared with Python, by moving it into `tritan-sql`:**
- `handle::connect`: one handle per directory and process. Worker threads share it too, because the registry is process-wide.
- `table_info`, `query_plan`, and `ingest::write_lp` / `ensure_schema`.
- The builder travels as the conformance suite's JSON steps. One Rust function maps them to a `Query`.

**Departures from §5, and why:**
- **Error codes travel as a message prefix** (`"TRITAN_SQL: ..."`). The JS layer turns the prefix into `err.code`, because an `AsyncTask` can reject only with napi's own statuses.
- **Arrow in reads only what the server's IPC writer writes:** int64, float64, bool, utf8 and UTC timestamps, without compression or dictionaries. This reuses `tritan-server`'s reader instead of adding `arrow-ipc` and `flatbuffers`. A general reader is the next step if apache-arrow users need other types.
- **Columnar writes also take plain objects of columns** (typed arrays or arrays, nulls allowed), so writing needs no Arrow.
- **Results can be read any number of times** (rows, columns, IPC), unlike Python's one-shot stream. Node has no consuming protocol to honour.
  - `getColumns()` gives `BigInt64Array` and `Float64Array` over Rust memory (`napi` external buffers), plus a separate `getNulls()`.
  - `getRows()` gives Dates, which are millisecond-precise; `getColumns()` keeps exact units.
- **No `stream()` yet:** results come whole, as in Python.

**Strings cross dictionary-encoded** in both directions: each distinct value once, plus `Uint32Array` codes. Writes encode every string column in JS; results encode tag columns.
- On ingest this took Node from 4.51 to 5.92 M rows/s: 100k-row chunks had paid one JS-to-Rust string conversion per row.

**Cancellation:**
- `AbortSignal` sets a flag that the query's cancel hook polls between series.
- A signal that has already aborted rejects before the query starts.
- Measured: 20 of 20 queries aborted about 2.3 ms after the signal, against 41 ms for the full query (1M rows, 5,000 series).

**Tests (`node --test test/`, 81):**
- The 50 conformance cases through the public API, builder included. The runner parses the cases with `JSON.parse`'s source text, so `1` arrives as an i64 bigint and `1.0` as an f64, as the format requires. Mutating a case fails the runner.
- 24 API tests:
  - handles, precision, and a lock against another process;
  - transactions and rollbacks;
  - time forms, and safe-integer coercion into i64 fields;
  - columnar and IPC writes, and line protocol;
  - parameters, including Dates;
  - error codes and aborts;
  - result forms after `close()`;
  - 64 concurrent queries;
  - 4 worker threads writing through the shared handle.
- CI: Linux on Node 22, 24 and 26, macOS on 24, and the MSRV check.

**Overhead against Rust** (our measurements, Apple M, 2026-12-30). Same data and queries as §11: `bench/overhead.mjs` against `bulk_ingest` and `cold_query 50 2 1`.

| Path | Rust | Node | Python (§11) |
|---|---|---|---|
| Bulk ingest, 100k-row chunks | 7.36 M rows/s (`abort`); about 6.9 (`unwind`) | 6.13–6.16 M rows/s | 6.2–6.5 M rows/s |
| Cold raw 1 h (3,600 rows), p50 | 50 µs | 190–220 µs | 120–160 µs |
| Cold 1-min buckets (60 rows), p50 | 97 µs | 150–220 µs | 126–176 µs |
| Cold whole-hour aggregate, p50 | 43 µs | 90–110 µs | 70–117 µs |

- Ingest is about 11% behind the like-for-like `unwind` build, level with Python, and just over the 10% target.
  - The JS-side dictionary encoding of the tag column costs about 115 ms of the 1.4 s, roughly 8%.
  - Converting a column in one pass, with nulls found during that pass, gained 4% (5.92 to 6.15 M rows/s, 2026-12-31).
- Queries carry about 50 µs of fixed cost (scheduling on the libuv pool and settling the Promise) plus building the columns.

**Leak and lifetime tests (2026-12-31), `test/lifetime.test.mjs`:**
- Lifetimes:
  - a writer dropped mid-transaction writes nothing;
  - a writer outliving `close()` rejects cleanly;
  - results, and typed arrays taken from them, outlive the result and the database.
- Leaks: RSS must stay within 24 MB over 800 rounds after warming up, under `--expose-gc`. Workloads: every result form, aborted and failing queries, rolled-back and dropped writers, columnar and IPC writes, and open/close cycles.
- Calibrated: the clean loop grew 0.3 MB; keeping one 3,600-row result per round grew 242 MB.

**npm packaging, built and tested in CI (`node-packages.yml`, 2026-12-31), not published:**
- `scripts/package.mjs` makes `@tritandb/<platform>` packages (npm `os`, `cpu` and `libc` fields) and `tritandb` with all of them as optional dependencies.
- Builds:
  - glibc x64 and arm64 in the `manylinux_2_28` images, with a check that no symbol needs glibc newer than 2.28;
  - musl x64 and arm64 in `node:22-alpine`;
  - macOS arm64 and x64 natively.
- Each job installs the tarballs into a fresh project and runs the whole suite against the installed package (`TRITAN_NODE_PACKAGE=tritandb`).
- Checked locally on macOS arm64: 88 of 88 pass from the installed tarballs.

**Type checks and zero copy (2026-12-31):**
- `npx tsc -p .` (TypeScript 7.1, `strict`, `noEmit`) checks `index.d.ts` against `examples/quickstart.mts`; Node 24+ also runs the example. Python's stubs pass `mypy --strict` against `examples/quickstart.py`. Both run in CI.
- Zero copy is now tested, as in Python: `Result._valueAddresses()` compares where Rust built each column's values with where the JavaScript typed array keeps them. They match for times, f64, i64 and booleans. Mutation check: handing JavaScript a copy of the f64 values fails the test ("f was copied").

**M5b gate (Node): met (2026-12-31).**
- Released on npm: `tritandb` and six `@tritandb/<platform>` packages. 0.2.1 was published by hand from the CI-built tarballs, because npm can only attach a trusted publisher to a package that already exists. 0.2.2 was published from CI (`npm.yml`) by trusted publishing, with SLSA provenance, behind the `npm` environment (owner approval; branch `master` and tags `v*`). Token publishing is disallowed on the packages.
- A clean `npm install tritandb@0.2.2` on macOS arm64 installs only the matching platform package and runs queries.
- Lessons from the first publish:
  - `npm publish dir/file.tgz` reads `dir/file` as a GitHub `owner/repo`; pass `./dir/file.tgz`.
  - In a GitHub expression, `cond && '' || 'x'` is always `'x'` (the empty string is falsy). `npm.yml` first decided "dry run unless tag" that way, so the v0.2.2 tag run published nothing; it now decides in shell, and a manual run with `publish` ticked publishes from `master`.
  - A new package first shows a `0.0.0-stage` placeholder while npm processes it; the real version appears within about a minute.
  - A new trusted-publisher configuration expires if no publish uses it within 2 days.
- Found on the way, in CI: a connect racing a close of the same directory could fail with `Locked` (both bindings). Fixed in `tritan-sql::handle`: every open and close happens under the registry lock, and a connect waits for a closing handle.

**Left for later (not gating):**
- The last point of Node ingest overhead (11% against the 10% target).
- A general Arrow IPC reader for `db.write` (today: int64, float64, bool, utf8 and UTC timestamps).
- `SELECT count(v)` on a table with no series returns no row (see the Python notes above).

## Relevance to a lightweight TSDB
- **Adopt:** Arrow-first results (the PyCapsule protocol in Python), columnar bulk writes, transactions as context managers or callbacks, and typed stubs.
- **Adapt:** DuckDB's connection-and-relation style, cut down to a one-shot result stream, because we have no lazy relational algebra to expose.
- **Defer:** an in-process DB-API 2.0 and Node synchronous calls (next bindings version, §10).
- **Avoid:** hard dependencies on pyarrow or pandas, per-row FFI in bulk paths, and synchronous blocking calls on Node's event loop.

## See also
[[rebuild-plan]] · [[query-wire-format-recommendation]] · [[query-wire-formats]] · [[ingestion-protocols]] · [[duckdb]] · [[chdb]] · [[arrow-flight]]

## References
- Arrow PyCapsule interface (experimental status, `__arrow_c_stream__`, `requested_schema`): https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html
- PEP 249 (DB-API 2.0): https://peps.python.org/pep-0249/
- PEP 803 (`abi3t`, the stable ABI for free-threaded builds, targeting 3.15): https://peps.python.org/pep-0803/
- PyO3 free-threading guide (thread-safe by default since 0.28): https://docs.rs/crate/pyo3/0.29.2/source/guide/src/free-threading.md
- napi-rs v3 announcement (July 2025): https://napi.rs/blog/announce-v3 ; `AsyncTask` with `AbortSignal`: https://napi.rs/docs/concepts/async-task
- DuckDB Node Neo client: https://duckdb.org/docs/stable/clients/node_neo/overview
- QuestDB Python client (`Sender.row`, `Sender.dataframe`): https://py-questdb-client.readthedocs.io/
