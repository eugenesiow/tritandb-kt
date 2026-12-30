# tritandb (Python)

TritanDB embedded in Python, in the way DuckDB and SQLite are used: no server, one directory on
disk. The package is `tritandb` and you import it as `tritan`.

```sh
pip install tritandb
```

Wheels are available for:
- CPython 3.10 and later, on Linux (glibc and musl, x86_64 and aarch64) and macOS (arm64 and
  x86_64);
- free-threaded CPython 3.14.

On other platforms, pip builds from the sdist, which needs Rust 1.89 or later.

> **Status: early (0.2.x).** The API follows
> [the bindings design](https://github.com/eugenesiow/tritandb-kt/blob/master/wiki/synthesis/language-bindings-api.md),
> and can still change in minor releases.

```python
import tritan
from datetime import datetime, timezone

with tritan.connect("data/", precision="ms") as db:
    db.create_table("weather", {"temp": "f64", "wind": "f64"})

    # Point by point: commits on success, rolls back on an exception.
    with db.writer() as w:
        w.append("weather", {"station": "KLAS"},
                 time=datetime(2026, 1, 1, tzinfo=timezone.utc),
                 fields={"temp": 23.4, "wind": 5.1})

    # Columnar: anything with __arrow_c_stream__ (pyarrow, Polars, pandas 2.2+, DuckDB).
    db.write("weather", df, tags=["station"], time="ts")

    # Line protocol.
    db.write_lp("weather,station=KSFO temp=18.2,wind=9.0 1767225600000000000")

    # SQL with bound parameters ...
    r = db.sql("SELECT time_bucket(INTERVAL '1 hour', time) AS t, station, avg(temp) "
               "FROM weather WHERE station = $station GROUP BY t, station",
               {"station": "KLAS"})
    # ... or the query builder.
    r = db.query(tritan.Query("weather").where(station="KLAS")
                 .bucket("1h", tritan.avg("temp"), tritan.max("wind")).fill("linear"))

    r.to_pandas()    # or to_arrow(), to_polars(), fetchall(), polars.DataFrame(r)
```

- **Results are Arrow.** A result implements the Arrow PyCapsule stream protocol, so pyarrow,
  pandas and Polars take it without a copy.
  - It is a one-shot stream: converting or iterating consumes it.
  - `len(r)` and `r.columns` work before it is consumed.
  - Results stay readable after the database is closed.
- **Timestamps.**
  - Inputs accepted: integers in the database's unit, time-zone-aware `datetime`,
    `pandas.Timestamp`, `numpy.datetime64` (taken as UTC), and RFC 3339 strings.
  - Naive datetimes are refused.
  - Outputs are UTC.
- **Threads.** A `Db` can be shared across threads. Every call releases the GIL, so queries
  run in parallel. Use one `Writer` per thread.
- **One handle per directory.**
  - Calling `connect` twice on the same path, in one process, returns the same database.
  - Another process opening it gets `tritan.LockedError`.
- **Errors.** Every error inherits from `tritan.Error`, which follows PEP 249:
  - `InvalidError`, and its subclass `SqlError`
  - `IoError`, `CorruptError`, `LockedError`
  - `PoisonedError`: reopen the database
  - `InternalError`: a bug; please report it
- **Optional extras:** `tritandb[arrow]`, `[pandas]` and `[polars]`. The core package has no
  Python dependencies.

## Building from source

You need a Rust toolchain (1.89 or later) and Python 3.10 or later.

```sh
cd crates/tritan-py
python -m venv .venv && . .venv/bin/activate
pip install maturin
maturin develop --release
python -m unittest discover -s tests
pip install pyarrow pandas polars    # optional: also runs the interop and zero-copy tests
python -m unittest discover -s tests
```
