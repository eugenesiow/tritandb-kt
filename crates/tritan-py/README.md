# tritandb for Python

TritanDB is an embedded time-series database. It runs inside your Python process, with no
server, and keeps its data in one directory. Install `tritandb` and import `tritan`.

```sh
pip install tritandb
```

Wheels are available for CPython 3.10+ on Linux (glibc and musl, x86_64 and aarch64) and macOS
(arm64 and x86_64), and for free-threaded CPython 3.14. Other platforms build from source,
which needs Rust 1.89 or later.

**Documentation:** [tritandb.com/docs/python](https://tritandb.com/docs/python/)

The API may still change in 0.x minor releases.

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

    # Columnar, from pyarrow, Polars, pandas 2.2+ or DuckDB.
    db.write("weather", df, tags=["station"], time="ts")

    # Line protocol.
    db.write_lp("weather,station=KSFO temp=18.2,wind=9.0 1767225600000000000")

    # SQL with bound parameters
    r = db.sql("SELECT time_bucket(INTERVAL '1 hour', time) AS t, station, avg(temp) "
               "FROM weather WHERE station = $station GROUP BY t, station",
               {"station": "KLAS"})
    # or the query builder.
    r = db.query(tritan.Query("weather").where(station="KLAS")
                 .bucket("1h", tritan.avg("temp"), tritan.max("wind")).fill("linear"))

    r.to_pandas()    # or to_arrow(), to_polars(), fetchall(), polars.DataFrame(r)
```

## Notes

- **Results:** implements the Arrow protocol, so you can use pyarrow, pandas and Polars to
  process results. A result can be read once. `len(r)` and `r.columns` work before that, and
  results stay readable after the database is closed.
- **Timestamps:** pass integers in the database's unit, time-zone-aware `datetime`,
  `pandas.Timestamp`, `numpy.datetime64` (read as UTC) or RFC 3339 strings. Naive datetimes
  are rejected. Results are in UTC.
- **Threads:** share a `Db` across threads. Calls release the GIL, so queries run in
  parallel. Use one `Writer` per thread.
- **One handle per directory:** connecting to the same path twice in one process returns the
  same database. Another process gets `tritan.LockedError`.
- **Errors** inherit from `tritan.Error` and follow PEP 249: `InvalidError` (and `SqlError`),
  `IoError`, `CorruptError`, `LockedError`, `PoisonedError` (reopen the database) and
  `InternalError` (a bug: please report it).
- **Extras:** `tritandb[arrow]`, `tritandb[pandas]` and `tritandb[polars]`. The core package
  has no Python dependencies.

## Building from source

Needs Rust 1.89 or later and Python 3.10 or later.

```sh
cd crates/tritan-py
python -m venv .venv && . .venv/bin/activate
pip install maturin
maturin develop --release
python -m unittest discover -s tests
```
