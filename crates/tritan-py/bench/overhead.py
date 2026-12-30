"""Binding overhead: the Python API against the Rust API on the M4 benchmarks.

    python bench/overhead.py [series] [days] [interval_s] [chunk_rows]

Compare with (same arguments):

    cargo run --release -p tritan --example bulk_ingest  [series] [days] [interval_s] [chunk_rows]
    cargo run --release -p tritan --example cold_query   [series] [days] [interval_s]

- Ingest: the same generated rows as bulk_ingest.rs, written with Db.write from a pyarrow table
  in chunks (one commit each), against Writer::append_columns.
- Cold queries: cold_query.rs's three queries (each trial reopens the database, so the block
  cache is cold), through Db.query. The Python times include building the Arrow result and
  handing it to pyarrow, which the Rust example does not do.

Needs numpy and pyarrow. Build the binding with `maturin develop --release` first.
"""

import shutil
import sys
import tempfile
import time

import numpy as np
import pyarrow as pa

import tritan

T0 = 20_815 * 86_400_000
HOUR = 3_600_000


def main():
    args = [int(a) for a in sys.argv[1:]]
    series, days, step_s, chunk = (args + [50, 2, 1, 100_000][len(args):])[:4]
    step = step_s * 1000
    points = days * 86_400_000 // step
    n = series * points

    # Same formulas as bulk_ingest.rs.
    i = np.arange(n, dtype=np.int64)
    p, s = i // series, i % series
    hosts = np.array([f"h{k:04}" for k in range(series)], dtype=object)
    table = pa.table({
        "time": T0 + p * step + (i * 31) % 1000,
        "host": pa.array(hosts[s], pa.string()),
        "temp": ((i * 7919) % 400) / 10.0,
        "hum": ((i * 104_729) % 1000) / 10.0,
        "count": p,
    })

    d = tempfile.mkdtemp(prefix="tritan-py-bench-")
    try:
        with tritan.connect(d, precision="ms", sync="never") as db:
            db.create_table("m", {"temp": "f64", "hum": "f64", "count": "i64"})
            t = time.perf_counter()
            for lo in range(0, n, chunk):
                db.write("m", table.slice(lo, chunk), tags=["host"])
            secs = time.perf_counter() - t
        print(f"python Db.write:     {n} rows x 3 fields in {secs:.2f} s = "
              f"{n / secs / 1e6:.2f} M rows/s (chunks of {chunk})")

        queries = [
            ("raw 1 h, all fields", lambda h, t0: tritan.Query("m").where(host=h).time(t0, t0 + HOUR)),
            ("1 h in 1-min buckets: avg, max, count", lambda h, t0: (
                tritan.Query("m").where(host=h).time(t0, t0 + HOUR)
                .bucket("1m", tritan.avg("temp"), tritan.max("hum"), tritan.count("count")))),
            ("1 h aggregate: avg, min, max, time-weighted avg", lambda h, t0: (
                tritan.Query("m").where(host=h).time(t0, t0 + HOUR)
                .aggregate(tritan.avg("temp"), tritan.min("temp"), tritan.max("temp"),
                           tritan.time_weighted_avg("temp")))),
        ]
        print(f"{'query (cold block cache)':<46} {'p50 µs':>9} {'p99 µs':>9} {'max µs':>9} {'rows':>7}")
        for name, make in queries:
            times, rows = [], 0
            for trial in range(50):
                db = tritan.connect(d)
                host = f"h{(trial * 37) % series:04}"
                start = T0 + ((trial * 7919) % (days * 24 - 1)) * HOUR
                q = make(host, start)
                t = time.perf_counter()
                out = db.query(q).to_arrow()
                times.append((time.perf_counter() - t) * 1e6)
                rows = out.num_rows
                db.close()
            times.sort()
            pct = lambda f: times[int((len(times) - 1) * f)]  # noqa: E731
            print(f"{name:<46} {pct(0.5):>9.0f} {pct(0.99):>9.0f} {times[-1]:>9.0f} {rows:>7}")
    finally:
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    main()
