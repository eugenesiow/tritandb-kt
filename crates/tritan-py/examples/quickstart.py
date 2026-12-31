"""A tour of the API, type-checked in CI (mypy --strict) and run there too.

    python examples/quickstart.py [directory]
"""

import datetime as dt
import shutil
import sys
import tempfile

import tritan

UTC = dt.timezone.utc


def main(path: str) -> None:
    with tritan.connect(path, precision="ms", sync="1s") as db:
        db.create_table("weather", {"temp": "f64", "wind": "f64", "gusts": "i64"})

        # Points, in a writer that commits on exit.
        with db.writer() as w:
            for m in range(60):
                w.append(
                    "weather",
                    {"station": "KLAS"},
                    time=dt.datetime(2026, 1, 1, 0, m, tzinfo=UTC),
                    fields={"temp": 20 + m / 10, "wind": float(m % 7), "gusts": m % 3},
                )
        n: int = db.write_lp("weather,station=KJFK temp=1.5,gusts=2i 1767225600000", precision="ms")
        print("line protocol points:", n)

        # SQL with parameters, and the builder.
        r: tritan.Result = db.sql(
            "SELECT time, station, temp FROM weather WHERE station = $s AND time >= $t "
            "ORDER BY time LIMIT 3",
            {"s": "KLAS", "t": dt.datetime(2026, 1, 1, 0, 30, tzinfo=UTC)},
        )
        print(r.columns, len(r))
        for row in r:
            print(row)

        q = (
            tritan.Query("weather")
            .where(station=["KLAS", "KJFK"])
            .time(dt.datetime(2026, 1, 1, tzinfo=UTC), dt.datetime(2026, 1, 1, 3, tzinfo=UTC))
            .bucket("15m", tritan.avg("temp"), tritan.max("wind"), tritan.count("wind"))
            .fill("null")
        )
        print(db.query(q).fetchall())
        print(db.latest("weather", ["temp"]).fetchall())

        # Errors follow PEP 249 and carry the engine's classes.
        try:
            db.sql("SELECT nope FROM weather")
        except tritan.SqlError as e:
            print("error:", type(e).__name__, e)

        print(db.tables(), db.table("weather"), db.series("weather"), db.stats())


if __name__ == "__main__":
    if len(sys.argv) > 1:
        main(sys.argv[1])
    else:
        d = tempfile.mkdtemp(prefix="tritandb-example-")
        try:
            main(d)
        finally:
            shutil.rmtree(d, ignore_errors=True)
