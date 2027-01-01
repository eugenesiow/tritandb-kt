"""Tests of the Python binding (unittest, no dependencies). Tests that need pyarrow, pandas or
Polars run only when those are installed."""

import datetime as dt
import importlib.util
import json
import subprocess
import sys
import sysconfig
import tempfile
import threading
import unittest

import tritan

UTC = dt.timezone.utc
T0 = dt.datetime(2026, 1, 1, tzinfo=UTC)
T0_MS = 1767225600000

HAVE_PYARROW = importlib.util.find_spec("pyarrow") is not None
HAVE_PANDAS = HAVE_PYARROW and importlib.util.find_spec("pandas") is not None
HAVE_POLARS = importlib.util.find_spec("polars") is not None

LP = "\n".join(
    f"weather,station={s} temp={20 + i}.5,wind={i}i,ok={'t' if i % 2 else 'f'} "
    f"{(T0_MS + i * 3_600_000) * 1_000_000}"
    for s in ("KLAS", "KSFO")
    for i in range(6)
)


class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.db = tritan.connect(self.dir, precision="ms")

    def tearDown(self):
        self.db.close()


class Connect(Base):
    def test_one_handle_per_directory(self):
        again = tritan.connect(self.dir)
        self.db.create_table("t", {"v": "f64"})
        self.assertEqual(again.tables(), ["t"])
        self.assertEqual(again.precision, "ms")

    def test_precision_must_match(self):
        with self.assertRaises(tritan.InvalidError):
            tritan.connect(self.dir, precision="ns")

    def test_reopen_after_close_keeps_data(self):
        self.db.write_lp(LP)
        self.db.close()
        with tritan.connect(self.dir) as db:
            self.assertEqual(len(db.sql("SELECT temp FROM weather")), 12)
        self.db = tritan.connect(self.dir)

    def test_dropped_handle_releases_the_directory(self):
        import gc

        d = tempfile.mkdtemp()
        db = tritan.connect(d)
        db.write_lp("m v=1 1")
        del db
        gc.collect()
        with tritan.connect(d) as again:
            self.assertEqual(len(again.sql("SELECT v FROM m")), 1)

    def test_closed_handle_refuses(self):
        self.db.close()
        with self.assertRaises(tritan.InvalidError):
            self.db.tables()
        self.db = tritan.connect(self.dir)

    def test_other_process_is_locked_out(self):
        code = (
            "import sys, tritan\n"
            "try:\n    tritan.connect(sys.argv[1])\nexcept tritan.LockedError:\n    sys.exit(3)\n"
        )
        rc = subprocess.run([sys.executable, "-c", code, self.dir]).returncode
        self.assertEqual(rc, 3)

    @unittest.skipUnless(sysconfig.get_config_var("Py_GIL_DISABLED"), "not a free-threaded build")
    def test_free_threaded_build_keeps_the_gil_off(self):
        # A module that does not declare free-threading support turns the GIL back on.
        self.assertFalse(sys._is_gil_enabled())

    def test_errors_follow_pep_249(self):
        self.assertTrue(issubclass(tritan.SqlError, tritan.InvalidError))
        self.assertTrue(issubclass(tritan.InvalidError, tritan.ProgrammingError))
        self.assertTrue(issubclass(tritan.LockedError, tritan.OperationalError))
        self.assertTrue(issubclass(tritan.OperationalError, tritan.DatabaseError))
        self.assertTrue(issubclass(tritan.DatabaseError, tritan.Error))

    def test_sync_options(self):
        for sync in ("always", "never", "250ms", dt.timedelta(seconds=1)):
            d = tempfile.mkdtemp()
            with tritan.connect(d, sync=sync) as db:
                db.write_lp("m v=1 1")
        with self.assertRaises(tritan.InvalidError):
            tritan.connect(tempfile.mkdtemp(), sync="sometimes")


class Writes(Base):
    def setUp(self):
        super().setUp()
        self.db.create_table("weather", {"temp": "f64", "wind": "i64", "ok": "bool", "note": "str"})

    def rows(self, sql="SELECT time, station, temp, wind, ok, note FROM weather ORDER BY time"):
        return self.db.sql(sql).fetchall()

    def test_writer_commits_on_exit(self):
        with self.db.writer() as w:
            w.append("weather", {"station": "KLAS"}, time=T0, fields={"temp": 1.5, "wind": 2})
            w.append("weather", {"station": "KLAS"}, time=T0_MS + 1000,
                     fields={"ok": True, "note": "hi"})
            self.assertEqual(len(w), 2)
        self.assertEqual(self.rows(), [
            (T0, "KLAS", 1.5, 2, None, None),
            (T0 + dt.timedelta(seconds=1), "KLAS", None, None, True, "hi"),
        ])

    def test_writer_rolls_back_on_exception(self):
        with self.assertRaises(RuntimeError):
            with self.db.writer() as w:
                w.append("weather", {"station": "KLAS"}, time=T0, fields={"temp": 1.0})
                raise RuntimeError("boom")
        self.assertEqual(self.rows(), [])

    def test_explicit_commit_and_rollback(self):
        w = self.db.writer()
        w.append("weather", time=T0, fields={"temp": 1.0})
        w.rollback()
        self.assertEqual(len(w), 0)
        w.append("weather", time=T0, fields={"temp": 2.0})
        w.commit()
        self.assertEqual(self.db.sql("SELECT temp FROM weather").fetchall(), [(2.0,)])

    def test_bad_points_are_refused(self):
        w = self.db.writer()
        with self.assertRaises(tritan.InvalidError):
            w.append("weather", time=T0, fields={"nope": 1.0})
        with self.assertRaises(tritan.InvalidError):
            w.append("weather", time=dt.datetime(2026, 1, 1), fields={"temp": 1.0})
        with self.assertRaises(tritan.InvalidError):
            w.append("weather", time=T0, fields={"wind": 2**63})
        with self.assertRaises(TypeError):
            w.append("weather", time=T0, fields={"temp": [1.0]})
        with self.assertRaises(TypeError):
            w.append("weather", {"station": 5}, time=T0, fields={"temp": 1.0})
        with self.assertRaises(tritan.InvalidError):
            w.append("missing", time=T0, fields={"temp": 1.0})

    def test_time_forms(self):
        tz = dt.timezone(dt.timedelta(hours=8))
        with self.db.writer() as w:
            w.append("weather", time=T0_MS, fields={"wind": 1})
            w.append("weather", time="2026-01-01T00:00:01Z", fields={"wind": 2})
            w.append("weather", time=dt.datetime(2026, 1, 1, 8, 0, 2, tzinfo=tz), fields={"wind": 3})
        got = [r[0] for r in self.db.sql("SELECT time, wind FROM weather ORDER BY time")]
        self.assertEqual(got, [T0 + dt.timedelta(seconds=s) for s in range(3)])

    def test_fields_added_after_the_writer_started(self):
        w = self.db.writer()
        w.append("weather", time=T0, fields={"temp": 1.0})
        self.db.add_fields("weather", {"gust": "f64"})
        w.append("weather", time=T0_MS + 1, fields={"gust": 3.0})
        w.commit()
        self.assertEqual(self.db.table("weather")["gust"], "f64")

    def test_line_protocol(self):
        self.assertEqual(self.db.write_lp(LP), 12)
        self.assertEqual(self.db.table("weather")["wind"], "i64")
        rows = self.db.sql("SELECT time, temp, wind, ok FROM weather WHERE station = 'KSFO' "
                           "ORDER BY time LIMIT 2").fetchall()
        self.assertEqual(rows, [(T0, 20.5, 0, False),
                                (T0 + dt.timedelta(hours=1), 21.5, 1, True)])

    def test_line_protocol_creates_tables_and_checks_types(self):
        self.db.write_lp("cpu,host=a usage=1.5,n=3i 1000", precision="s")
        self.assertEqual(self.db.table("cpu"), {"usage": "f64", "n": "i64"})
        self.assertEqual(self.db.sql("SELECT time FROM cpu").fetchall(),
                         [(dt.datetime(1970, 1, 1, 0, 16, 40, tzinfo=UTC),)])
        with self.assertRaises(tritan.InvalidError):
            self.db.write_lp("cpu,host=a usage=1i 2000", precision="s")
        with self.assertRaises(tritan.InvalidError):
            self.db.write_lp("cpu,host=a usage=1.0,usage2=1 2000\ncpu usage2=\"x\" 3")
        with self.assertRaises(tritan.InvalidError):
            self.db.write_lp("not line protocol")
        # Nothing of a refused request is written.
        self.assertEqual(len(self.db.sql("SELECT usage FROM cpu")), 1)


class Queries(Base):
    def setUp(self):
        super().setUp()
        self.db.write_lp(LP)

    def test_bound_parameters(self):
        named = self.db.sql("SELECT temp FROM weather WHERE station = $s AND temp > $t",
                            {"s": "KLAS", "t": 23.0}).fetchall()
        self.assertEqual(named, [(23.5,), (24.5,), (25.5,)])
        positional = self.db.sql("SELECT temp FROM weather WHERE station = $1 AND time >= $2",
                                 ("KSFO", T0 + dt.timedelta(hours=4))).fetchall()
        self.assertEqual(positional, [(24.5,), (25.5,)])

    def test_parameters_are_never_query_text(self):
        evil = "KLAS' OR station = 'KSFO"
        self.assertEqual(len(self.db.sql("SELECT temp FROM weather WHERE station = $1", [evil])), 0)
        with self.assertRaises(tritan.SqlError):
            self.db.sql("SELECT temp FROM weather WHERE station = $1", [])
        with self.assertRaises(TypeError):
            self.db.sql("SELECT temp FROM weather WHERE station = $1", "KLAS")

    def test_sql_errors(self):
        with self.assertRaises(tritan.SqlError):
            self.db.sql("SELEC temp FROM weather")
        with self.assertRaises(tritan.SqlError):
            self.db.sql("SELECT temp FROM nowhere")

    def test_builder_buckets_and_groups(self):
        q = (tritan.Query("weather").where(station="KLAS").time(T0, T0 + dt.timedelta(hours=4))
             .bucket("2h", tritan.avg("temp"), tritan.max("wind"), tritan.count("ok")))
        r = self.db.query(q)
        self.assertEqual(r.columns, ["time", "station", "avg(temp)", "max(wind)", "count(ok)"])
        self.assertEqual(r.fetchall(), [
            (T0, "KLAS", 21.0, 1, 2),
            (T0 + dt.timedelta(hours=2), "KLAS", 23.0, 3, 2),
        ])
        all_ = self.db.query(tritan.Query("weather").aggregate(tritan.sum("wind")).group_by())
        self.assertEqual(all_.fetchall(), [(30,)])

    def test_builder_matches_sql(self):
        q = tritan.Query("weather").bucket("3h", tritan.avg("temp")).group_by("station")
        sql = ("SELECT time_bucket(INTERVAL '3 hours', time) AS t, station, avg(temp) "
               "FROM weather GROUP BY t, station")
        self.assertEqual(sorted(self.db.query(q).fetchall()), sorted(self.db.sql(sql).fetchall()))

    def test_builder_filters(self):
        q = tritan.Query("weather").where_not(station="KLAS").filter("temp", ">=", 24.0).fields("temp")
        self.assertEqual(self.db.query(q).fetchall(), [
            (T0 + dt.timedelta(hours=4), "KSFO", 24.5),
            (T0 + dt.timedelta(hours=5), "KSFO", 25.5),
        ])
        q = tritan.Query("weather").where(station=["KLAS", "KSFO"]).aggregate(tritan.count("temp"))
        self.assertEqual(sorted(self.db.query(q).fetchall()), [("KLAS", 6), ("KSFO", 6)])
        with self.assertRaises(tritan.InvalidError):
            tritan.Query("weather").filter("temp", "~", 1.0)

    def test_histogram_aggregates(self):
        self.assertEqual(repr(tritan.histogram_quantile(0.9, "lat")),
                         'tritan.histogram_quantile(0.9, "lat")')
        self.assertEqual(repr(tritan.histogram_fraction(0, 2.5, "lat")),
                         'tritan.histogram_fraction(0.0, 2.5, "lat")')
        self.assertEqual(repr(tritan.histogram_count("lat")), 'tritan.histogram_count("lat")')
        # They reach the engine, which wants a histogram field.
        for agg in (tritan.histogram_sum("temp"), tritan.histogram_quantile(0.5, "temp")):
            with self.assertRaisesRegex(tritan.InvalidError, "histogram"):
                self.db.query(tritan.Query("weather").aggregate(agg))

    def test_builder_fill_and_windows(self):
        self.db.write_lp("gap v=1 0\ngap v=3 7200000000000")
        q = tritan.Query("gap").time(0, 3 * 3_600_000).bucket("1h", tritan.avg("v")).fill("linear")
        self.assertEqual([r[-1] for r in self.db.query(q)], [1.0, 2.0, 3.0])
        q = (tritan.Query("gap").time(0, 3 * 3_600_000)
             .bucket(dt.timedelta(hours=1), tritan.avg("v")).fill("null"))
        self.assertEqual([r[-1] for r in self.db.query(q)], [1.0, None, 3.0])
        q = tritan.Query("gap").sma("v", "3h")
        self.assertEqual(self.db.query(q).columns[-1], "sma(v)")
        with self.assertRaises(tritan.InvalidError):
            tritan.Query("gap").fill("sideways")

    def test_latest(self):
        self.assertEqual(sorted(self.db.latest("weather", ["temp"]).fetchall()),
                         [("KLAS", 25.5), ("KSFO", 25.5)])

    def test_series_and_admin(self):
        self.assertEqual(sorted(s["station"] for s in self.db.series("weather")), ["KLAS", "KSFO"])
        self.assertEqual(self.db.series("weather", where={"station": "KLAS"}), [{"station": "KLAS"}])
        self.db.sync()
        self.db.checkpoint()
        self.assertGreater(self.db.stats()["blocks"], 0)
        self.db.drop_before(T0 + dt.timedelta(days=1))
        self.assertEqual(len(self.db.sql("SELECT temp FROM weather")), 0)
        self.assertEqual(self.db.compact(), 0)

    def test_parallel_queries(self):
        out, errors = [], []

        def run():
            try:
                for _ in range(20):
                    out.append(len(self.db.sql("SELECT avg(temp) FROM weather GROUP BY station")))
            except Exception as e:  # noqa: BLE001 - surfaced below
                errors.append(e)

        threads = [threading.Thread(target=run) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(errors, [])
        self.assertEqual(out, [2] * 80)


class Results(Base):
    def setUp(self):
        super().setUp()
        self.db.write_lp(LP)

    def test_one_shot(self):
        r = self.db.sql("SELECT temp FROM weather")
        self.assertEqual(len(r), 12)
        self.assertEqual(r.columns, ["temp"])
        r.fetchall()
        with self.assertRaises(ValueError):
            r.fetchall()
        with self.assertRaises(ValueError):
            r.__arrow_c_stream__()
        self.assertEqual(len(r), 12)

    def test_outlives_close(self):
        r = self.db.sql("SELECT temp FROM weather WHERE station = 'KLAS' LIMIT 1")
        self.db.close()
        self.assertEqual(r.fetchall(), [(20.5,)])
        self.db = tritan.connect(self.dir)

    def test_ordered_rows_with_nulls_and_limits(self):
        # Interleaved groups (ORDER BY across series), nulls inside a group, OFFSET and LIMIT.
        self.db.write_lp("weather,station=KLAS temp=99.5 1767232800000000000\n"
                         "weather,station=KSFO ok=t 1767234600000000000")
        cols = "time, station, temp, wind, ok"
        every = self.db.sql(f"SELECT {cols} FROM weather").fetchall()
        self.assertTrue(any(r[3] is None for r in every))
        for order, rev in (("", False), (" DESC", True)):
            got = self.db.sql(f"SELECT {cols} FROM weather ORDER BY time{order}").fetchall()
            self.assertEqual([r[0] for r in got], sorted((r[0] for r in every), reverse=rev))
            self.assertEqual(sorted(got, key=repr), sorted(every, key=repr))
            page = self.db.sql(
                f"SELECT {cols} FROM weather ORDER BY time{order} LIMIT 5 OFFSET 3").fetchall()
            self.assertEqual(page, got[3:8])

    def test_empty_result_keeps_its_schema(self):
        r = self.db.sql("SELECT time, temp FROM weather WHERE temp > 1000")
        self.assertEqual((len(r), r.columns), (0, ["time", "temp"]))
        self.assertEqual(r.fetchall(), [])

    def test_capsules(self):
        r = self.db.sql("SELECT time, station, temp FROM weather")
        self.assertIn("arrow_schema", repr(r.__arrow_c_schema__()))
        self.assertIn("arrow_array_stream", repr(r.__arrow_c_stream__()))

    def test_arrow_round_trip(self):
        # Result -> Arrow C stream -> Db.write: the C Data Interface both ways.
        src = self.db.sql("SELECT time, station, temp, wind, ok FROM weather")
        self.assertEqual(self.db.write("copy", src, tags=["station"]), 12)
        self.assertEqual(self.db.table("copy"), {"temp": "f64", "wind": "i64", "ok": "bool"})
        a = sorted(self.db.sql("SELECT time, station, temp, wind, ok FROM weather").fetchall())
        b = sorted(self.db.sql("SELECT time, station, temp, wind, ok FROM copy").fetchall())
        self.assertEqual(a, b)

    def test_write_checks_its_input(self):
        with self.assertRaises(TypeError):
            self.db.write("copy", [1, 2, 3])
        with self.assertRaises(tritan.InvalidError):
            self.db.write("copy", self.db.sql("SELECT time, temp FROM weather"), time="ts")
        with self.assertRaises(tritan.InvalidError):
            self.db.write("weather", self.db.sql("SELECT time, station AS temp FROM weather"))


@unittest.skipUnless(HAVE_PYARROW, "pyarrow is not installed")
class WithPyArrow(Base):
    def test_to_arrow_types(self):
        import pyarrow as pa

        self.db.write_lp(LP)
        t = self.db.sql("SELECT time, station, temp, wind, ok FROM weather").to_arrow()
        self.assertEqual(t.schema.field("time").type, pa.timestamp("ms", tz="UTC"))
        self.assertFalse(t.schema.field("time").nullable)
        self.assertEqual([t.schema.field(n).type for n in ("station", "temp", "wind", "ok")],
                         [pa.string(), pa.float64(), pa.int64(), pa.bool_()])
        self.assertEqual(t.num_rows, 12)

    def test_results_reach_pyarrow_without_a_copy(self):
        import pyarrow as pa

        self.db.write_lp(LP)
        r = self.db.sql("SELECT time, station, temp, wind, ok FROM weather")
        ours = r._value_addresses()
        t = pa.RecordBatchReader.from_stream(r).read_next_batch()
        # pyarrow's buffers: [validity, values] (or [validity, offsets, data] for strings).
        theirs = [t.column(i).buffers()[1].address for i in range(t.num_columns)]
        self.assertEqual(theirs, ours)

    def test_write_from_pyarrow(self):
        import pyarrow as pa

        t = pa.table({
            "ts": pa.array([T0_MS * 1000, T0_MS * 1000 + 1], pa.timestamp("us", tz="UTC")),
            "host": ["a", "b"],
            "v": pa.array([1.0, None]),
            "n": pa.array([1, 2], pa.int32()),
            "s": pa.array(["x", "y"], pa.large_string()),
        })
        self.assertEqual(self.db.write("m", t, tags=["host"], time="ts"), 2)
        self.assertEqual(self.db.table("m"), {"v": "f64", "n": "i64", "s": "str"})
        self.assertEqual(sorted(self.db.sql("SELECT host, v, n, s FROM m").fetchall()),
                         [("a", 1.0, 1, "x"), ("b", None, 2, "y")])
        naive = pa.table({"time": pa.array([1], pa.timestamp("ms")), "v": [1.0]})
        with self.assertRaises(tritan.InvalidError):
            self.db.write("m", naive)


@unittest.skipUnless(HAVE_PANDAS, "pandas is not installed")
class WithPandas(Base):
    def test_round_trip(self):
        import pandas as pd

        df = pd.DataFrame({
            "time": pd.to_datetime([T0_MS, T0_MS + 60_000], unit="ms", utc=True),
            "station": ["KLAS", "KLAS"],
            "temp": [1.5, 2.5],
        })
        self.db.write("weather", df, tags=["station"])
        out = self.db.sql("SELECT time, station, temp FROM weather").to_pandas()
        pd.testing.assert_frame_equal(out, df.astype({"time": "datetime64[ms, UTC]"}),
                                      check_dtype=False)


@unittest.skipUnless(HAVE_POLARS, "polars is not installed")
class WithPolars(Base):
    def test_round_trip(self):
        import polars as pl

        df = pl.DataFrame({
            "time": [T0, T0 + dt.timedelta(minutes=1)],
            "station": ["KLAS", "KSFO"],
            "temp": [1.5, None],
        })
        self.db.write("weather", df, tags=["station"])
        out = self.db.sql("SELECT time, station, temp FROM weather ORDER BY time").to_polars()
        self.assertEqual(out["temp"].to_list(), [1.5, None])
        self.assertEqual(out["station"].to_list(), ["KLAS", "KSFO"])
        self.assertEqual(pl.DataFrame(self.db.sql("SELECT temp FROM weather")).height, 2)


def obs(n):
    """n steps of 1 observation in (2^0.25, 2^0.5] and 2 in (2^0.5, 2^0.75], each summing 5."""
    return {"count": 3 * n, "sum": 5.0 * n, "min": float("nan"), "scale": 2,
            "positive": {"offset": 1, "counts": [n, 2 * n]}}


class Histograms(Base):
    def test_write_read_and_aggregate(self):
        self.db.create_table("rpc", {"lat": "histogram"})
        with self.db.writer() as w:
            for i in range(1, 4):
                w.append("rpc", {"job": "a"}, time=T0_MS + i * 1000, fields={"lat": obs(i)})
        rows = self.db.query(tritan.Query("rpc").fields("lat")).fetchall()
        text = rows[0][-1]
        self.assertEqual(json.loads(text)["positive"], {"offset": 1, "counts": [1, 2]})
        # What a query returns can be written back.
        with self.db.writer() as w:
            w.append("rpc", {"job": "a"}, time=T0_MS + 4000, fields={"lat": obs(4)})
            w.append("rpc", {"job": "b"}, time=T0_MS + 1000, fields={"lat": text})
        self.assertEqual(self.db.query(tritan.Query("rpc").where(job="b").fields("lat"))
                         .fetchall()[0][-1], text)
        q = tritan.Query("rpc").where(job="a").aggregate(
            tritan.histogram_count("lat"), tritan.histogram_sum("lat"),
            tritan.histogram_fraction(0, 2 ** 0.5, "lat"), tritan.histogram_quantile(0.5, "lat"))
        (_, count, total, frac, median), = self.db.query(q).fetchall()
        self.assertEqual((count, total), (9.0, 15.0))
        self.assertAlmostEqual(frac, 1 / 3)
        self.assertAlmostEqual(median, 2 ** 0.5625)
        sql = self.db.sql("SELECT histogram_count(lat) FROM rpc WHERE job = 'a'").fetchall()
        self.assertEqual(sql, [(9.0,)])

    @unittest.skipUnless(HAVE_PYARROW, "needs pyarrow")
    def test_arrow_writes_take_histogram_json(self):
        import pyarrow as pa
        self.db.create_table("rpc", {"lat": "histogram"})
        text = [json.dumps(obs(i)).replace("NaN", "null") for i in range(1, 4)]
        t = pa.table({"time": pa.array([T0_MS + i for i in range(3)], pa.int64()),
                      "job": ["a"] * 3, "lat": [text[0], None, text[2]]})
        self.assertEqual(self.db.write("rpc", t, tags=["job"]), 3)
        r = self.db.query(tritan.Query("rpc").fields("lat"))
        got = [row[-1] for row in r.fetchall()]
        self.assertEqual([json.loads(g)["count"] if g else None for g in got], [3, None, 9])
        # Arrow out, Arrow in: a query's result writes back into a histogram field.
        self.db.create_table("copy", {"lat": "histogram"})
        back = pa.table(self.db.query(tritan.Query("rpc").fields("lat")))
        self.assertEqual(self.db.write("copy", back.drop_columns(["job"])), 3)
        bad = pa.table({"time": pa.array([T0_MS], pa.int64()), "lat": ['{"count": 1}']})
        with self.assertRaises(tritan.InvalidError):
            self.db.write("rpc", bad)

    def test_bad_histograms_are_refused(self):
        self.db.create_table("rpc", {"lat": "histogram", "v": "f64"})
        w = self.db.writer()
        for bad in ({"scale": 2}, {"count": 1, "scale": 99}, {"count": 1, "scale": 2, "x": 1},
                    "not json", 3.5, {"count": 1, "scale": 2, "positive": {"counts": [-1]}}):
            with self.assertRaises(tritan.InvalidError, msg=repr(bad)):
                w.append("rpc", time=T0_MS, fields={"lat": bad})
        with self.assertRaises(TypeError):
            w.append("rpc", time=T0_MS, fields={"v": obs(1)})
        w.append("rpc", time=T0_MS, fields={"lat": None, "v": 1.0})
        w.commit()

if __name__ == "__main__":
    unittest.main()
