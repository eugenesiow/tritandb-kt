"""Lifetimes, leaks and many threads on one database.

- Lifetimes: writers dropped mid-transaction or outliving close, and Arrow streams outliving
  their result and their database.
- Leaks: the process's memory stays flat over thousands of queries, rollbacks and opens.
- Threads: one Db used from many threads at once (with the GIL off on free-threaded builds).
"""

import gc
import os
import shutil
import sys
import sysconfig
import tempfile
import threading
import unittest

import tritan

try:
    import pyarrow as pa
except ImportError:
    pa = None

FREE_THREADED = bool(sysconfig.get_config_var("Py_GIL_DISABLED"))


class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="tritan-lifetime-")
        self.path = os.path.join(self.dir, "db")

    def tearDown(self):
        gc.collect()
        shutil.rmtree(self.dir, ignore_errors=True)

    def open(self, **kw):
        db = tritan.connect(self.path, precision="ms", **kw)
        db.create_table("m", {"v": "f64"})
        return db

    def count(self, db, where=""):
        # No series means no group, so no row (not a row with 0).
        rows = db.sql(f"SELECT count(v) AS c FROM m {where}").fetchall()
        return rows[0][0] if rows else 0


class Lifetimes(Base):
    def test_writer_dropped_mid_transaction_writes_nothing(self):
        db = self.open()
        w = db.writer()
        for t in range(100):
            w.append("m", {"k": "a"}, time=t, fields={"v": 1.0})
        del w
        gc.collect()
        self.assertEqual(self.count(db), 0)
        with db.writer() as w:
            w.append("m", {"k": "a"}, time=0, fields={"v": 1.0})
        self.assertEqual(self.count(db), 1)
        db.close()

    def test_writer_outliving_close_fails_cleanly(self):
        db = self.open()
        w = db.writer()
        w.append("m", {"k": "a"}, time=0, fields={"v": 1.0})
        db.close()
        with self.assertRaises(tritan.Error):
            w.append("m", {"k": "a"}, time=1, fields={"v": 1.0})
            w.commit()
        del w
        db = tritan.connect(self.path)
        self.assertEqual(self.count(db), 0)
        db.close()

    def test_writer_keeps_the_database_open(self):
        db = self.open()
        w = db.writer()
        del db
        gc.collect()
        # The writer still holds the handle, so connecting again shares it.
        db = tritan.connect(self.path)
        w.append("m", {"k": "a"}, time=0, fields={"v": 2.0})
        w.commit()
        self.assertEqual(self.count(db), 1)
        del w
        db.close()

    def test_result_outlives_its_database_handle(self):
        db = self.open()
        with db.writer() as w:
            w.append("m", {"k": "a"}, time=0, fields={"v": 3.0})
        r = db.sql("SELECT time, v FROM m")
        del db
        gc.collect()
        self.assertEqual(r.fetchall()[0][1], 3.0)
        # And the directory was released: a fresh open works.
        tritan.connect(self.path).close()

    @unittest.skipIf(pa is None, "pyarrow is not installed")
    def test_exported_stream_outlives_result_and_database(self):
        db = self.open()
        with db.writer() as w:
            for t in range(1000):
                w.append("m", {"k": "a"}, time=t, fields={"v": float(t)})
        capsule = db.sql("SELECT time, v FROM m").__arrow_c_stream__()
        db.close()
        gc.collect()

        class Holder:
            def __arrow_c_stream__(self, requested_schema=None):
                return capsule

        table = pa.RecordBatchReader.from_stream(Holder()).read_all()
        self.assertEqual(table.num_rows, 1000)
        self.assertEqual(table.column("v")[999].as_py(), 999.0)

    def test_unconsumed_capsule_is_released(self):
        db = self.open()
        with db.writer() as w:
            w.append("m", {"k": "a"}, time=0, fields={"v": 1.0})
        for _ in range(100):
            db.sql("SELECT time, v FROM m").__arrow_c_stream__()
            db.sql("SELECT time, v FROM m").__arrow_c_schema__()
        db.close()


def rss_bytes():
    """The process's resident memory now (Linux), or its peak (elsewhere)."""
    try:
        with open("/proc/self/statm") as f:
            return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE")
    except OSError:
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        return peak if sys.platform == "darwin" else peak * 1024


@unittest.skipIf(sys.platform == "win32", "no RSS reading on Windows")
class Leaks(Base):
    """Run a workload until memory settles, then many times more: a leak of even one small
    result per round (3,600 rows, about 60 KB) would grow memory by over 100 MB."""

    ROUNDS = 400
    ALLOWED = 24 << 20

    def steady(self, step):
        for i in range(self.ROUNDS // 4):
            step(i)
        gc.collect()
        before = rss_bytes()
        for i in range(self.ROUNDS * 2):
            step(i)
        gc.collect()
        grew = rss_bytes() - before
        self.assertLess(grew, self.ALLOWED, f"memory grew {grew >> 20} MB")

    def test_queries(self):
        db = self.open()
        with db.writer() as w:
            for t in range(3600):
                w.append("m", {"k": "a"}, time=t * 1000, fields={"v": float(t)})
        q = tritan.Query("m").bucket("1m", tritan.avg("v"), tritan.max("v"))

        def step(i):
            db.sql("SELECT time, k, v FROM m").fetchall()
            db.sql("SELECT time, v FROM m WHERE k = $1", ["a"]).__arrow_c_stream__()
            len(db.query(q))
            db.sql("SELECT time, v FROM m")  # never consumed
            db.latest("m")
            try:
                db.sql("SELECT nope FROM m")
            except tritan.SqlError:
                pass

        self.steady(step)
        db.close()

    @unittest.skipIf(pa is None, "pyarrow is not installed")
    def test_arrow_round_trips(self):
        db = self.open()
        with db.writer() as w:
            for t in range(3600):
                w.append("m", {"k": "a"}, time=t * 1000, fields={"v": float(t)})
        other = tritan.connect(os.path.join(self.dir, "other"), precision="ms")

        def step(i):
            table = db.sql("SELECT time, k, v FROM m").to_arrow()
            if i % 20 == 0:
                other.write(f"t{i % 3}", table, tags=["k"])

        self.steady(step)
        other.close()
        db.close()

    def test_rolled_back_writes(self):
        db = self.open()

        def step(i):
            w = db.writer()
            for t in range(1000):
                w.append("m", {"k": "a"}, time=t, fields={"v": 1.0})
            w.rollback()
            w = db.writer()
            w.append("m", {"k": "b"}, time=0, fields={"v": 1.0})
            del w  # dropped without commit

        self.steady(step)
        self.assertEqual(self.count(db), 0)
        db.close()

    def test_open_and_close(self):
        self.open().close()

        def step(i):
            db = tritan.connect(self.path)
            db.sql("SELECT time, v FROM m").fetchall()
            db.close()

        self.ROUNDS = 100
        self.steady(step)


class Threads(Base):
    """Many threads on one Db. With the GIL on, calls still overlap inside the engine (each
    releases the GIL); on free-threaded builds the Python side runs in parallel too."""

    THREADS = 8
    ROUNDS = 20
    ROWS = 200

    def run_threads(self, targets, timeout=120):
        errors = []
        start = threading.Barrier(len(targets))

        def wrap(f):
            def run():
                try:
                    start.wait()
                    f()
                except BaseException as e:  # noqa: BLE001 - reported below
                    errors.append(e)

            return run

        threads = [threading.Thread(target=wrap(f)) for f in targets]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout)
            self.assertFalse(t.is_alive(), "a thread did not finish: deadlock?")
        if errors:
            raise errors[0]

    def test_writers_and_readers_at_once(self):
        db = self.open()
        done = threading.Event()

        def writer(i):
            def run():
                for r in range(self.ROUNDS):
                    with db.writer() as w:
                        for j in range(self.ROWS):
                            w.append(
                                "m",
                                {"k": f"w{i}"},
                                time=r * self.ROWS + j,
                                fields={"v": float(j)},
                            )

            return run

        def reader():
            q = tritan.Query("m").aggregate(tritan.count("v")).group_by()
            while not done.is_set():
                n = self.count(db)
                self.assertEqual(n % self.ROWS, 0, "saw part of a commit")
                db.query(q).fetchall()
                db.latest("m")
                db.series("m")
                db.stats()

        writers = [writer(i) for i in range(self.THREADS)]

        def writers_then_done():
            try:
                self.run_threads(writers)
            finally:
                done.set()

        self.run_threads([writers_then_done, reader, reader, reader])
        self.assertEqual(self.count(db), self.THREADS * self.ROUNDS * self.ROWS)
        for i in range(self.THREADS):
            self.assertEqual(self.count(db, f"WHERE k = 'w{i}'"), self.ROUNDS * self.ROWS)
        db.close()

    def test_one_writer_shared_by_threads(self):
        db = self.open()
        w = db.writer()

        def appender(i):
            def run():
                for j in range(500):
                    w.append("m", {"k": f"s{i}"}, time=j, fields={"v": 1.0})

            return run

        self.run_threads([appender(i) for i in range(self.THREADS)])
        self.assertEqual(len(w), self.THREADS * 500)
        w.commit()
        self.assertEqual(self.count(db), self.THREADS * 500)
        db.close()

    def test_one_result_consumed_once(self):
        db = self.open()
        with db.writer() as w:
            w.append("m", {"k": "a"}, time=0, fields={"v": 1.0})
        for _ in range(20):
            r = db.sql("SELECT time, v FROM m")
            got, refused = [], []

            def take():
                try:
                    got.append(r.fetchall())
                except ValueError:
                    refused.append(1)

            self.run_threads([take] * self.THREADS)
            self.assertEqual((len(got), len(refused)), (1, self.THREADS - 1))
        db.close()

    def test_connect_and_close_race(self):
        tritan.connect(self.path, precision="ms").close()

        def cycle():
            for _ in range(20):
                db = tritan.connect(self.path)
                try:
                    db.tables()
                except tritan.Error:
                    pass  # another thread closed the shared handle
                db.close()

        self.run_threads([cycle] * self.THREADS)
        tritan.connect(self.path).close()

    @unittest.skipUnless(FREE_THREADED, "needs a free-threaded build")
    def test_gil_stays_off_under_load(self):
        self.test_writers_and_readers_at_once()
        self.assertFalse(sys._is_gil_enabled())


if __name__ == "__main__":
    unittest.main()
