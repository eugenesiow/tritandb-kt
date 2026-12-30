"""The Python runner of the shared conformance suite (``conformance/`` at the repository root).

The Rust and Node runners take the same cases and must give the same results. Results are read
through pyarrow, so the column types are checked as Arrow types; without pyarrow, or outside a
checkout (an installed sdist), the suite is skipped.
"""

import json
import math
import os
import shutil
import tempfile
import unittest
from pathlib import Path

import tritan

try:
    import pyarrow as pa
except ImportError:
    pa = None

CASES = Path(
    os.environ.get(
        "TRITAN_CONFORMANCE",
        Path(__file__).resolve().parents[3] / "conformance" / "cases",
    )
)


SPECIAL = {"NaN": math.nan, "Infinity": math.inf, "-Infinity": -math.inf}


def value(v):
    """A float JSON cannot spell: {"f64": "NaN" | "Infinity" | "-Infinity" | number}."""
    if isinstance(v, dict):
        (kind, x), = v.items()
        assert kind == "f64", v
        return SPECIAL.get(x, x) if isinstance(x, str) else float(x)
    return v


def setup_op(db, op):
    kind = op["op"]
    if kind == "create_table":
        db.create_table(op["table"], op["fields"])
    elif kind == "add_fields":
        db.add_fields(op["table"], op["fields"])
    elif kind == "write_lp":
        db.write_lp(op["text"], precision=op.get("precision", "ns"))
    elif kind == "append":
        with db.writer() as w:
            for r in op["rows"]:
                fields = {k: value(v) for k, v in r["fields"].items()}
                w.append(r["table"], r.get("tags"), time=r["time"], fields=fields)
    else:
        raise AssertionError(f"unknown setup op {kind!r}")


AGGS = {
    name: getattr(tritan, name)
    for name in ("count", "sum", "avg", "min", "max", "first", "last", "time_weighted_avg", "m4")
}


def build(spec):
    q = tritan.Query(spec["table"])
    for step in spec.get("steps", []):
        method, args = step[0], step[1:]
        if method in ("where", "where_not"):
            q = getattr(q, method)(**args[0])
        elif method == "aggregate":
            q = q.aggregate(*(AGGS[f](field) for f, field in args))
        elif method == "bucket":
            q = q.bucket(args[0], *(AGGS[f](field) for f, field in args[1:]))
        else:
            q = getattr(q, method)(*(value(a) for a in args))
    return q


def run_case(db, case):
    if "sql" in case:
        params = case.get("params")
        if isinstance(params, dict):
            params = {k: value(v) for k, v in params.items()}
        elif isinstance(params, list):
            params = [value(v) for v in params]
        return db.sql(case["sql"], params)
    if "query" in case:
        return db.query(build(case["query"]))
    if "latest" in case:
        spec = case["latest"]
        return db.latest(spec["table"], spec.get("fields"))
    raise AssertionError(f"a case needs sql, query or latest: {case}")


def type_label(t, precision):
    if pa.types.is_timestamp(t):
        assert t.unit == precision and t.tz == "UTC", f"time type {t}"
        return "timestamp"
    return {
        pa.string(): "str",
        pa.float64(): "f64",
        pa.int64(): "i64",
        pa.bool_(): "bool",
    }.get(t, str(t))


def cell(v):
    if isinstance(v, float) and math.isnan(v):
        return "NaN"
    if isinstance(v, float) and math.isinf(v):
        return "Infinity" if v > 0 else "-Infinity"
    return v


def same(ty, want, got):
    if want is None or got is None:
        return want is None and got is None
    if ty == "f64" and isinstance(want, (int, float)) and not isinstance(want, bool):
        return (
            isinstance(got, float)
            and float(want) == got
            and math.copysign(1, float(want)) == math.copysign(1, got)
        )
    if ty in ("i64", "timestamp") and isinstance(want, str):
        return int(want) == got
    return type(want) is type(got) and want == got


@unittest.skipIf(pa is None, "pyarrow is not installed")
@unittest.skipUnless(CASES.is_dir(), f"no conformance cases at {CASES}")
class Conformance(unittest.TestCase):
    def test_cases(self):
        files = sorted(CASES.glob("*.json"))
        self.assertTrue(files, f"no cases in {CASES}")
        for path in files:
            with self.subTest(file=path.name):
                self.run_file(path)

    def run_file(self, path):
        doc = json.loads(path.read_text())
        d = tempfile.mkdtemp(prefix="tritan-conformance-")
        try:
            db = tritan.connect(d, precision=doc.get("precision", "ms"))
            try:
                for i, op in enumerate(doc.get("setup", [])):
                    with self.subTest(setup=i):
                        self.check_setup(db, op)
                for case in doc.get("cases", []):
                    with self.subTest(case=case["name"]):
                        self.check_case(db, case, doc.get("precision", "ms"))
            finally:
                db.close()
        finally:
            shutil.rmtree(d, ignore_errors=True)

    def check_setup(self, db, op):
        if "error" in op:
            with self.assertRaises(tritan.Error) as cm:
                setup_op(db, op)
            self.assertEqual(type(cm.exception).__name__, op["error"])
        else:
            setup_op(db, op)

    def check_case(self, db, case, precision):
        if "error" in case:
            with self.assertRaises(tritan.Error) as cm:
                run_case(db, case).to_arrow()
            self.assertEqual(type(cm.exception).__name__, case["error"], str(cm.exception))
            return
        table = run_case(db, case).to_arrow()
        got_cols = [[f.name, type_label(f.type, precision)] for f in table.schema]
        self.assertEqual(got_cols, case["columns"])
        cols = []
        for f, col in zip(table.schema, table.columns):
            if pa.types.is_timestamp(f.type):
                col = col.cast(pa.int64())
            cols.append([cell(v) for v in col.to_pylist()])
        rows = [list(r) for r in zip(*cols)] if cols else []
        want_rows = case["rows"]
        self.assertEqual(len(rows), len(want_rows), f"rows: {rows}")
        for i, (want, got) in enumerate(zip(want_rows, rows)):
            for j, (w, g) in enumerate(zip(want, got)):
                name, ty = case["columns"][j]
                self.assertTrue(
                    same(ty, w, g),
                    f"row {i}, column {name!r}: want {w!r}, got {g!r}\n  rows: {rows}",
                )


if __name__ == "__main__":
    unittest.main()
