# Conformance suite

Cases that every TritanDB API must answer identically: the Rust library, the Python binding
and (next) the Node binding. Each case is data in JSON, so a new binding only needs a runner.

| Runner | Command |
|---|---|
| Rust | `cargo test -p tritan-server --test conformance` (`crates/tritan-server/tests/conformance.rs`) |
| Python | `python -m unittest tests.test_conformance`, from `crates/tritan-py` with pyarrow installed |

`TRITAN_CONFORMANCE=/some/dir` points either runner at another directory of cases.

## A case file

```json
{
  "description": "What the file covers.",
  "precision": "ms",
  "setup": [ ...operations, in order... ],
  "cases": [ ...queries and their expected results... ]
}
```

Each file gets a new, empty database with that `precision` (`s`, `ms`, `us` or `ns`).

### Setup operations

| `op` | Fields | Binding call |
|---|---|---|
| `create_table` | `table`, `fields` (name → `f64` / `i64` / `bool` / `str`, in order) | `create_table` |
| `add_fields` | `table`, `fields` | `add_fields` |
| `write_lp` | `text`, `precision` (default `ns`) | `write_lp` |
| `append` | `rows`: `{table, tags, time, fields}`, all in one commit | a writer: `append` per row, then `commit` |

An operation with `"error": "InvalidError"` must fail with that error class, and the run goes on.

### Cases

Each case has a `name` and one of:

- `"sql"`, with optional `"params"`: an object for `$name`, an array for `$1, $2, ...`.
- `"query"`: `{"table": ..., "steps": [[method, args...], ...]}`, the builder's method calls in
  order: `["where", {"tag": "v" | ["v", ...]}]`, `["where_not", {"tag": "v"}]`,
  `["filter", field, op, value]`, `["time", start | null, end | null]`, `["fields", name, ...]`,
  `["aggregate", [fn, field], ...]`, `["bucket", width, [fn, field], ...]`,
  `["group_by", tag, ...]`, `["fill", how]`, `["sma", field, window]`, `["ema", field, tau]`.
- `"latest"`: `{"table": ..., "fields": [...]}` (fields optional).

Then either `"error"` (the expected error class) or the expected result:

- `"columns"`: `[name, type]` pairs, in order. Types are `timestamp` (Arrow
  `timestamp[unit, tz=UTC]` in the database's unit), `str`, `f64`, `i64` and `bool`.
- `"rows"`: rows in output order. Times are integers in database units.

### Values

- Integers are `i64` and other JSON numbers are `f64`, both in inputs and in expected results:
  write `1.0`, not `1`, for a float field.
- Integers beyond ±2^53 may be written as decimal strings (`"9223372036854775807"`), so
  runners whose JSON parser reads numbers as doubles still compare them exactly.
- Floats JSON cannot spell are `{"f64": "NaN"}`, `{"f64": "Infinity"}` and `{"f64": "-Infinity"}`
  in inputs, and `"NaN"`, `"Infinity"` and `"-Infinity"` in expected rows.
- Floats compare exactly, including the sign of zero: pick values whose sums and means are
  exact in binary.
- Times in inputs are integers in database units or RFC 3339 strings.

Error classes are the bindings' names: `InvalidError`, `SqlError`, `CorruptError`, `IoError`,
`PoisonedError`, `LockedError`. Node's `code` maps to them (`TRITAN_INVALID` is `InvalidError`).

## Adding a case

Work out the expected result by hand from the documented semantics, then run every runner. A
runner that disagrees is a bug in that binding or in the case, never something to paper over
in one runner.
