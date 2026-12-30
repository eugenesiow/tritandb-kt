# TritanDB

[![ci](https://github.com/eugenesiow/tritandb-kt/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/eugenesiow/tritandb-kt/actions/workflows/ci.yml)
[![license](https://img.shields.io/github/license/eugenesiow/tritandb-kt)](LICENSE)
[![rust](https://img.shields.io/badge/rust-1.89%2B-orange)](rust-toolchain.toml)
[![paper](https://img.shields.io/badge/arXiv-1801.07947-b31b1b)](https://arxiv.org/abs/1801.07947)

**The high-performance time-series database in Rust.** TritanDB stores and queries time series (metrics, sensor readings, anything with a timestamp) quickly, in very little space and memory. It runs anywhere on ARM or x86, either **inside your program as a library** (like SQLite or DuckDB) or **as a server** that speaks the protocols your tools already use: InfluxDB line protocol, Prometheus, Grafana, SQL.

It started in 2017 as a research project at the University of Southampton ([the paper](https://arxiv.org/abs/1801.07947)), a Kotlin database for small IoT devices. In 2026 it is being rebuilt from scratch in Rust, with the paper's ideas and the best of today's research in compression, storage and query engines: a small, dependable database for any machine.

## Fair warning

TritanDB is **young software that stores your data**, so please read this before trusting it with anything that matters.

- It is **before 1.0**. The on-disk format and the API may change between minor versions, and there is no migration tool yet.
- It is careful by design: every write is checksummed, writes are fsynced before they are acknowledged (by default), and crash recovery is tested with tens of thousands of simulated power failures on every commit. That lowers the risk; it does not remove it. **Test it on your own hardware and workload before you rely fully on it in prod, and keep backups.**
- Faster sync settings (`--sync 1`, for example) trade durability for speed: a crash can lose the last second of acknowledged writes. That is the point of the setting, but know you have chosen it.

## How it is built

The design, code and tests are written largely by AI, directed and reviewed by a human. Every design decision is documented with its evidence in the [research wiki](wiki/index.md), and the tests are deliberately heavy (see [How it is tested](#how-it-is-tested)), so you can check the work, if you want to.

## At a glance

- **Small on disk.** Modern float and integer compression (ALP, FastLanes bit-packing, Chimp), columnar blocks, and per-block summaries.
- **Fast to answer.** Aggregates over whole blocks (count, sum, avg, min, max, first, last, time-weighted average, M4 downsampling) come from stored summaries without reading the data: hour-aligned rollups of settled data do no disk reads at all.
- **Light.** No async runtime in the core, one writer thread, a single runtime dependency in the core crates (for checksums), and a server binary under 15 MB.
- **Speaks your tools' language.** InfluxDB line protocol (v1/v2/v3 write APIs), Prometheus remote write and read, the Prometheus query API with PromQL, InfluxQL, and SQL with JSON, CSV or Arrow output. Grafana works with its built-in Prometheus data source.
- **Handles real-world data.** Late and out-of-order points are accepted. Rewriting a timestamp merges field by field (the last non-null value wins).

## Quick start: the server

```sh
git clone https://github.com/eugenesiow/tritandb-kt && cd tritandb-kt
git checkout rebuild/m0
cargo run --release -p tritan-server -- --dir data/ --listen 127.0.0.1:8086
```

Write a point (stamped with the current time), then query it three ways:

```sh
curl -XPOST localhost:8086/write --data-binary 'cpu,host=a usage=12.5'

# SQL (json, jsonl, csv or arrow)
curl -G localhost:8086/api/v1/sql -d format=csv \
  --data-urlencode "q=SELECT time_bucket('1 hour', time) AS t, avg(usage) FROM cpu GROUP BY t"
# InfluxQL
curl -G localhost:8086/query \
  --data-urlencode "q=SELECT mean(usage) FROM cpu WHERE time > now() - 1h GROUP BY time(5m)"
# PromQL (fields become metrics named measurement_field)
curl -G localhost:8086/api/v1/query --data-urlencode 'query=cpu_usage'
```

- **Grafana:** add a Prometheus data source pointing at `http://localhost:8086`.
- **Prometheus:** add `remote_write: [{url: http://localhost:8086/api/v1/write}]`.
- **Telegraf and InfluxDB clients:** point them at the InfluxDB output on port 8086.
- `--help` lists every flag (sync mode, retention, cache size, compaction). The server's own metrics are on `/metrics`.

## Quick start: the library

```toml
[dependencies]
tritan = "0.2"
```

```rust
use std::time::Duration;
use tritan::{Agg, ColumnType, Db, Options, Query, Value};

let db = Db::open("data/", Options::default())?;
db.create_table("weather", &[("temp", ColumnType::F64), ("wind", ColumnType::F64)])?;

let mut w = db.writer();
w.append("weather", &[("station", "KLAS")], ts_ms, &[Value::F64(23.4), Value::F64(5.1)])?;
w.commit()?; // one atomic batch

let q = Query::table("weather")
    .filter_tag("station", "KLAS")
    .time(t0..t1)
    .bucket(Duration::from_secs(3600), [Agg::avg("temp"), Agg::max("wind")]);
let mut rows = db.query(&q)?;
while let Some(batch) = rows.next_batch()? { /* batch.ts, batch.column("avg(temp)") */ }
```

`Db` is a cheap handle you can clone and share between threads; queries run in parallel. **Python:** `pip install tritandb` ([guide](crates/tritan-py/README.md)). **Node:** built and tested from source, not yet on npm ([guide](crates/tritan-node/README.md)).

## Performance, honestly

Our own measurements so far are all on one Apple M-series laptop (ARM, NVMe). **Linux x86 numbers and comparisons with QuestDB, InfluxDB 3 and DuckDB are not done yet**; they will run on the [AWS setup](wiki/synthesis/benchmark-environment.md), and until then treat these as early indications.

| What | Result |
|---|---|
| Embedded ingest, 1.8M points | ~1.8M points/s, 6.4 bytes per point on disk |
| HTTP ingest, 4 clients | 0.48M points/s with an fsync per commit, 0.88M with `--sync 1` (VictoriaMetrics: 0.62M) |
| Query over 1 hour of one series, cold cache | 12–278 µs at p50, depending on the query |
| TSBS devops (100 hosts, 1 day) load | 7.1M values/s, 56 MB on disk after compaction (VictoriaMetrics: 53 MB) |
| Memory during HTTP ingest | 100–117 MB peak (VictoriaMetrics: 430 MB) |

**Where it is weaker today:** large aggregations across every host are slower than VictoriaMetrics: TSBS `double-groupby-all` takes 47 ms against 12 ms with default settings, and 11.5 ms with a bigger cache (`--cache-mb 256`). PromQL answers on the same data match VictoriaMetrics exactly. The details, and how each number was measured, are in [the VictoriaMetrics comparison](wiki/systems/victoriametrics.md) and [the rebuild plan](wiki/synthesis/rebuild-plan.md).

## How it is tested

- **Deterministic crash simulation:** every CI run replays 10,000 random workloads on a simulated disk that tears writes, loses unsynced data, fails fsyncs and cuts power at any I/O, including mid-recovery. After each crash, nothing that was acknowledged may be lost. A nightly job runs about 22 hours of fresh seeds.
- **Differential query testing:** 60,000 random queries per CI run are checked against a naive reference implementation. Deliberately planted bugs in the optimised paths are caught.
- **Fuzzed decoders:** every on-disk structure is checked for flipped bits and garbage; any corruption is reported.
- **CI:** Usual stuff: Linux and macOS, plus cross-compiled tests on x86-64, 64-bit ARM and 32-bit ARM.

```sh
cargo test --workspace
TRITAN_DST_SEEDS=10000 cargo test --release -p tritan-storage --test dst          # crash simulation
TRITAN_QUERY_SEEDS=3000 cargo test --release -p tritan-query --test differential  # queries vs oracle
cargo clippy --workspace --all-targets -- -D warnings
```

## Where it is going

| Milestone | What | Status |
|---|---|---|
| v0.1 | Embedded library: codecs, block format, storage engine, query engine | Done |
| v0.2 | Server: InfluxDB, Prometheus, SQL and Arrow interfaces; benchmarks | In progress |
| v0.2.x | Python and Node packages | Python released (0.2.1); Node built, npm packaging next |
| v0.3 | Rollups, Parquet export, object-storage tiering, MQTT and OTLP ingest | Planned |
| Later | PostgreSQL wire protocol, Flight SQL, SPARQL over the paper's semantic layer, forecasting | On demand |

The full plan, with each milestone's gate and results, is in [`wiki/synthesis/rebuild-plan.md`](wiki/synthesis/rebuild-plan.md).

## Repository

| Path | What |
|---|---|
| `crates/tritan` | The embedded API: `Db`, `Writer`, `Query`, columnar results |
| `crates/tritan-server` | The HTTP server |
| `crates/tritan-sql` | SQL, InfluxQL and line protocol, shared by the server and the language packages |
| `crates/tritan-query` | Query engine: tag filters, scans, aggregates from block summaries, fill, moving averages |
| `crates/tritan-storage` | Storage engine: write-ahead log, catalog, head buffers, day partitions, compaction, recovery, retention |
| `crates/tritan-format` | On-disk format: columnar blocks with summaries, segments, indexes, manifest, block cache |
| `crates/tritan-codec` | Compression: ALP / ALP-RD floats, FOR and delta integers with FastLanes bit-packing, delta-of-delta and Chimp |
| `crates/tritan-sim` | Deterministic simulation: a fault-injecting disk and a manual clock |
| `bench/` | Benchmark harnesses |
| `wiki/` | The research wiki: 140+ pages on the papers and systems behind each decision ([start here](wiki/index.md)) |
| `paper/` | The original 2018 paper |

Benchmarks you can run locally:

```sh
cargo run --release -p tritan-codec --example throughput    # compression ratio and speed
cargo run --release -p tritan-storage --example ingest      # durable ingest, write amplification, recovery
cargo run --release -p tritan --example cold_query          # 1-hour query latency, cold cache
```

The toolchain is pinned in `rust-toolchain.toml`. The original 2017 Kotlin implementation is in the git history on `master`.

## License

[Apache License 2.0](LICENSE). Apache rather than MIT because it grants patent rights explicitly, which matters for a project that implements published algorithms.

Dependencies are kept few on purpose, and each one is justified in [`DEPENDENCIES.md`](DEPENDENCIES.md):

| Crate | Where | License |
|---|---|---|
| [crc32c](https://crates.io/crates/crc32c) | core (checksums) | Apache-2.0 / MIT |
| [regex-lite](https://crates.io/crates/regex-lite) | SQL and server (tag regexes) | Apache-2.0 / MIT |
| [miniz_oxide](https://crates.io/crates/miniz_oxide) | server (gzip request bodies) | Apache-2.0 / MIT / Zlib |

## Citing

If TritanDB is useful in your research, please cite the paper:

```bibtex
@article{siow2018tritandb,
  title   = {TritanDB: Time-series Rapid Internet of Things Analytics},
  author  = {Siow, Eugene and Tiropanis, Thanassis and Wang, Xin and Hall, Wendy},
  journal = {arXiv preprint arXiv:1801.07947},
  year    = {2018}
}
```
