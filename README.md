# TritanDB

[![ci](https://github.com/eugenesiow/tritandb-kt/actions/workflows/ci.yml/badge.svg?branch=master)](https://github.com/eugenesiow/tritandb-kt/actions/workflows/ci.yml)
[![license](https://img.shields.io/github/license/eugenesiow/tritandb-kt)](LICENSE)
[![rust](https://img.shields.io/badge/rust-1.89%2B-orange)](rust-toolchain.toml)
[![paper](https://img.shields.io/badge/arXiv-1801.07947-b31b1b)](https://arxiv.org/abs/1801.07947)

**The high-performance time-series database in Rust.** TritanDB stores and queries time series (metrics, sensor readings, anything with a timestamp) quickly, in very little space and memory. It runs anywhere on ARM or x86, either **inside your program as a library** (like SQLite or DuckDB) or **as a server** that speaks the protocols your tools already use: InfluxDB line protocol, Prometheus, OpenTelemetry, Grafana, SQL.

It started in 2017 as a research project at the University of Southampton ([the paper](https://arxiv.org/abs/1801.07947)), a Kotlin database for small IoT devices. In 2026 it is being rebuilt from scratch in Rust, using the paper's ideas and current research in compression, storage and query engines.

**Documentation:** [tritandb.com/docs](https://tritandb.com/docs/) · [Quickstart](https://tritandb.com/docs/quickstart/) · [Server](https://tritandb.com/docs/server/) · [Python](https://tritandb.com/docs/python/) · [Node.js](https://tritandb.com/docs/node/)

## Fair warning

TritanDB is **young software that stores your data**, so please read this before trusting it with anything that matters.

- It is **before 1.0**. The on-disk format and the API may change between minor versions, and there is no migration tool yet.
- It is careful by design: every write is checksummed, writes are fsynced before they are acknowledged (by default), and crash recovery is tested with tens of thousands of simulated power failures on every commit. That lowers the risk; it does not remove it. **Test it on your own hardware and workload before you rely fully on it in prod, and keep backups.**
- Faster sync settings (`--sync 1`, for example) trade durability for speed: a crash can lose the last second of acknowledged writes. That is the point of the setting, but know you have chosen it.

## How it is built

The design, code and tests are written largely by AI, directed and reviewed by a human. Each design decision and its evidence is recorded in the [research wiki](wiki/index.md). See [How it is tested](#how-it-is-tested) for the tests.

## At a glance

- **Small on disk.** Modern float and integer compression (ALP, FastLanes bit-packing, Chimp), columnar blocks, and per-block summaries.
- **Fast to answer.** Aggregates over whole blocks (count, sum, avg, min, max, first, last, time-weighted average, M4 downsampling, counter increase and rate) come from stored summaries without reading the data: hour-aligned rollups of settled data do no disk reads at all.
- **Light.** No async runtime in the core, one writer thread, one runtime dependency in the core crates (for checksums), and a server binary under 15 MB.
- **Speaks your tools' language.** InfluxDB line protocol (v1/v2/v3 write APIs), OpenTelemetry metrics (OTLP over HTTP), Prometheus remote write and read, the Prometheus query API with PromQL, InfluxQL, and SQL with JSON, CSV or Arrow output. Grafana works with its built-in Prometheus data source.
- **Handles real-world data.** Late and out-of-order points are accepted. Rewriting a timestamp merges field by field (the last non-null value wins).

## Quick start: the server

Install it one of these ways:

```sh
# Prebuilt binary (Linux x86_64, aarch64 and armv7; macOS)
curl --proto '=https' --tlsv1.2 -LsSf https://github.com/eugenesiow/tritandb-kt/releases/latest/download/tritan-server-installer.sh | sh
# Homebrew (macOS and Linux); `brew services start tritandb` runs it in the background
brew install eugenesiow/tap/tritandb
# Container (amd64 and arm64)
docker run -p 8086:8086 -v tritandb:/data ghcr.io/eugenesiow/tritandb
# From source
cargo install tritan-server
```

Then start it:

```sh
tritan-server --dir data/ --listen 127.0.0.1:8086
```

Write a point with the current time, then query it with SQL, InfluxQL and PromQL:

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
- **OpenTelemetry Collector and SDKs:** use the OTLP/HTTP exporter with endpoint `http://localhost:8086` (SDKs: `OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://localhost:8086/v1/metrics`). Names follow Prometheus' OTLP conventions, so the same PromQL works for both.
- `tritan-server --help` lists every flag, including sync mode, retention, cache size and compaction. Server metrics are on `/metrics`.

More in the [server guide](https://tritandb.com/docs/server/).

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

`Db` can be cloned and shared between threads, and queries run in parallel. More in the [quickstart](https://tritandb.com/docs/quickstart/) and the guides to [writing](https://tritandb.com/docs/guides/write/) and [querying](https://tritandb.com/docs/guides/query/).

**Python:** `pip install tritandb` ([docs](https://tritandb.com/docs/python/)). **Node.js:** `npm install tritandb` ([docs](https://tritandb.com/docs/node/)).

## Performance, honestly

Our own measurements so far are on one Apple M-series laptop (ARM, NVMe) and, for TSBS against VictoriaMetrics, on an AWS m6id.4xlarge (x86, 16 vCPUs, local NVMe). **ARM servers and comparisons with QuestDB, InfluxDB 3 and DuckDB are not done yet.** The AWS runs are on spot instances, two rounds each, so treat them as indications rather than published results; the method is in the [benchmark runbook](wiki/synthesis/benchmark-environment.md).

| What | Result |
|---|---|
| Embedded ingest, 1.8M points | ~1.8M points/s, 6.4 bytes per point on disk |
| HTTP ingest, 4 clients | 0.48M points/s with an fsync per commit, 0.88M with `--sync 1` (VictoriaMetrics: 0.62M) |
| Query over 1 hour of one series, cold cache | 12–278 µs at p50, depending on the query |
| TSBS devops (100 hosts, 1 day) load | 7.1M values/s, 56 MB on disk after compaction (VictoriaMetrics: 53 MB) |
| Memory during HTTP ingest | 100–117 MB peak (VictoriaMetrics: 430 MB) |
| TSBS devops load on AWS x86 | 4.6M values/s, 370 MB peak memory (VictoriaMetrics: 3.9M, 1.7 GB) |
| TSBS devops queries on AWS x86 | all 11 query types at or ahead of VictoriaMetrics; `double-groupby-all` 10 ms (VictoriaMetrics: 14 ms) |

**Not measured yet:** more than 100 hosts, high-cardinality data, and queries outside the TSBS devops set. `cpu-max-all-8` is a tie, not a win. PromQL results on the same data match VictoriaMetrics exactly. Methods and details are in [the VictoriaMetrics comparison](wiki/systems/victoriametrics.md) and the [AWS campaign log](wiki/synthesis/benchmark-environment.md).

## How it is tested

- **Deterministic crash simulation:** every CI run replays 10,000 random workloads on a simulated disk that tears writes, loses unsynced data, fails fsyncs and cuts power at any I/O, including during recovery. No acknowledged write may be lost. A nightly job runs about 22 hours of new seeds.
- **Differential query testing:** every CI run checks 60,000 random queries against a simple reference implementation.
- **Fuzzed decoders:** every on-disk structure is tested with flipped bits and random bytes, and corruption must be reported.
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
| v0.2 | Server: InfluxDB, Prometheus, SQL and Arrow interfaces; benchmarks | Done |
| v0.2.x | Python and Node packages | Done: Python (0.2.1), Node (0.2.2) |
| v0.3 | OpenTelemetry (OTLP) ingest, native histograms in storage, PromQL and SQL | Done (0.3.0, 0.3.1) |
| v0.4 | Rollups, Parquet export, object-storage tiering, MQTT | Next |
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

[Apache License 2.0](LICENSE), which grants patent rights explicitly.

Each dependency is justified in [`DEPENDENCIES.md`](DEPENDENCIES.md):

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
