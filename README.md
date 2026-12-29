TritanDB
========

**TritanDB** is a minimal, fast and efficient time-series database built on state-of-the-art
algorithms. It runs anywhere on ARM or x86, as an embedded library or as a server.

> **Status: rebuild in progress.** TritanDB is being rebuilt from scratch in Rust as an
> embedded-first engine using state-of-the-art techniques, following the research and plan in
> [`wiki/`](wiki/index.md). Benchmarks target today's leading time-series databases. The original
> 2017 Kotlin/JVM implementation remains in git history (`master`).
>
> Releases before 1.0 may change the on-disk format and the API between minor versions.

- Paper: Siow et al., *TritanDB: Time-series Rapid Internet of Things Analytics* (2018),
  [`paper/1801.07947v1.pdf`](paper/1801.07947v1.pdf) / [arXiv:1801.07947](https://arxiv.org/abs/1801.07947)
- Design: [`wiki/synthesis/lightweight-tsdb-blueprint.md`](wiki/synthesis/lightweight-tsdb-blueprint.md)
- Plan and milestones: [`wiki/synthesis/rebuild-plan.md`](wiki/synthesis/rebuild-plan.md)

## Layout

| Path | What |
|---|---|
| `crates/tritan-codec` | Codecs: ALP / ALP-RD floats, FOR / delta integers with FastLanes bit-packing (sealed vectors); delta-of-delta and Chimp (streaming head) |
| `crates/tritan-format` | On-disk format: columnar blocks with per-field summaries, segment files, per-segment index files, atomic manifest, LRU block cache; the `Io`/`Clock` environment boundary |
| `crates/tritan-storage` | Storage engine: WAL, catalog, per-series hourly head buffers, sealing into day partitions, checkpoints, retention, crash recovery |
| `crates/tritan-query` | Query engine: tag filters over postings, raw scans, aggregates (count, sum, avg, min, max, first, last, time-weighted average, M4) per `time_bucket` answered from block summaries, fill, Eckner SMA/EMA |
| `crates/tritan` | The embedded API: a thread-safe `Db` handle, `Writer` batches, `Query` builder, columnar `RecordBatch` results |
| `crates/tritan-server` | The HTTP server: InfluxDB line protocol, Prometheus remote write/read and query API (PromQL), SQL with json/jsonl/csv/Arrow output, InfluxQL |
| `crates/tritan-sim` | Deterministic simulation: fault-injecting file system (torn and lost writes, fsync errors, power loss, process crashes) and a manual clock |
| `wiki/` | LLM-maintained research wiki ([index](wiki/index.md)) |
| `paper/` | The TritanDB paper |


## Use it as a library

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

Writes to an existing timestamp merge field by field: the last non-null value wins.

## Run the server

```sh
cargo run --release -p tritan-server -- --dir data/ --listen 127.0.0.1:8086
curl -XPOST 'localhost:8086/write?precision=s' --data-binary 'cpu,host=a usage=12.5 1767225600'
curl -G localhost:8086/api/v1/sql --data-urlencode "q=SELECT time_bucket('1 hour', time) AS t, avg(usage) FROM cpu GROUP BY t" -d format=csv
curl -G localhost:8086/query --data-urlencode "q=SELECT mean(usage) FROM cpu WHERE time > now() - 1h GROUP BY time(5m)"
curl -G localhost:8086/api/v1/query --data-urlencode 'query=rate(cpu_usage[5m])'
```

Prometheus can use it as a remote-write target (`/api/v1/write`) and Grafana as a Prometheus
data source. Writes are fsynced before they are acknowledged unless `--sync <secs>` is given;
`--help` lists the other flags. Metrics for the server itself are on `/metrics`.

## Build

```sh
cargo run --release -p tritan-codec --example throughput   # codec ratio and speed on synthetic data
cargo run --release -p tritan-format --example block_sweep  # block size sweep: size, write, scan, query
cargo run --release -p tritan-storage --example ingest      # durable ingest, write amplification, recovery
cargo run --release -p tritan --example cold_query          # 1-hour query latency, cold block cache
```


```sh
cargo test --workspace
TRITAN_DST_SEEDS=10000 cargo test --release -p tritan-storage --test dst   # crash simulation
TRITAN_QUERY_SEEDS=3000 cargo test --release -p tritan-query --test differential  # queries vs oracle
cargo clippy --workspace --all-targets -- -D warnings
```

The toolchain is pinned in `rust-toolchain.toml`. CI also cross-compiles for
`aarch64-unknown-linux-musl`, `armv7-unknown-linux-musleabihf` and `x86_64-unknown-linux-musl`.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
