---
title: TritanDB rebuild plan (Rust, embedded-first)
type: synthesis
tags: [plan, roadmap, rust, architecture, engineering-charter]
sources: [lightweight-tsdb-blueprint, storage-engine-landscape, compression-landscape, query-and-indexing-landscape, lightweight-systems-landscape, query-wire-format-recommendation, tritandb-code-map]
updated: 2026-12-28
---

# TritanDB rebuild plan

**TL;DR.** We rebuild TritanDB in **Rust**, in this repository. The Kotlin code moves to `legacy/` and becomes a reference implementation. We build **embedded-library first**: codecs, then the block format, then the storage core, then the query core, all usable in-process like SQLite or DuckDB. The HTTP server is a thin layer on top. Each milestone ends with a measurable gate, and design questions the research left open are settled by measurement at a named milestone, not up front. The guiding rules are **minimal** (a small dependency budget, no async runtime in the core, one writer thread), **fast** (columnar 1024-value vectors, answer from summaries first), **efficient** (write each byte about twice, at most 20 MB idle RSS) and **best practice** (checksummed self-describing formats, fsync discipline, deterministic simulation testing from the first storage commit). The design itself is in [[lightweight-tsdb-blueprint]]. This page is the *how and in what order*.

## 1. Decisions taken (2026-12-28, by the project owner)
| Decision | Choice | Evidence |
|---|---|---|
| Language | **Rust**, as static musl binaries (armv7, aarch64, x86_64) | [[implementation-language-choice]], [[lightweight-systems-landscape]] |
| Repo | **Replace the legacy code**: the Kotlin sources move to `legacy/`; the new Cargo workspace becomes the repo root | — |
| First target | **Embedded library**, then server | [[lightweight-tsdb-blueprint]] §9 |

## 2. Engineering charter: what "minimal, fast, efficient, best practice" means here
1. **Dependency budget.** Core crates (`codec`, `format`, `storage`, `query`) depend only on `std` plus a short allow-list: `crc32c`, and later `roaring`, with `zstd` and `lz4_flex` behind features. Every new dependency needs a one-line justification in `DEPENDENCIES.md`. Server-only dependencies never leak into the core.
2. **No async runtime in the core.** The storage engine is synchronous: one writer thread, readers on immutable snapshots. Async lives only in the server crate, if at all ([[ring-buffer-ingestion]]).
3. **Nothing on disk changes after it is written.** Data files are immutable. State changes publish by atomic manifest rename. Every on-disk structure carries a magic number, a format version and a CRC32C, and is self-describing, so the index can always be rebuilt by scanning ([[storage-engine-landscape]]).
4. **Durability rules are non-negotiable.** Ack after the group-commit fsync. Any fsync error aborts the process and the WAL is replayed (never retry). Writes go temp file → fsync → rename → directory fsync ([[fsync-and-durability]], [[rebello-2020-fsync]]).
5. **No panics on input.** Every decoder and parser is fuzzed. `unsafe` is allowed only in codec kernels, with tests and Miri.
6. **Budgets are tested.** CI fails if the edge binary exceeds 15 MB, if idle RSS exceeds 20 MB, or if the benchmarks regress by more than 5%.
7. **Two profiles, one codebase.** Cargo features `edge` (default) and `cloud` (object store, io_uring, Flight, pgwire).
8. **Measure, then decide.** Every "open decision" has a named benchmark and a named milestone (§6).

## 3. Repository layout (target)
```
/                         Cargo workspace root
  crates/
    tritan-codec/         bit I/O, ΔΔ, Gorilla, Chimp, FOR+bit-pack (FastLanes layout), ALP, RLE/const, dictionary. Zero deps.
    tritan-format/        block + segment + index + manifest formats, summaries, CRC framing
    tritan-storage/       Io/Clock traits, WAL, catalog, head (time-window QRB), sealing, partitions, late overlays, recovery, retention
    tritan-query/         logical plan, vectorized operators, time-series functions (time_bucket, first/last, time_weight, M4, SMA, fill)
    tritan/               public embedded API (facade): Db, Writer, Scan
    tritan-server/        (M5) HTTP/1.1: line protocol, remote write, Prometheus API, SQL endpoint (json/jsonl/csv/arrow)
    tritan-sim/           deterministic simulation harness (simulated disk, clock, crashes)
  bench/                  codec lab + storage/query benches; dataset fetchers (SRBench, Shelburne, GreenTaxi, TSBS)
  legacy/                 the Kotlin TritanDB (src/, build.gradle, protobuf/, models/): reference implementation and golden-file generator
  paper/  wiki/           unchanged
```

## 4. Embedded API sketch (the M4 deliverable; it fixes the scope)
```rust
let db = Db::open("data/", Options::edge())?;                    // replays WAL, loads manifests
db.create_table(Table::new("weather")
    .tag("station").field_f64("temp", Interp::Linear).field_f64("wind", Interp::Locf))?;
let mut w = db.writer();                                          // single-writer handle
w.append("weather", &[("station", "KLAS")], ts_ms, &[Value::F64(23.4), Value::F64(5.1)])?;
w.commit()?;                                                      // group commit; returns after the durability point
let mut rows = db.query(Scan::table("weather")
    .filter_tag("station", "KLAS").time(t0..t1)
    .bucket(Duration::from_secs(3600), [Agg::Avg("temp"), Agg::Max("wind")]))?;
while let Some(batch) = rows.next_batch()? { /* columnar batch: ts: &[i64], cols: &[Column] */ }
```

## 5. Milestones
Each milestone can be released on its own and ends with a **gate**. Scope stays fixed and anything new goes to a later milestone.

### M0: Foundations
- `git mv` the Kotlin code into `legacy/`. Create the Cargo workspace, `rust-toolchain.toml`, CI (fmt, clippy `-D warnings`, test, cross-build for armv7/aarch64 musl, binary-size check) and `DEPENDENCIES.md`.
- **Golden files from the legacy code.** Build the Kotlin codec once, in a JDK 8 container, because Kotlin 1.1.3 won't build on a modern JDK ([[tritandb-code-map]]). Export (input, encoded bytes) pairs for ΔΔ and Gorilla. Golden files avoid a runtime dependency on the JVM. Fallback if the build fails: a naive Rust model as the oracle.
- Dataset fetchers and checksums for SRBench, Shelburne, GreenTaxi and TSBS-generated data.
- **Gate:** CI is green on 3 targets, and golden files are committed.

### M1: Codec lab (`tritan-codec`, `bench/codec`)
- Port ΔΔ and Gorilla from `legacy/.../CompressorFlatChunk.kt`, matching the golden files bit for bit. Add Chimp, FOR + FastLanes-layout bit-packing (+ zigzag-delta, ÷GCD, constant-step shortcut), ALP (+ ALP-RD fallback), RLE, constant and dictionary codecs ([[compression-landscape]]).
- Codecs are pure functions over `&[i64]` / `&[f64]` vectors of 1024 values. There is no I/O.
- Property tests cover round-trip bit-exactness, NaN, ±0, subnormals, i64 extremes and unsorted timestamps. Fuzz every decoder.
- **Reproduce paper Table 5** on the paper's datasets, then extend it with the new codecs. Measure on x86 and on a Pi 4/5: bits/value, encode and decode values/s.
- **Gate (decision):** pick the head codecs and the sealed codecs **from these measurements**. The default hypothesis is ΔΔ + Gorilla/Chimp in the head and FastLanes-FOR + ALP for sealed blocks. Record the result in the wiki. This closes blueprint open decision 6.

### M2: Block format (`tritan-format`)
- Columnar block: header (magic, version, series/device id, t_min, t_max, n, codec ids per column), one shared timestamp stream plus N field streams, all in 1024-value vectors, with CRC32C.
- **Summaries per field per block** (~100 B): count, sum, min, max, t_min_val, t_max_val, first, last, LOCF integral ([[zone-maps]], [[time-weighted-aggregation]]).
- Segment file (append-only, many series), `index.idx` (block directory + summaries) and MANIFEST (atomic rename).
- Readers use `pread` plus a bounded block cache ([[mmap-pitfalls]]).
- **Gate:** fuzzed decoders; a corrupt block is detected and skipped with an error, never a panic; the index can be rebuilt from segments alone. Sweep block sizes on SD and NVMe (16/64/256 KB). This closes open decision 2.

### M3: Storage core (`tritan-storage`, `tritan-sim`)
- `Io` and `Clock` traits (real and simulated) from the first line of code ([[deterministic-simulation-testing]]).
- WAL: 32 KiB pages, CRC32C records, one record per batch, group commit, modes `sync | batch=Nms | none`, abort on fsync error, truncate torn tails ([[write-ahead-log]]).
- Catalog of series and tables, with a WAL-protected log.
- Head: a per-series open block with a **time-window QRB** ([[quantum-reordering-buffer]]). Seal at 1024 rows, about 64 KB, or an hour boundary. Each series has a high-water mark. Older points go to **late overlays** per day partition ([[out-of-order-ingestion]]).
- Day partitions, retention by deleting whole directories, and a recovery path (WAL replay into the head).
- **Gate:**
  - 10k+ DST seeds per CI run and a 24 h nightly run: no acked point is ever lost and query results match the oracle after any crash.
  - At least 200k durable points/s on a Pi 4 at `batch=1s`.
  - Idle RSS ≤ 20 MB, and WAL replay under 5 s.
  - Report bytes written to flash per point.

### M4: Query core and embedded API (`tritan-query`, `tritan`), **v0.1 embedded release**
- Postings index per partition: symbol table, series table, sorted postings ([[inverted-index]]).
- Vectorized, batch-at-a-time operators: scan (time and tag pruning), filter, project, a k-way time merge of head + overlays + sealed blocks, and aggregates **answered from summaries for fully covered blocks**, decoding only the edge blocks ([[vectorized-execution]], [[query-on-compressed-data]]).
- Time-series functions: `time_bucket`, first/last, `time_weight`, M4, SMA/EMA (Eckner), fill (LOCF/linear), latest ([[m4-aggregation]], [[unevenly-spaced-time-series]]).
- Expose results as Arrow-compatible columnar batches.
- **Gate:**
  - Differential tests against the naive model and DuckDB on random data and random queries.
  - The paper's aggregation queries are answered from summaries alone.
  - Cold query < 50 ms for a 1 h range on a Pi.
  - Publish the crate.

### M5: Server (`tritan-server`), **v0.2**
- HTTP/1.1 only. Ingest: line protocol and Prometheus remote write 1.0, with a bounded queue that answers 429 when full ([[ingestion-protocols]]).
- Query: the Prometheus `/api/v1/query(_range)`, `/series` and `/labels` JSON API over a PromQL subset ([[promql]]), plus `/api/v1/sql` returning `json|jsonl|csv|arrow`. Results stream in about 1 MB batches, and a client disconnect cancels the query ([[query-wire-format-recommendation]]). SQL starts as a time-series subset (SELECT/WHERE time and tags/GROUP BY time_bucket/aggregates/fill).
- The server exposes its own metrics (`/metrics`) and a CLI.
- **Gate:**
  - TSBS IoT and devops load and queries run end to end.
  - Grafana works with its built-in Prometheus data source.
  - Benchmarks against QuestDB, InfluxDB 3 Core, VictoriaMetrics and SQLite/DuckDB at **equal durability** on a Pi and a cloud VM ([[benchmarking-methodology]]).

### M6: Edge↔cloud and operations, **v0.3**
- Day close: fold the late overlays into the partition, and optionally re-sort the segment.
- 1 h and 1 d rollup tiers maintained when blocks seal ([[downsampling-and-rollups]]).
- Parquet export.
- Shipping sealed blocks to object storage (`cloud` feature): content-hashed keys, a persisted cursor, and nothing deleted locally until it has been shipped ([[edge-cloud-sync]], [[object-storage-tiering]]).
- MQTT subscriber, OTLP ingest, and Arrow buffer compression (LZ4/zstd).
- **Gate:** Pi → S3 sync loses no data under power-pull tests. Measure the day-close re-sort's SD wear against its query gain; this closes open decision 3.

### M7: Optional surfaces (on demand)
- pgwire subset, Flight SQL (cloud only), and Prometheus remote read.
- A metadata catalog with a SOSA/Brick mapping, and a SPARQL front end that resolves series ids. This is the paper's [[map-match-operate]], kept as a thin translation layer.
- A forecast plug-in: ETS built in, ONNX Chronos-Bolt optional ([[in-database-forecasting]]).

## 6. Open decisions and where each is settled
| # | Question | Settled at | By |
|---|---|---|---|
| 1 | Codec set for the head and for sealed blocks | M1 gate | Table 5 reproduction + ARM measurements |
| 2 | Block size (16/64/256 KB) and summary granularity (vector vs block) | M2 gate | SD vs NVMe sweep |
| 3 | Day-close re-sort: yes or no | M6 gate | Flash bytes written vs query latency |
| 4 | Adaptive late-data separation | M3/M6 | Delay histogram on real gateway traces ([[kang-2022-iotdb-separation]]) |
| 5 | `pread` + cache vs mmap for sealed reads | M2 gate | Pi 1 GB RSS and latency test |
| 6 | Hand-written HTTP/SQL/Arrow IPC vs hyper/sqlparser-rs/arrow-rs | M5 start | Binary size and RSS budget vs effort. Default: hand-write the Arrow IPC writer, use `promql-parser` |
| 7 | WAL batch default on SD cards | M3 gate | Measured fsync latency on SD |

## 7. Risks
| Risk | Mitigation |
|---|---|
| The legacy Kotlin code won't build, so there is no oracle | Golden files generated in a JDK 8 container at M0; a naive Rust model as the primary oracle in any case |
| ALP and FastLanes complexity delays M1 | The fallback stack (ΔΔ + Gorilla/Chimp + FOR) is enough to ship M2–M4. Codec ids in the format allow upgrades later. |
| Scope creep in SQL and PromQL | Subsets defined by TSBS and the paper's queries; anything beyond them goes to the backlog |
| SD-card behaviour differs from what the research suggests | Real-hardware tests at every gate (Pi 4 with SD and with SSD) |
| Over-engineering the edge build | CI budgets (binary size, RSS) fail the build |

## 8. First pull requests
1. `chore: move Kotlin implementation to legacy/` (pure `git mv`, nothing else).
2. `build: cargo workspace + CI + cross targets + size budget`.
3. `codec: bit I/O + delta-of-delta + Gorilla, matched against legacy golden files`.
4. `bench: dataset fetchers + codec lab harness (reproduce paper Table 5)`.

## See also
[[lightweight-tsdb-blueprint]] · [[tritandb-code-map]] · [[compression-landscape]] · [[storage-engine-landscape]] · [[query-and-indexing-landscape]] · [[lightweight-systems-landscape]] · [[query-wire-format-recommendation]] · [[benchmarking-methodology]]

## References
All design claims link to wiki pages that hold the primary citations. All performance figures are **targets**, not measurements.
