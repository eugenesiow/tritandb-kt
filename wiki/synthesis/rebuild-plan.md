---
title: TritanDB rebuild plan (Rust, embedded-first)
type: synthesis
tags: [plan, roadmap, rust, architecture, engineering-charter]
sources: [lightweight-tsdb-blueprint, storage-engine-landscape, compression-landscape, query-and-indexing-landscape, lightweight-systems-landscape, query-wire-format-recommendation, tritandb-code-map]
updated: 2026-12-30
---

# TritanDB rebuild plan

> **Repositioned (2026-12-28, owner's decision):** TritanDB is no longer an edge-device TSDB. It is a minimal, fast, efficient time-series database that runs anywhere on ARM or x86, usable as a library or a server, built on state-of-the-art algorithms. Raspberry Pi, SD-card and edge-specific gates and budgets are dropped. Older wiki pages that assume an edge target are kept as research context.

**TL;DR.** We rebuild TritanDB from scratch in **Rust**, in this repository, with state-of-the-art techniques and no legacy baseline (the 2017 Kotlin code stays in git history on `master`). We build **embedded-library first**: codecs, then the block format, then the storage core, then the query core, all usable in-process like SQLite or DuckDB. The HTTP server is a thin layer on top. Each milestone ends with a measurable gate, and design questions the research left open are settled by measurement at a named milestone, not up front. The guiding rules are **minimal** (a small dependency budget, no async runtime in the core, one writer thread), **fast** (columnar 1024-value vectors, answer from summaries first), **efficient** (write each byte about twice, at most 20 MB idle RSS) and **best practice** (checksummed self-describing formats, fsync discipline, deterministic simulation testing from the first storage commit). The design itself is in [[lightweight-tsdb-blueprint]]. This page is the *how and in what order*.

## 1. Decisions taken (2026-12-28, by the project owner)
| Decision | Choice | Evidence |
|---|---|---|
| Language | **Rust**, as static musl binaries (armv7, aarch64, x86_64) | [[implementation-language-choice]], [[lightweight-systems-landscape]] |
| Repo | **Replace the legacy code**: the new Cargo workspace is the repo root | — |
| First target | **Embedded library**, then server | [[lightweight-tsdb-blueprint]] §9 |
| License | **Apache-2.0** | — |
| Legacy code | **No replication or legacy baseline.** The Kotlin code is removed from the rebuild branch (it stays in git history on `master`). Benchmarks compare against today's leading TSDBs, not the 2017 code. | Decided 2026-12-28; supersedes the "reference oracle" role below |
| Ambition | State-of-the-art algorithms and implementations; complete, thorough wire formats; still minimal and efficient | — |
| Target | **Runs anywhere on ARM or x86** (64-bit Linux and macOS first); a solid library *and* server. Not edge-specific: no Pi or SD-card gates | Decided 2026-12-28 |
| Language bindings | **Python, then Node**, as in-process wrappers over the `tritan` crate (PyO3 + maturin, napi-rs), after M5 so the API has settled. No hand-written C ABI until a Go or C# user asks for one | Decided 2026-12-29; milestone M5b |

## 2. Engineering charter: what "minimal, fast, efficient, best practice" means here
1. **Dependency budget.** Core crates (`codec`, `format`, `storage`, `query`) depend only on `std` plus a short allow-list: `crc32c`, and later `roaring`, with `zstd` and `lz4_flex` behind features. Every new dependency needs a one-line justification in `DEPENDENCIES.md`. Server-only dependencies never leak into the core.
2. **No async runtime in the core.** The storage engine is synchronous: one writer thread, readers on immutable snapshots. Async lives only in the server crate, if at all ([[ring-buffer-ingestion]]).
3. **Nothing on disk changes after it is written.** Data files are immutable. State changes publish by atomic manifest rename. Every on-disk structure carries a magic number, a format version and a CRC32C, and is self-describing, so the index can always be rebuilt by scanning ([[storage-engine-landscape]]).
4. **Durability rules are non-negotiable.** Ack after the group-commit fsync. Any fsync error aborts the process and the WAL is replayed (never retry). Writes go temp file → fsync → rename → directory fsync ([[fsync-and-durability]], [[rebello-2020-fsync]]).
5. **No panics on input.** Every decoder and parser is fuzzed. `unsafe` is allowed only in codec kernels, with tests and Miri.
6. **Budgets are tested.** CI fails if the server binary exceeds 15 MB, if idle RSS exceeds 20 MB, or if the benchmarks regress by more than 5%.
7. **One build, optional features.** A small default build; heavier surfaces (object store, io_uring, Flight, pgwire) sit behind Cargo features.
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
    tritan-py/            (M5b) Python bindings: PyO3 + maturin, Arrow C Data Interface results
    tritan-node/          (M5b) Node bindings: napi-rs, async queries off the event loop
    tritan-sim/           deterministic simulation harness (simulated disk, clock, crashes)
  bench/                  codec lab + storage/query benches; dataset fetchers (SRBench, Shelburne, GreenTaxi, TSBS)
  paper/  wiki/           unchanged
```

## 4. Embedded API sketch (the M4 deliverable; it fixes the scope)
```rust
let db = Db::open("data/", Options::default())?;                    // replays WAL, loads manifests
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
- Remove the Kotlin code (no legacy baseline). Create the Cargo workspace, `rust-toolchain.toml`, CI (fmt, clippy `-D warnings`, test, cross-build for armv7/aarch64 musl, binary-size check) and `DEPENDENCIES.md`.
- ~~Golden files from the legacy code~~: dropped (no legacy baseline). The oracle is a naive in-memory Rust model, plus differential tests against DuckDB.
- Dataset fetchers and checksums for SRBench, Shelburne, GreenTaxi and TSBS-generated data.
- **Gate:** CI is green on 3 targets, and golden files are committed.

### M1: Codec lab (`tritan-codec`, `bench/codec`)
- **Done (2026-12-28):** head codecs ΔΔ + Chimp; sealed vectors FOR / delta + FOR with FastLanes-layout bit-packing, and ALP with an ALP-RD fallback (`crates/tritan-codec`). Still to do: ÷GCD for timestamps, RLE/dictionary cascades, booleans and strings, and performance tuning to the papers' numbers. First measurement on synthetic data (Apple M-series): ALP 5.5 bits/value at 96 M/s encode and 632 M/s decode (encode tuned on 2026-12-29 to 406 M/s for block columns, see M3 follow-ups); timestamps 6.2 bits/value at 744 M/s encode and 471 M/s decode ([[compression-landscape]]).
- Codecs are pure functions over `&[i64]` / `&[f64]` vectors of 1024 values. There is no I/O.
- Property tests cover round-trip bit-exactness, NaN, ±0, subnormals, i64 extremes and unsorted timestamps. Fuzz every decoder.
- **Codec lab:** compare against the reference implementations (CWI ALP, FastLanes, DuckDB, pcodec, zstd) and the codecs inside today's TSDBs, on public datasets (the ALP/FCBench suites, TSBS, the paper's datasets). Measure on x86 and on a Pi 4/5: bits/value, encode and decode values/s.
- **Gate (decision):** pick the head codecs and the sealed codecs **from these measurements**. The default hypothesis is ΔΔ + Gorilla/Chimp in the head and FastLanes-FOR + ALP for sealed blocks. Record the result in the wiki. This closes blueprint open decision 6.

### M2: Block format (`tritan-format`)
- **Done (2026-12-28):** `crates/tritan-format`. Columnar block (`TRBK`: shared timestamp stream, typed F64/I64/Bool/Str columns with validity bitmaps, per-field summaries, CRC32C), segment files (`seg-N.tsb`, `pread`, scan with resync past corrupt blocks and torn-tail detection, writer poisoned after any I/O error), **one immutable index file per segment** (`seg-N.tix`) instead of one mutable `index.idx`, so the index is immutable, rebuildable per segment, and never rewritten, atomic `MANIFEST`, and a byte-bounded LRU block cache. One new dependency: `crc32c`. The gate passed: 14 integration tests cover every-bit-flip detection on blocks and manifests, mutation and garbage fuzzing of every decoder, scan with mid-file corruption and a torn tail, index rebuild equal to the written index, and index lookup against brute force with overlapping blocks.
- **Block-size sweep** (`examples/block_sweep.rs`; 50 devices × 200k rows × 6 float fields, Apple M-series NVMe, 32 MB block cache; *our measurement*):

  | Target | Rows/block | B/value (all files) | Write (raw MB/s, with fsync) | Scan (M values/s) | 15-min range query (µs, warm) | Uncached (µs) | Summary aggregate per series (µs) |
  |---|---|---|---|---|---|---|---|
  | 16 KB | 2,641 | 0.924 | 588 | 719 | 13 | 13 | 3.4 |
  | 64 KB | 10,564 | 0.877 | 677 | 766 | 35 | 41 | 0.35 |
  | 256 KB | 42,259 | 0.865 | 721 | 807 | 125 | 145 | 0.12 |

  **Default: 64 KB.** It is within 1.4% of 256 KB on size and 5% smaller than 16 KB, with ~3.5× lower narrow-query latency than 256 KB. Narrow queries scale with block size (a whole block is read, verified and decoded), and summary aggregates scale with block count. Per-vector summaries are deferred until query profiling asks for them.
- Columnar block: header (magic, version, series/device id, t_min, t_max, n, codec ids per column), one shared timestamp stream plus N field streams, all in 1024-value vectors, with CRC32C.
- **Summaries per field per block** (~100 B): count, sum, min, max, t_min_val, t_max_val, first, last, LOCF integral ([[zone-maps]], [[time-weighted-aggregation]]).
- Segment file (append-only, many series), `index.idx` (block directory + summaries) and MANIFEST (atomic rename).
- Readers use `pread` plus a bounded block cache ([[mmap-pitfalls]]).
- **Gate:** fuzzed decoders; a corrupt block is detected and skipped with an error, never a panic; the index can be rebuilt from segments alone. Sweep block sizes (16/64/256 KB). This closes open decision 2.

### M3: Storage core (`tritan-storage`, `tritan-sim`)
- **Done (2026-12-28).**
  - `Io` and `Clock` traits live in `tritan-format::io`, and the segment, index and manifest code is generic over them.
  - **WAL:** 32 KiB pages of CRC32C fragments, with consecutive LSNs checked for gaps. Replay streams the file in page-aligned chunks.
  - **Catalog:** WAL records, plus snapshots published in the manifest.
  - **Head:** buffers per series *and per hour* (decided below).
  - **Partitions:** one directory per UTC day.
  - **Checkpoint:** seal everything, publish the segments, catalog and WAL position in one root `MANIFEST`, then delete the WAL.
  - **Retention** works by floor and whole-directory deletion, and later writes below the floor are refused.
  - **Poisoning:** after any write-path I/O error the database refuses work until it is reopened (never retry an fsync).
  - **Timestamp precision** (s, ms, µs or ns) is fixed per database.
- **Head design decision.** The head uses buffers per series and per hour, instead of a fixed-window QRB plus a high-water mark.
  - A point goes to the buffer of its hour and is sorted at seal time, so points are never rejected and a block never spans an hour or a day.
  - A buffer seals when full, once the series' newest point is more than `reorder_window` (default 60 s) past the buffer's hour, or at a checkpoint.
  - Buffers created for hours already behind the window are "late": they seal only when full or at a checkpoint, so stragglers do not produce a stream of tiny blocks. This is simpler than the QRB and has no reject path.
- **Gate results** (*our measurements*, Apple M-series, NVMe):
  - **Simulation testing:** 20,000 seeds, about 346k simulated crashes, no failures.
    - Power loss can tear or drop unsynced writes and directory entries. A process crash keeps the page cache.
    - Faults injected: fsync errors that drop dirty pages, short writes, and crashes at any I/O, including mid-checkpoint and mid-recovery.
    - Oracle: after every recovery, nothing reported durable is lost, and the state equals the model at the recovered LSN.
    - CI runs 10k seeds per push.
  - **Harness check:** planted durability bugs are caught (checkpoint LSN off by one, segment not synced, replayed WAL not synced, missing directory sync on first open).
  - **Bugs found and fixed:**
    - A segment header read mapped any I/O error to "corrupt".
    - The first open did not sync the parent directory when the database directory already existed. After a process crash followed by power loss, that could silently re-create an empty database.
  - **Syncs removed:** two directory syncs that the harness proved redundant.
  - **Ingest** (`examples/ingest.rs`; 1000 series × 1000 points × 6 float fields, batches of 5000):

    | Sync mode | Points/s | Values/s |
    |---|---|---|
    | fsync per batch | 0.95 M | 5.7 M |
    | Interval (1 s) | 4.1 M | 24.9 M |
    | Never | 4.3 M | 26.0 M |

  - **Write amplification:** 72 B/point of WAL plus 6.6 B/point of blocks. On disk after checkpoint: 8.95 B/point, or 1.5 B/value.
  - **Recovery:** 72 MB of WAL replayed in 0.15 s (6.7 M points/s).
  - **Memory:** idle RSS after opening a checkpointed database with 1M points is 5.2 MB, which meets the ≤ 20 MB target.
- **Follow-ups:**
  - **Done (2026-12-29): compressed head buffers.** Every `head_chunk_rows` rows (default 1024, one codec vector), a buffer encodes its rows as a chunk with the sealed-block codecs. Scans and seals decode the chunks. Our measurements (1000 series × 3000 points, 6 float fields, sync off):

    | `head_chunk_rows` | Points/s | Head B/point |
    |---|---|---|
    | 256 | 3.2 M | 11.6 |
    | 1024 (default) | 5.0 M | 24.4 |
    | no chunks | 4.8 M | 62.0 |

    Profiling showed that ALP exponent search dominated chunk encoding. The fix keeps the top 5 candidates instead of sorting all 190, and stops scoring a candidate once its exceptions alone rule it out. A test checks that it picks the same exponents as the full sort. Block encoding no longer copies timestamps per column, and the summary integral avoids i128. With these fixes, the default ingest runs at 5.3 M points/s unsynced (was 4.3 M) and 1.06 M points/s with an fsync per batch (was 0.95 M); 72 MB of WAL replays in 0.10 s (was 0.15 s). DST passed 10k seeds, with chunk sizes from 1 to 32 rows.
  - **Done (2026-12-29): smaller WAL records.** Series and timestamps are zigzag-varint deltas from the previous row, integers are varints, and a float that is a short decimal is stored as its digits (`d / 10^e`, e ≤ 10), only when that gives back exactly the same bits; other floats stay raw. Records stay self-contained, with no per-series state. We measured, on the same benchmark: WAL 72 → 21.8 B/point; unsynced ingest 5.3 → 9.4 M points/s; fsync per batch 1.06 → 1.09 M points/s; recovery of 1M points 0.10 → 0.12 s (decoding varints costs a little more per byte). A columnar per-series layout would shrink records further, at the cost of regrouping every batch.
  - **Done (2026-12-29): ALP encode tuning.** Three changes. (1) The first-level search keeps the top 5 candidates and stops scoring a candidate early, instead of sorting all 190. (2) The per-value loop is branch-free, so it vectorises. (3) Within a block column, later vectors choose only among the first vector's candidates, adapting the paper's row-group search; a vector they cannot encode exactly gets a fresh search. Tests check that (1) and (2) give byte-identical output. Encode went from 96 to 406 M values/s for 8192-value columns (196 M/s for a single vector), and compression held at 5.5 bits/value (64 KB blocks: 0.877 → 0.874 B/value). With 3000-row buffers, unsynced ingest is 7.0 M points/s.
  - **Done (2026-12-29): nightly DST.** `.github/workflows/dst-nightly.yml` runs 4 shards × 5.5 h (about 22 h of simulation) on fresh seeds each night. Each day and shard pick a disjoint 2^32-seed range, and `TRITAN_DST_SECONDS` bounds the run by wall time. Locally that is about 80 seeds/s per core, so roughly 6M seeds a night.
  - **Done (2026-12-29): last write wins, per field** (owner's decision, InfluxDB-style). A write to an existing (series, timestamp) merges field by field: the last non-null value in WAL order wins, and a null does not erase. Merging happens when a head chunk freezes, when a buffer seals, and when a scan reads blocks oldest first, in `(file_id, offset)` order, then the head. That order is write order because file ids only grow, a series-hour has at most one open buffer, and segments sealed after the last checkpoint are rebuilt from the WAL on recovery. The DST model merges the same way and 20% of DST rows rewrite earlier points. Planting either bug (blocks read in `t_min` order, or first write wins) fails at seed 0. 10k seeds pass. Future compaction must keep this order.
  - **Concurrent readers** on snapshots (M4).
- `Io` and `Clock` traits (real and simulated) from the first line of code ([[deterministic-simulation-testing]]).
- WAL: 32 KiB pages, CRC32C records, one record per batch, group commit, modes `sync | batch=Nms | none`, abort on fsync error, truncate torn tails ([[write-ahead-log]]).
- Catalog of series and tables, with a WAL-protected log.
- Head: a per-series open block with a **time-window QRB** ([[quantum-reordering-buffer]]). Seal at 1024 rows, about 64 KB, or an hour boundary. Each series has a high-water mark. Older points go to **late overlays** per day partition ([[out-of-order-ingestion]]).
- Day partitions, retention by deleting whole directories, and a recovery path (WAL replay into the head).
- **Gate:**
  - 10k+ DST seeds per CI run and a 24 h nightly run: no acked point is ever lost and query results match the oracle after any crash.
  - Durable ingest throughput at `batch=1s` measured on ARM and x86 and reported against the leading TSDBs.
  - Idle RSS ≤ 20 MB, and WAL replay under 5 s.
  - Report bytes written to disk per point (write amplification).

### M4: Query core and embedded API (`tritan-query`, `tritan`), **v0.1 embedded release**
- Postings index per partition: symbol table, series table, sorted postings ([[inverted-index]]).
- Vectorized, batch-at-a-time operators: scan (time and tag pruning), filter, project, a k-way time merge of head + overlays + sealed blocks, and aggregates **answered from summaries for fully covered blocks**, decoding only the edge blocks ([[vectorized-execution]], [[query-on-compressed-data]]).
- Time-series functions: `time_bucket`, first/last, `time_weight`, M4, SMA/EMA (Eckner), fill (LOCF/linear), latest ([[m4-aggregation]], [[unevenly-spaced-time-series]]).
- Expose results as Arrow-compatible columnar batches.
- **Gate:**
  - Differential tests against the naive model and DuckDB on random data and random queries.
  - The paper's aggregation queries are answered from summaries alone.
  - Cold query < 10 ms for a 1 h range of one series (ARM and x86).
  - Publish the crate.
- **Done (2026-12-29), except the DuckDB differential, x86 numbers and publishing:** `crates/tritan-query` and `crates/tritan`.
  - **Postings:** sorted series-id lists per table and per tag (key, value), in the catalog, rebuilt on open from the snapshot and the WAL. Filters are Eq, In and Ne; Ne matches a missing tag. One catalog-wide index replaces per-partition postings until churn calls for them.
  - **Aggregates on summaries:** each series becomes time-ordered, non-overlapping pieces, each a summary per field. A sealed block that lies inside one bucket and the query range, and overlaps no other block or head point, contributes its stored summary without being read. Under last write wins, no other condition is needed. Everything else is decoded, merged and summarised. Pieces join with `Summary::append`, which bridges the LOCF integral and is property-tested against `compute` over the whole. Tag groups use `Summary::combine`. Head buffers are per hour, so blocks never span an hour: **hour-aligned resampling of checkpointed data does no I/O.** This fixes the paper's limitation that size-based blocks forced resampling to scan every block.
  - **Functions:** `time_bucket` (epoch-aligned); count, sum, avg, min, max, first, last, time-weighted average and M4 (8 columns); group per series, per tag values or overall; fill none, null, LOCF or linear; Eckner last-point SMA and EMA on raw scans; `Query::latest`.
  - **Results:** `RecordBatch`es, one per group, of dense typed arrays with validity, which map one to one onto Arrow arrays. Results are materialised per query; streaming waits for M5.
  - **Concurrency:** the `tritan::Db` handle is `Send + Sync`, with a `RwLock` around the engine. Queries run in parallel on a consistent state, and a commit waits for running queries. Lock-free snapshot readers are deferred until profiles show writers waiting on long queries.
  - **Gate results** (our measurements, Apple M-series, ARM):
    - Differential test against a naive oracle that computes from `Db::scan`: 60k random queries match (random filters, ranges, buckets, aggregates, groups and fills, over data with rewrites, stragglers, NaNs and checkpoints). Planting a bug in each of the 9 exactness conditions makes it fail. **DuckDB differential pending** (DuckDB is not installed here).
    - The paper's aggregations: on default options, hourly, 6-hourly and daily buckets and whole-day aggregates do **zero I/O**; an arbitrary range reads at most its two edge blocks per series (`paper_aggregations_use_summaries`).
    - Cold query over 1 h of one series (`examples/cold_query`, cold block cache, warm OS cache), on 50 series × 2 days at 1 s (8.6M points):

      | Query | p50 | p99 |
      |---|---|---|
      | Raw | 51 µs | 108 µs |
      | 1-min buckets | 278 µs | 412 µs |
      | Whole-hour aggregate | 12 µs | 31 µs |

      Gate: < 10 ms. **x86 numbers pending.**
    - **First benchmark sanity check (owner's choice: the smallest leading TSDB):** VictoriaMetrics single-node, on the same 1.8M-point line-protocol file. TritanDB is 35% smaller on disk (6.4 vs 9.9 B/point) and ingests about 3× faster embedded (1.8M vs 0.6M points/s over HTTP), with identical sanity aggregates. Query latency waits for M5's HTTP server. Details in [[victoriametrics]]; the harness is in `bench/`.
    - **Publishing to crates.io is pending the owner's go-ahead.** The `tritan` crate has package metadata. Publishing also needs the internal crates published, or vendored.

### M5: Server (`tritan-server`), **v0.2**
Wire formats must be *complete and thorough* (owner's decision): full Prometheus HTTP API, remote write (1.0 and 2.0) and remote read; the InfluxDB v1/v2/v3 write and query HTTP APIs, including line protocol; OTLP metrics; and Arrow IPC streams. pgwire and Flight SQL follow in M7 ([[query-wire-format-recommendation]], [[ingestion-protocols]]).

- HTTP/1.1 only. Ingest: line protocol and Prometheus remote write 1.0, with a bounded queue that answers 429 when full ([[ingestion-protocols]]).
- Query: the Prometheus `/api/v1/query(_range)`, `/series` and `/labels` JSON API over a PromQL subset ([[promql]]), plus `/api/v1/sql` returning `json|jsonl|csv|arrow`. Results stream in about 1 MB batches, and a client disconnect cancels the query ([[query-wire-format-recommendation]]). SQL starts as a time-series subset (SELECT/WHERE time and tags/GROUP BY time_bucket/aggregates/fill).
- The server exposes its own metrics (`/metrics`) and a CLI.
- **Gate:**
  - TSBS IoT and devops load and queries run end to end.
  - Grafana works with its built-in Prometheus data source.
  - Benchmarks against QuestDB, InfluxDB 3 Core, VictoriaMetrics and SQLite/DuckDB at **equal durability** on ARM and x86 machines ([[benchmarking-methodology]]), on the AWS setup in [[benchmark-environment]], with gate numbers run on-demand.
- **Status (2026-12-29): surfaces built, gate pending.**
  - Ingest: line protocol on InfluxDB v1 `/write`, v2 `/api/v2/write` and v3 `/api/v3/write_lp` (gzip, all precisions); Prometheus remote write 1.0 and 2.0. Schema on write: tables gain fields as they arrive. One writer thread with group commit; requests are atomic; a full queue answers 429.
  - Query: the Prometheus API over a PromQL subset with Prometheus 3 window semantics; remote read (sample responses); SQL on `/api/v1/sql` and `/api/v3/query_sql` (json, jsonl, csv, Arrow IPC); InfluxQL on `/query` (InfluxDB 1.x JSON, `SHOW` metadata, regex and OR tag filters) and `/api/v3/query_influxql`. A disconnect cancels the query.
  - Hand-written HTTP/1.1, JSON, snappy, protobuf, FlatBuffers/Arrow IPC and both parsers (open decision 6). The only new dependencies are `regex-lite` and `miniz_oxide`. Release binary: 1.3 MB (macOS arm64).
  - Deferred: OTLP metrics (M6), remote read's streamed chunk responses, Flux and the v2 query API (deprecated upstream).
  - **Pulled forward from M6 (owner's decision, 2026-12-30)**, because remote-write counters benefit now and OTLP will reuse them ([[otlp-metrics-design]]):
    - **Temporality-aware `increase(field)` and `rate(field)` in SQL** (and InfluxQL where it maps), with cumulative semantics and resets from value decreases. The delta dispatch on `__temporality__` waits for OTLP, but the function shape is fixed now.
    - **A reset-adjusted increase in each block summary for counter fields,** so cumulative `increase`/`rate` over settled data are answered from summaries the way delta sums are. Measure the encode cost of computing it for every numeric field against only fields marked as counters. Remote write 2.0's created timestamp is kept as `start_time` where present, for exact resets.
    - *Gate addition:* PromQL `rate`/`increase` over whole blocks of TSBS counters do no disk reads, and their answers match VictoriaMetrics.
    - **Built (2027-01-01, with OTLP):** SQL `increase`/`rate` with the delta dispatch, and block format 2, whose numeric summaries carry the reset-adjusted increase (a NaN breaks the chain, so `append` stays exact). Computed for every numeric field: fused into the summary loop it costs 2–3% of block write throughput (`block_sweep`, interleaved runs against 0.2.5), so marking counter fields is not needed. Version 1 blocks still read; counters decode them (fixture `crates/tritan/tests/fixtures/db-0.2.5`). Property tests (`append` against `compute`), the query differential oracle and mutation checks cover it. Still open: PromQL `rate`/`increase` read samples, not summaries.
  - Measured (Apple M-series, 1.8M-point file, 4 clients): HTTP ingest 0.48M points/s with an fsync per commit, 0.88M with `--sync 1`; VictoriaMetrics reaches 0.62M. Peak server RSS during that ingest: 113–117 MB with an fsync per commit and 100 MB with 1 s sync (embedded: 80 MB; VictoriaMetrics: 430 MB), down from 150–170 MB once each request became one compact batch of interned names instead of strings per point.
  - **Gate run (2026-12-30), Apple M-series:**
    - **TSBS devops** (scale 100, 1 day, 87M values) loads end to end at 5.9M values/s with an fsync per commit. All 15 query types run over InfluxQL. Answers match the generated data, checked independently for 4 types. Two features were added to get there: field filters (`WHERE usage_user > 90`) and delayed metric-name removal for PromQL.
    - **Grafana 13.4.1:** its built-in Prometheus data source passes the health check. Range and instant panels, the metric browser, label values and series work through Grafana's proxy.
    - **VictoriaMetrics, on the same data:** PromQL answers are identical. TritanDB ingests 19% faster with 60% less memory, and small queries are level. Disk was 3.1× larger and all-host aggregations 5–9× slower, both from block fragmentation; details in [[victoriametrics]].
    - **Day-close compaction (2026-12-30), pulled forward from M6.** At a checkpoint, a UTC day that closed more than the late-write window ago (by the newest timestamp seen or the clock) is rewritten into one segment, once it holds at least twice the blocks it needs. Each series' blocks are merged oldest first, so last write wins per field still holds. Output blocks are aligned to k hours, with k the most hours whose rows fit one block. The new segment and index are synced and the manifest swaps them in; only then are the old files deleted. DST and the query differential cover it, and three planted bugs (deleting before the manifest, newest-first merge, stale index entries) are caught. TSBS day: 160 → 56 MB (VictoriaMetrics: 53 MB), 35,700 blocks → 1,800, in 1.7 s.
    - Compaction exposed three query costs, now fixed: blocks crossing the range edge went through the row merge; blocks were decoded whole for one field (the cache key now carries a column mask); PromQL's mean divided per sample (now a compensated sum, as in Prometheus 3). After compaction, PromQL answers match VictoriaMetrics bit for bit. Single-host queries and `cpu-max-all-1` are level or faster; `double-groupby-all` is 47 vs 12 ms (3.8×, from 9×). With 12 h blocks, 1 h buckets can no longer use block summaries, and the 10 decoded columns of 100 hosts (about 76 MB) overflow the 64 MB default cache. With `--cache-mb 256` (324 MB RSS), InfluxQL `double-groupby-all` takes 11.5 ms, faster than before compaction (13.7 ms).
    - **Who runs compaction (owner's decision, 2026-12-30): the library decides, the server schedules.** Like SQLite, DuckDB, RocksDB and the Prometheus TSDB, the policy (closed day, 2× blocks, oldest-first merge, manifest before delete) lives in the library. `Options::compaction` is `Auto` (default: checkpoints compact) or `Manual`, with `compact()` and `compact_range()`. Compaction runs in three phases: `plan` (quick, under the lock), `build` (slow, reads only immutable segments, needs no lock), and `commit` (quick; refuses if the day changed meanwhile). A plan skips days with an unpublished segment: its newer rows would sort before the reserved file id. The facade's `compact_next()` holds the lock only to plan and commit. The server opens in `Manual` mode and runs a compactor thread after every checkpoint and every 5 minutes, adds `POST /api/v1/admin/compact`, and exposes compaction metrics. Crash simulation interleaves the phases with writes, retention and crashes; it found a build racing a retention drop (harmless, now reported as such).
    - TSBS load with the background compactor: 7.10M values/s, no 429s, peak RSS 485 MB, 56 MB on disk with no manual step. Backfills recompacted a day as it filled (10 times, 485 MB written). **Fixed (2026-12-30) by two library rules,** so embedded `Auto` mode benefits too. A size ratio (once compacted, a day is rewritten only when the rows added at least match the compacted rows) bounds compaction writes to about 2× the day's final size, with no clock. A quiet period (`Options::compaction_quiet`, default 60 s) defers a day still being written. Explicit requests and `close()` skip the quiet period, and the server's compactor wakes when a day turns quiet. TSBS backfill: one compaction 60 s after the load, 175 MB of segments written in all (112 MB without compaction), 57 MB on disk.
    - **Not run yet:** TSBS IoT, QuestDB, InfluxDB 3 Core and DuckDB, and x86. These need further downloads and a Linux x86 machine.

### Distribution (alongside M5 and M5b)
Getting the server to users without Cargo: see [[distribution-plan]]. **0.2.3 (built, not released):** prebuilt static binaries with a shell installer and attestations (cargo-dist), a multi-arch container image on ghcr.io and a Homebrew tap. Next: `.deb`/`.rpm` and an apt/yum repository; Debian and Ubuntu universe once the on-disk format is frozen.

### M5b: Python and Node bindings, **v0.2.x**
Until now, other languages reach TritanDB only through the server: Python and Node use the M5 Prometheus and InfluxDB APIs with existing clients, and `/api/v1/sql?format=arrow` with pyarrow, polars or `apache-arrow`. M5b adds **in-process** use, the way DuckDB and SQLite are used. It comes after M5 because M5 is expected to change the `tritan` API (streaming results), and bindings would freeze it too early.

- **API design:** [[language-bindings-api]]. Its Rust prerequisites (shared SQL and line-protocol crate, directory lock, Arrow C Data Interface export, columnar write path) land in M5.
- **Separate crates** (`crates/tritan-py`, `crates/tritan-node`). PyO3 and napi-rs are binding-only dependencies; they never enter the core crates (charter rule 1).
- **Python first (PyO3 + maturin).** Results cross as Arrow through the Arrow C Data Interface / PyCapsule, so pyarrow, pandas and polars receive them without a copy (results are already Arrow-shaped `RecordBatch`es, M4). `Db` is `Send + Sync`, so writes and queries release the GIL.
- **Node second (napi-rs).** The same API shape; queries and commits run as async tasks off the event loop; results are Arrow IPC or Arrow JS tables.
- **No hand-written C ABI** for now: PyO3 and napi-rs bind the Rust API directly. Revisit if a Go, C# or other C-FFI user appears.
- **Gate (per binding):**
  - Round-trip tests in the host language (write, commit, reopen, query, every aggregate and fill) that match the Rust results.
  - Zero copy verified: Arrow buffers handed over are not copied (checked by buffer address or allocation count).
  - Prebuilt wheels / npm binaries for Linux (x86_64, aarch64; glibc and musl) and macOS (x86_64, arm64), built and tested in CI.
  - Binding overhead measured against the Rust API on the M4 cold-query and ingest benchmarks.
- **Progress (2026-12-30):** the Python v1 slice is built in `crates/tritan-py`, on branch `rebuild/m5b`. It covers `connect`, writes (point, Arrow and line protocol), SQL with parameters, the builder, and Arrow PyCapsule results. Detail and departures from the design: [[language-bindings-api]] §11. Done since: the pyarrow, pandas and Polars tests run in CI, and zero copy is verified by buffer address. Overhead measured: bulk ingest is within 7–9% of Rust built with the same panic strategy, and queries cost about 30 µs more plus a per-row cost ([[language-bindings-api]] §11). **Released 2026-12-30: `tritandb` 0.2.1 on PyPI.**
  - Since then:
    - the shared conformance suite (Rust, Python and Node runners);
    - Python lifetime, leak and thread tests;
    - the Node v1 slice in `crates/tritan-node` ([[language-bindings-api]] §12).
  - Since then (2026-12-31): Node leak and lifetime tests, and the npm packages built and tested in CI (`node-packages.yml`).
  - **Released 2026-12-31: 0.2.2** on crates.io, PyPI and npm (`tritandb` and six `@tritandb/<platform>` packages, published from CI with provenance). The free-threaded stress test passes in CI on the `cp314t` wheels.
  - **M5b gate: met** for both bindings (2026-12-31): conformance round trips match Rust, zero copy is verified by buffer address, prebuilt packages for every target are built and tested in CI, and overhead is measured. Details and what is left for later: [[language-bindings-api]] §11 and §12.

### M6: Tiering and operations, **v0.3**
- Day close: fold the late overlays into the partition, and optionally re-sort the segment.
- 1 h and 1 d rollup tiers maintained when blocks seal ([[downsampling-and-rollups]]).
- Parquet export.
- Shipping sealed blocks to object storage (feature-gated): content-hashed keys, a persisted cursor, and nothing deleted locally until it has been shipped ([[edge-cloud-sync]], [[object-storage-tiering]]).
- MQTT subscriber, OTLP ingest, and Arrow buffer compression (LZ4/zstd). OTLP design: [[otlp-metrics-design]] (both temporalities stored as-is, temporality-aware `rate`/`increase`, OTLP over HTTP only).
  - **OTLP ingest built (2027-01-01):** gauges, sums, explicit histograms and summaries over HTTP; delta-aware PromQL `rate`/`increase`/`irate`; exponential histograms refused visibly until the native type lands. Details and departures in [[otlp-metrics-design]] §7.
- **Native histogram type** (owner's decision, 2026-12-30), shared by OTel exponential histograms and Prometheus native histograms (remote write 2.0, which skips them today):
  - each series' histograms are stored at one scale per block, and a block is sealed when the scale changes, so storage is exact;
  - the block summary is the merged histogram, so quantiles over settled data are answered from summaries;
  - PromQL `histogram_quantile`/`histogram_count`/`histogram_sum`/`histogram_fraction` on native histograms, matching SQL functions (built 2027-01-01), and Arrow and JSON output shapes.
  - *Gate:* exact round trips from OTLP and remote write 2.0; answers match Prometheus on the same data; quantiles over whole blocks do no disk reads.
- **Gate:** object-storage shipping loses no data under crash tests (DST). Measure the day-close re-sort's write amplification against its query gain; this closes open decision 3.

### M7: Optional surfaces (on demand)
- pgwire subset, Flight SQL, and Prometheus remote read.
- A metadata catalog with a SOSA/Brick mapping, and a SPARQL front end that resolves series ids. This is the paper's [[map-match-operate]], kept as a thin translation layer.
- A forecast plug-in: ETS built in, ONNX Chronos-Bolt optional ([[in-database-forecasting]]).

## 6. Open decisions and where each is settled
| # | Question | Settled at | By |
|---|---|---|---|
| 1 | Codec set for the head and for sealed blocks | M1 gate | Codec lab on ARM and x86 |
| 2 | Block size (16/64/256 KB) and summary granularity (vector vs block) | M2 gate | **Settled: 64 KB default** (M2 sweep); block-level summaries |
| 3 | Day-close re-sort: yes or no | M6 gate | **Settled: yes** (2026-12-30, M5 gate): 1.7 s and 56 MB written per TSBS day; disk 2.9× smaller, all-host PromQL aggregations 1.4–3.5× faster |
| 4 | Adaptive late-data separation | M3/M6 | Delay histogram on real gateway traces ([[kang-2022-iotdb-separation]]) |
| 5 | `pread` + cache vs mmap for sealed reads | M2 gate | `pread` + bounded LRU implemented; revisit mmap only if M4 profiles show read overhead |
| 6 | Hand-written HTTP/SQL/Arrow IPC vs hyper/sqlparser-rs/arrow-rs | M5 start | **Settled: all hand-written** (1.3 MB binary); only `regex-lite` and `miniz_oxide` added |
| 7 | WAL batch default | M3 gate | Measured fsync latency on NVMe and cloud block storage ([[benchmark-environment]] §4) |

## 7. Risks
| Risk | Mitigation |
|---|---|
| No independent oracle | A naive Rust model, plus differential tests against DuckDB and the reference codec implementations |
| ALP and FastLanes complexity delays M1 | The fallback stack (ΔΔ + Gorilla/Chimp + FOR) is enough to ship M2–M4. Codec ids in the format allow upgrades later. |
| Scope creep in SQL and PromQL | Subsets defined by TSBS and the paper's queries; anything beyond them goes to the backlog |
| Results differ between ARM and x86 | Benchmarks and CI cross tests on both at every gate |
| Bloat creeping into the default build | CI budgets (binary size, RSS) fail the build |

## 8. First pull requests
1. `chore: remove legacy Kotlin implementation`. Done.
2. `build: cargo workspace + CI + cross targets + size budget`.
3. `codec: state-of-the-art codecs (ALP/ALP-RD, FOR/delta + FastLanes bit-packing, Chimp, ΔΔ)`. Done.
4. `bench: dataset fetchers + codec lab harness (reproduce paper Table 5)`.

## See also
[[lightweight-tsdb-blueprint]] · [[tritandb-code-map]] · [[compression-landscape]] · [[storage-engine-landscape]] · [[query-and-indexing-landscape]] · [[lightweight-systems-landscape]] · [[query-wire-format-recommendation]] · [[benchmarking-methodology]]

## References
All design claims link to wiki pages that hold the primary citations. All performance figures are **targets**, not measurements.
