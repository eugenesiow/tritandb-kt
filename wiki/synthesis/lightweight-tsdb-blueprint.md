---
title: Blueprint — a very lightweight but powerful TSDB (TritanDB-2)
type: synthesis
tags: [blueprint, architecture, design-decisions, roadmap]
sources: [siow-2018-tritandb, storage-engine-landscape, compression-landscape, query-and-indexing-landscape, lightweight-systems-landscape]
updated: 2026-12-28
---

# Blueprint: a very lightweight but powerful TSDB ("TritanDB-2")

**TL;DR.** Keep TritanDB's core bet: **immutable, time-ordered, compressed blocks with a small in-memory index of per-block aggregates, and no heavy compaction.** Most of the industry has converged on the same shape ([[storage-engine-landscape]]). Then fix what was missing:
- a **CRC-framed group-commit WAL**;
- a **late-data path** instead of rejecting late points;
- **day partitions** holding many series per file, instead of one file per series;
- **columnar blocks** with a **shared timestamp column** per device;
- 2024-era codecs: **ALP** floats and **FastLanes** delta/FOR integers ([[compression-landscape]]);
- a **tag inverted index**;
- **vectorized, summary-first execution**;
- a **SQL + PromQL-subset** surface, with SPARQL as an optional front end ([[query-and-indexing-landscape]]).

Build it as a single static **Rust** binary that targets under 20 MB of idle RAM and at least 200k durable points/s on a Raspberry Pi 4 ([[lightweight-systems-landscape]]). This page is the decision record that pulls the four landscape syntheses together. Each choice links to its evidence.

---

## 0. Design principles
1. **Workload-driven.** IoT data is flat, wide, numerical, and both evenly and unevenly spaced ([[iot-data-characteristics]]). DevOps metrics are narrow and high-cardinality. Support both, but optimise for wide rows.
2. **Immutable by default.** Data is only ever appended. Sealed files never change. Each state change is published by an atomic manifest swap.
3. **Write each byte once (or twice).** WAL plus one sealed write, and at most one fold-in rewrite per partition. This minimises flash wear on SD cards ([[flash-and-sd-card-wear]]) and write amplification on the cloud ([[kong-2027-promtcs]]).
4. **Metadata answers first.** Answer from summaries and rollups whenever possible, and decode only the blocks at range edges.
5. **One binary, two profiles.** `edge` (minimal features, small RAM) and `cloud` (object storage, io_uring, Arrow Flight) are compile-time features of the same codebase.
6. **Correctness is testable.** Deterministic simulation from the first commit ([[deterministic-simulation-testing]]).

## 1. Data model
| Concept | Definition | Why |
|---|---|---|
| **Device / table** | Measurement + a set of *indexed tags* + N typed *fields*, sharing one timestamp column | Wide rows amortise timestamps ([[wang-2021-heracles]]: +171% insert throughput, −30% space). This is the TritanDB "flat chunk" idea, now columnar. |
| **Field types** | f64, i64, bool, string (dictionary), plus an optional per-field `interpolation = linear\|locf` | Numeric-heavy data. Interpolation makes unevenly spaced analytics correct ([[time-weighted-aggregation]]). |
| **Series** | `(measurement, tag-set)` → `series_id` (u64) | Narrow DevOps metrics are just a 1-field device |
| **Non-indexed tags** | Stored as dictionary columns, not in the postings index | Avoids the cardinality explosion ([[high-cardinality]]) |
| **Metadata catalog** | A small mutable store: devices, units, locations, and an optional SOSA/Brick mapping | The [[map-match-operate]] "map" step. Metadata is virtualised over the data, never copied into it ([[semantic-iot-models]]). |

## 2. Write path
```
HTTP line protocol / Prometheus remote-write / (later) OTLP, MQTT, Arrow Flight
      │  parse → batch
      ▼
bounded MPSC queue ──(full → 429 / withhold MQTT PUBACK)            [[ingestion-protocols]], [[ring-buffer-ingestion]]
      ▼
single writer thread
  ├─► WAL: 32 KiB pages, CRC32C records, 1 record per batch, group commit   [[write-ahead-log]]
  │        modes: sync | batch=100 ms (cloud) | batch=1 s (SD default) | none
  │        any fsync error ⇒ abort + replay (never retry)                [[fsync-and-durability]], [[rebello-2020-fsync]]
  ├─► head: per-series open block (time-window QRB, already compressed)  [[quantum-reordering-buffer]], [[head-block-and-wal]]
  │        point older than series' high-water mark ⇒ late buffer (per partition)  [[out-of-order-ingestion]]
  └─► ack after WAL durability point
```
- *As built (M3):* buffers are per series **and per hour**, sorted at seal time, so nothing is ever rejected and blocks never span an hour. A buffer seals when full, when the series' newest point passes the buffer's hour by `reorder_window`, or at a checkpoint. Buffers for hours already behind the window collect late data until full or until a checkpoint ([[rebuild-plan]] M3).
- The **QRB becomes a time window**, e.g. 30 s, configurable, rather than a count `q`. Inside the window, points are insertion-sorted, as in the paper. Beyond the window they go to the late path. They are **not rejected** (they can be rejected *optionally*, past a retention horizon).
- **Head encoding** is streaming and cheap: delta-of-delta timestamps, Gorilla or Chimp floats, and zigzag-delta + Simple-8b integers ([[timestamp-compression]], [[gorilla-xor-compression]], [[chimp-compression]], [[integer-encodings]]). Avoid Chimp128 on the edge: it keeps about 33 KB of state per series.
- **Sealing.** A head block seals at about 1024 rows × fields, or about 64 KB, or at an **hour boundary**, whichever comes first. Hour alignment fixes TritanDB's "resampling needs a full scan" problem ([[block-size-tradeoffs]], [[time-partitioning]]).

## 3. On-disk layout ("TrTable-2")
```
data/
  2026-12-28/                         ← UTC day partition = unit of retention, tiering and fold-in
    seg-000001.tsb                    ← shared append-only segment: blocks from many series
    late-000001.tsb                   ← overlay blocks for late data (may overlap)
    seg-000001.tix                    ← immutable block directory + summaries per segment (see §5)
    postings.idx                      ← tag → series_id postings (sealed at day close)
    MANIFEST-000042                   ← list of live files; replaced via write-tmp, fsync, rename, fsync dir
  catalog/                            ← series + metadata catalog (small, mutable, WAL-protected)
  wal/
```
- A **block** is self-describing: header (series_id, t_min, t_max, n, codec ids, format version) + columnar vectors + CRC32C. The index can always be rebuilt by scanning blocks.
- **Inside a block**, the layout is columnar. There is one timestamp stream per device clock and one value stream per field. Vectors hold 1024 values ([[fastlanes]], [[alp-compression]]).
- **Day close** happens after the admission window, e.g. 1 h past midnight UTC. Fold overlays into the affected series' blocks, then optionally re-sort the segment by `(series, time)`. This is the **only compaction**, and it can be switched off on SD cards. Whether the re-sort pays for its wear is still open; see §10.
- **Tiering.** Export closed days as **Parquet** (with page index and 8 KiB pages) and/or upload the content-hashed segments to object storage. Keep the `.tix` index files local ([[parquet]], [[object-storage-tiering]], [[edge-cloud-sync]]). **Retention** = delete day directories, but never before they have been shipped when sync is enabled ([[retention-and-ttl]]).
- **I/O.** Use `pread` with a bounded block cache. Read-only `mmap` of sealed files is optional on the cloud profile. There is no mmap on the write path ([[mmap-pitfalls]], [[crotty-2022-mmap]]). io_uring is an opt-in cloud backend ([[io-uring]]).

## 4. Codecs (sealed blocks)
| Column | Primary | Fallback | Evidence |
|---|---|---|---|
| Timestamps | constant-step shortcut → delta → ÷GCD → FOR → FastLanes bit-pack | Delta-RLE-Rice for second precision | [[timestamp-compression]], [[integer-encodings]], [[fastlanes]] |
| f64 | **ALP** (decimal-origin sensor data) | ALP-RD, or BYTE_STREAM_SPLIT + zstd | [[alp-compression]], [[afroozeh-2024-alp]], [[byte-stream-split]] |
| i64 | constant/RLE → zigzag-delta → FOR → bit-pack + patches | Pco for archives | [[integer-encodings]], [[pcodec]] |
| bool | bit-pack, RLE for long runs | — | [[integer-encodings]] |
| string | dictionary + bit-packed codes | FSST or zstd for free text | [[compression-landscape]] |
| cold tier | optional zstd(1–3), kept only if it saves ≥10% | — | [[general-purpose-compressors]] |

Lossy compression is **opt-in per field**, with an explicit error bound. It rarely pays for IoT ([[lossy-compression]]). The reported ALP result is 16.4 bits/value on time series versus 48.1 for Gorilla ([[afroozeh-2024-alp]]). That is the paper's own number; we must measure it on our datasets and on ARM.

## 5. Indexes and summaries
| Index | Content | Lives |
|---|---|---|
| Postings (per day) | symbol table → series table → sorted postings, Roaring when dense | mmap/pread, cached ([[inverted-index]], [[roaring-bitmaps]]) |
| Block directory | per series: `(t_first, t_last, file, offset)`, found by interpolation search | memory (only for recent days) |
| **Block summaries** (~100 B per field) | count, **sum** (not avg), min, max, t_min_val, t_max_val, first, last, LOCF integral | `seg-N.tix` ([[zone-maps]], [[moerkotte-1998-sma]]) |
| Summary level 2 | one entry per 64 blocks | `seg-N.tix` ([[aggregate-trees]], which is enough instead of a full BTrDB tree) |
| Rollup tiers | 1 h and 1 d summaries + optional DDSketch, maintained at seal time | own small files ([[downsampling-and-rollups]], [[sketches]]) |

These extend TritanDB's block index. The repo stores only count and mean ([[tritandb-code-map]]). Adding first, last and the timestamps of the extremes lets **M4, LATEST, rate(), fill and time-weighted averages** be answered from metadata alone ([[m4-aggregation]], [[rui-2024-m4-lsm]]). Learned indexes are **not** worth it here ([[learned-indexes]]).

## 6. Query engine
- **Execution.** Vectorized, block-at-a-time operators with selection vectors and late materialisation. Blocks fully covered by a query are answered from summaries. Edge blocks are decoded, timestamps first. The planner picks the coarsest rollup tier that answers the query ([[vectorized-execution]], [[query-on-compressed-data]]).
- The **head, late buffer and sealed blocks** merge through a k-way time merge. This is the [[map-match-operate]] `union` operator.
- **Surface.** SQL with time-series extensions: `time_bucket`, `FILL(locf|linear)`, `first/last`, `time_weight`, `sma/ema` (Eckner), `m4`, `ASOF JOIN … TOLERANCE`, `LATEST ON`, `forecast()` ([[time-series-sql-extensions]], [[unevenly-spaced-time-series]]). A **PromQL subset** covers metrics users ([[promql]]). An optional **SPARQL/Brick front end** only resolves series ids, keeping TritanDB's interoperability story without the overhead.
- **Build vs embed.** Hand-write the hot operators (scan, filter, aggregate, merge, M4). Optionally embed DataFusion or export Arrow for complex SQL on the cloud profile ([[duckdb]], [[influxdb-3]]).
- **Result wire formats** ([[query-wire-format-recommendation]]). Serialising results costs far more than it looks: PostgreSQL's protocol took about 20× longer than netcat to move the same result ([[raasveldt-2017-client-protocols]]).
  - **P1 (edge and cloud):** one HTTP/1.1 server. It serves the Prometheus `/api/v1/query(_range)` JSON API, so Grafana works with no plugin. It also has a SQL endpoint with `format=json|jsonl|csv|arrow` (Arrow IPC stream), selected by query parameter or `Accept` header. Results stream in about 1 MB batches, and a client disconnect cancels the scan.
  - **P2:** Arrow buffer compression negotiated per client (LZ4 on LAN, zstd on slow uplinks); raw sealed-block streaming for edge→cloud ([[edge-cloud-sync]]); an optional PG-wire subset; Parquet download.
  - **P3 (cloud only):** Flight SQL and Prometheus remote-read ([[arrow-flight]], [[postgres-wire-protocol]], [[prometheus-query-api]]).
  - Small aggregate results go out as JSON. Large raw scans go out as Arrow.
- **Continuous work.** Seal-time hooks update the rollups and evaluate alert rules, with the QRB window acting as the watermark ([[continuous-queries]]). Forecasting is a plug-in: ETS built in, ONNX Chronos-Bolt optional ([[in-database-forecasting]]).

## 7. Implementation
| Decision | Choice | Rationale |
|---|---|---|
| Language | **Rust** (static musl: armv7, aarch64, x86_64) | No GC pauses, small footprint, easy ARM cross-compiling. Used by InfluxDB 3 and GreptimeDB ([[implementation-language-choice]]). |
| Kotlin/JVM? | Keep the Kotlin code as the **reference oracle** for codecs and queries | A JVM is only viable with QuestDB-style off-heap discipline plus GraalVM native-image. A cold JVM cost the paper about 500 ms per query on a Pi. |
| Concurrency | single writer + immutable snapshots for readers (epoch/Arc swap) | Same as TritanDB's immutable-file locking, minus the QRB lock |
| Footprint targets (our targets) | ≤20 MB idle RAM · ≤100 ms startup · ≤15 MB binary (edge) · ≥200k durable pts/s on a Pi 4 | [[lightweight-systems-landscape]] |

## 8. Testing and benchmarking
- **Correctness:**
  - deterministic simulation with a fault-injecting disk (torn writes, fsync errors, crashes);
  - property tests that every codec round-trips (bit-exact for lossless codecs);
  - fuzzing of the protocol parsers;
  - differential testing against the Kotlin oracle and DuckDB;
  - real power-pull tests on a Pi ([[deterministic-simulation-testing]]).
- **Performance:**
  - Datasets: the paper's own (SRBench, Shelburne, GreenTaxi) for continuity, plus TSBS (devops and IoT), TSM-Bench and SciTS-style mixed workloads ([[tsbs]], [[khelifati-2023-tsm-bench]], [[mostafa-2022-scits]]).
  - Compare at **equal durability settings**.
  - Report **bytes written per point** (flash wear) and RSS alongside throughput ([[benchmarking-methodology]]).
  - Hardware: Pi 4/5 with SD card and with NVMe, plus one cloud VM.

## 9. Roadmap (incremental, each phase shippable)
| Phase | Scope | Exit criterion |
|---|---|---|
| **P0 Codec lab** | Port ΔΔ and Gorilla from `CompressorFlatChunk.kt`; add FastLanes-FOR, ALP, Chimp; a harness for the paper's datasets on a Pi and x86 | Reproduce paper Table 5. Pick the codecs from measured results. |
| **P1 Embedded core** | WAL + head + day partitions + block format + summaries; Rust library API; DST harness | Survives a 24 h simulated-fault run; ≥200k pts/s on a Pi 4 |
| **P2 Server** | HTTP line protocol + remote write, SQL subset (range, time_bucket, aggregates, fill), postings index | TSBS IoT/devops load + queries run end to end |
| **P3 Analytics** | M4, time_weight, SMA/EMA, ASOF JOIN, rollup tiers, PromQL subset | Paper's aggregation and resampling queries answered from summaries |
| **P4 Edge↔cloud** | Late-data fold-in, Parquet export, object-storage shipping, retention | Pi → S3 sync with no data loss under power-pull |
| **P5 Semantics and ML** | Metadata catalog with SOSA/Brick mapping, SPARQL front end, forecast plug-in | The paper's SRBench SPARQL queries run |

## 10. Open decisions (need measurements or the owner's call)
1. **Language:** Rust rewrite (recommended) vs modernising the Kotlin code (Kotlin 2.x + GraalVM native). This is the owner's decision, and it decides P0 onward.
2. **Block size:** 64 KB (TritanDB) vs 4 KB slabs ([[kong-2027-promtcs]]) vs Prometheus-style about 1–2 KB chunks, and whether summaries cover each 1024-value vector or each block. Measure on SD and NVMe.
3. **Day-close re-sort:** is the extra write worth it on SD cards, or is an interleaved segment plus a good index enough?
4. **Late-data separation:** separating late data is not always a win when gateways buffer and resend in batches ([[kang-2022-iotdb-separation]]). Make the policy adaptive to the observed delay distribution?
5. **mmap vs pread** for sealed reads. The sources disagree (Prometheus and QuestDB use mmap, Crotty argues against it). Decide by measurement.
6. **Codec numbers on ARM:** no published Raspberry Pi results exist for ALP, FastLanes or Chimp. P0 must produce them.
7. **SD-card fsync latency** is unmeasured publicly, and it sets the WAL batch defaults.

## See also
[[storage-engine-landscape]] · [[compression-landscape]] · [[query-and-indexing-landscape]] · [[lightweight-systems-landscape]] · [[industry-codec-matrix]] · [[tritandb]] · [[tritandb-code-map]] · [[siow-2018-tritandb]]

## References
All claims link to wiki pages that hold the primary citations. Footprint and throughput figures here are **our targets**, not measurements.
