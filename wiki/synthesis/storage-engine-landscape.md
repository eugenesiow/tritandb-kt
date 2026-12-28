---
title: Storage engine landscape 2018–2026 and a recommended design for a lightweight TSDB
type: synthesis
tags: [storage-engine, comparison, design, blueprint, trtable, lsm, out-of-order, object-storage]
sources: [siow-2018-tritandb, kang-2022-iotdb-separation, wang-2023-iotdb, zhao-2024-tsfile, adams-2020-monarch, pelkonen-2015-gorilla, andersen-2016-btrdb, wang-2021-heracles, kong-2027-promtcs, pace-2025-lance]
updated: 2026-12-28
---

# Storage engine landscape and recommended design

**TL;DR.** By 2026 TSDB storage engines have converged on a few patterns: a **WAL + compressed in-memory head**, **immutable time-partitioned files** with per-block stats and a sparse in-RAM index, **separate handling of late data**, compaction only **within** a time window, **columnar per-series blocks** (separate timestamp and value streams), and **object storage** for closed partitions, with **Parquet** as the lingua franca for cold data. TrTables (2017) got the core right: immutable per-series compressed blocks, an aggregate block index, and no compaction for in-order data. Independent 2021–2026 work (Heracles, TsFile, PromTCS) backs those choices. TrTables missed a WAL, coarse time partitions (retention/tiering), a late-data path beyond the reorder window, small-series/high-cardinality handling, shared timestamps per device, and an open export format. The recommended design below keeps TrTables' core and adds those pieces.

## 1. Comparison table
| System | Write path | OOO handling | File layout | Compaction | Index | Object storage | Memory footprint | Embeddable |
|---|---|---|---|---|---|---|---|---|
| [[tritandb]] / [[trtable]] (2017) | QRB → per-series compressed memtable → append. **No WAL** | Reorder window (QRB). Older rejected | 1 file per series. 64 KB blocks + block index | **None** | In-RAM block index w/ aggregates | No | Low: 1 open block per series | Yes (JVM lib) |
| [[prometheus-tsdb]] | WAL → per-series head chunk (120 samples) → mmap → 2 h block | ≥2.39: 30-sample OOO buffer + WBL, overlapping blocks | Block dir: chunks/ + inverted index + meta.json | ×3 time buckets + vertical | Inverted index (postings). Chunk refs | Via Thanos/Mimir | Medium–high (per active series on heap) | Go lib (unofficial) |
| [[influxdb-3]] | WAL (1 s to object store) → Arrow buffer → Parquet (10 min) | Sort-merge dedup. Overlapping files compacted | Parquet per table per day | Compactor (Enterprise) | Parquet stats + catalog | **Primary** | High (Arrow/DataFusion) | No |
| InfluxDB TSM (legacy) | WAL → cache → TSM | Overlapping TSM files merged | TSM files per 7 d shard | L1–L4 levels | TSI (disk) | No | Medium–high | No |
| [[apache-iotdb]] | WAL → normal + delayed MemTables → TsFile | **Stable-time split** seq/unseq, adaptive | TsFile: device chunk groups → chunks → pages | Seq+unseq merge, copy-without-decode | Bloom + chunk index + 2-level B-tree | File sync to cloud | Medium (JVM) | TsFile lib: yes |
| [[questdb]] | Per-connection WAL → apply → column files | O3 prefix/merge/suffix, partition split + squash | Column file per partition. Parquet cold | Squash splits, merge-append cleanup | Designated ts + symbol index | Enterprise (Parquet) | Medium (16 MB/column O3) | No |
| [[victoriametrics]] | Buffer 1–2 s → in-memory part → disk part (5 s). **No WAL** | Natural (parts merge) | Parts: timestamps.bin/values.bin, 8K-sample blocks, monthly partitions | Size-tiered merges | mergeset inverted index + TSID cache | No (backups via snapshots) | **Very low** (metaindex only) | No |
| [[timescaledb]] | Postgres WAL → heap chunk | Rowstore chunk. Recompress | Chunks (7 d). Columnstore 1k-row batches | Rowstore→columnstore policy | B-tree + segmentby | Cloud-only tiering (not verified here) | High (Postgres) | No |
| [[clickhouse]] | Insert = part (batch) | Irrelevant (sort at insert) | Parts, per-column .bin, 8192-row granules | Background merges | Sparse primary + marks + skipping | TTL → S3 volume | Medium–high | chDB ([[chdb]]) |
| [[btrdb]] | Coalesce (5 s/16k) → COW tree | **Versions**: any time | COW k-ary tree, K=64, 16 KB leaves | None (COW) | Tree = index, stats per node | Ceph | Medium | No |
| [[akumuli]] | Per-series NB+tree leaf | Minimal | Per-series append B+tree extents in a block store | None | Tree with aggregates | No | Low | Lib-ish (C++) |
| [[tdengine]] | WAL → skip list per table → file sets | Version-ordered, merged | head/data/sma/stt/tomb per time range | Merge stt + file sets | BRIN-like head + SMA | Multi-tier storage by time range ([vendor](https://tdengine.com/tsdb-architecture-core-technology-explained/)) | Medium | No |
| [[greptimedb]] | WAL (local/Kafka) → memtables → Parquet SST | Dedup by sequence | Parquet SST + index sidecar | **TWCS** | Row-group stats + inverted/skip | **Native (OpenDAL)** | Medium–high | Edge build ([[greptimedb-edge]]) |
| [[m3db]] | Commit log → M3TSZ buffer per block | Warm/**cold writes** | Filesets per shard+block | Cold flush → superset volume | Bloom + summaries + index | No | High (blocks in RAM) | No |
| [[monarch]] | In-memory leaves + best-effort logs | **Admission window** (reject) | Logs → long-term repo | Log rewrite | In-memory | Colossus | Very high (RAM-resident) | No |
| [[gorilla-beringei]] | Lossy 64 KB log + open block | Limited | 2 h block files of 64 KB slabs | None | Series ID → block ptr | GlusterFS | Very high (RAM) | No |

Sources: each system page. Memory classes are qualitative, compiled from those pages (e.g. VM ≈1 GB vs Prometheus ≈8 GB per 1M active series, third-party, [elest.io](https://blog.elest.io/inside-victoriametrics-why-it-needs-less-ram-than-prometheus/)).

## 2. What industry converged on
1. **Immutable files + manifest/marker commit.** Prometheus `meta.json`, VM `parts.json`, M3 checkpoint, Gorilla checkpoint, IOx catalog. Nobody updates data in place.
2. **Two-level time partitioning** ([[time-partitioning]]): coarse dirs (2 h → 1 month) for retention, tiering and compaction scope. Fine blocks of ~1k–8k values or 1–64 KB for codecs.
3. **Per-series, time-sorted, columnar blocks** with timestamp and value streams compressed separately (Gorilla-family, delta-of-delta, then often zstd).
4. **Stats everywhere**: block min/max/count/sum (TDengine `.sma`, TsFile page headers, Parquet page index, BTrDB nodes) → [[zone-maps]], [[aggregate-trees]].
5. **Late data on a side path**: OOO buffers, unsequence files, cold writes, overlay blocks, reconciled at query time and folded in later ([[out-of-order-ingestion]]).
6. **Compaction scoped to time windows** (TWCS, Prometheus buckets) and increasingly avoided for in-order data (PromTCS, TsFile fast-compaction, TrTables).
7. **Object storage for closed partitions** with local index caches ([[object-storage-tiering]]). Parquet as the open cold format ([[parquet]]).
8. **Keep little on the heap** (VictoriaMetrics, Prometheus mmapped chunks) or share structure (timestamps per device: Monarch, Heracles, TsFile aligned).

## 3. TrTables: got right vs missed
| TrTables 2017 | Verdict in 2026 | Evidence |
|---|---|---|
| Immutable, append-only per-series compressed blocks | ✅ Right. Universal pattern | All systems above |
| No compaction for in-order data | ✅ Right, and now argued again | PromTCS measures 5.4× compaction WA and builds a compaction-free engine ([[kong-2027-promtcs]]). TsFile copies non-overlapping chunks without decode ([[zhao-2024-tsfile]]) |
| In-memory block index with aggregates | ✅ Right (≈ ClickHouse sparse index + TDengine SMA + BTrDB stats) | [[clickhouse]], [[tdengine]], [[btrdb]] |
| 64 KB blocks | ✅ Plausible. Upper end of the 1–64 KB consensus. Good for scans, coarse for point reads | [[time-partitioning]], [[pace-2025-lance]] |
| Reorder buffer for mild disorder | ✅ Right as tier 1 (Prometheus added the same in 2022) | [[prometheus-tsdb]] |
| Compressed memtable | ✅ Right (Prometheus, Gorilla, M3 do the same) | [[head-block-and-wal]] |
| **No WAL** | ❌ Missed. Data in QRB + memtable is lost on crash | Every production system except VM has a log, and VM documents its loss window |
| **Late data beyond the window rejected** | ❌ Missed. Needs a side path | IoTDB, Prometheus OOO, M3 cold writes |
| **One file per series, forever** | ⚠️ Retention needs front-truncation. Tiering needs partitions. 100k+ series = 100k+ files | TDengine/TsFile group many series per file |
| **No shared timestamps for multi-sensor devices** | ⚠️ Missed a large saving | Heracles +171% inserts / −30% space, Monarch ~10 series per ts sequence |
| **No series/label index** | ⚠️ Fine for a few series. Needed at IoT scale | [[inverted-index]], [[high-cardinality]] |
| **No open export format** | ⚠️ Parquet interop is now table stakes | [[influxdb-3]], [[questdb]] |
| Deletes/updates unsupported | ✅ Acceptable. IoT deletes are rare (IoTDB uses tombstone side files) | [[wang-2023-iotdb]] |

## 4. Recommended storage design ("TrTable-2")
**Goal:** one engine that runs in ~50–200 MB RAM on a Raspberry Pi (SD card) and scales to cloud with S3. Writes never trigger compaction for in-order data.

```
write ─► WAL (segmented, CRC'd, group-commit 100 ms default; fsync-per-write optional)
      └► per-series QRB (reorder window, e.g. 2 s or 64 pts) ─► head: open compressed block per series
               │ point older than series high-water mark (HWM)?
               └──► late buffer per (day partition) ─► overlay file (same block format)
head block seals at 16–64 KB or max age (e.g. 1 h) ─► append to partition segment file
partition = one dir per UTC day:  data/2026-12-28/
     seg-000001.blk   append-only, blocks from MANY series interleaved (like Gorilla block files / TDengine stt)
     index.idx        per series: [block offset, t_min, t_max, count, min, max, sum, first, last]  (sorted at close)
     overlay-*.blk    late data; merged at query time via min/max overlap
     MANIFEST         atomically renamed; lists sealed segments + overlays (checkpoint-marker semantics)
close day (after admission window, e.g. 24 h): fold overlays into affected series' blocks (rewrite only those),
     rewrite segment sorted by (series, time) once, optionally emit Parquet, upload to object store, keep index.idx locally
```
Key choices and why:
- **WAL with group commit** fixes TrTables' biggest gap. 100 ms batches keep SD writes sequential and large ([[write-ahead-log]], [[flash-and-sd-card-wear]]).
- **Keep TrTable blocks** (delta-of-delta timestamps + Gorilla/Chimp/ALP values: [[timestamp-compression]], [[chimp-compression]], [[alp-compression]]) and the **aggregate block index**, extended with first/last for [[m4-aggregation]]. Optionally add a second index level per partition ([[aggregate-trees]]).
- **Device-aligned blocks:** a device's sensors that share a clock store **one timestamp stream + N value streams** per block (TsFile aligned / Heracles).
- **Shared segment files per day** instead of a file per series. Small-flush fragments from slow series simply append (no `.stt` merge needed, because the index points to every block). One sort-by-series rewrite at day close, which is the only compaction, once per byte, bounded to one partition.
- **Late data:** HWM test is O(1). Overlays per partition. Fold at partition close. Optional admission window rejects anything older than N days, as Monarch does ([[out-of-order-ingestion]]). Measure the delay histogram and size the QRB adaptively ([[kang-2022-iotdb-separation]]).
- **Retention = delete day dirs. Tiering = upload closed day dirs** (Parquet or native) and keep `index.idx` locally for pruning ([[object-storage-tiering]], [[retention-and-ttl]]).
- **Series catalog**: series key → id, plus label postings for selection ([[inverted-index]]), in a small separate append-only log.
- **CRC per block and per WAL record.** Panic-free salvage: the data area is self-describing (TsFile lesson), so the index can be rebuilt by scanning.
- **Avoid**: leveled LSM, a Postgres/Kafka dependency, per-column O3 buffers, and a heap-resident head for idle series (evict open blocks of idle series to the segment after the max age).

## 5. Open questions
- Optimal block size on SD/eMMC vs NVMe: 64 KB (TritanDB) vs 4 KB (PromTCS slab) vs ~1–2 KB (Prometheus chunk). Needs measurement on a Pi ([[block-size-tradeoffs]], [[benchmarking-methodology]]).
- Is Parquet good enough as the *only* cold format, or does a native cold format keep a 2–5× query advantage (TsFile claims, Parquet claims of 5× better compression than TSM)? Vendor claims conflict.
- Vortex/Lance as cold formats once 1.0 with JVM readers.
- Day-close sort rewrite vs leaving segments interleaved with a good index: which wins on SD wear vs query latency?

## See also
[[trtable]] · [[tritandb]] · [[head-block-and-wal]] · [[out-of-order-ingestion]] · [[time-partitioning]] · [[lsm-tree]] · [[parquet]] · [[columnar-file-formats]] · [[object-storage-tiering]] · [[quantum-reordering-buffer]] · [[block-size-tradeoffs]]

## References
System pages linked in the table (each has its own URLs). Papers: [[siow-2018-tritandb]], [[pelkonen-2015-gorilla]], [[andersen-2016-btrdb]], [[adams-2020-monarch]], [[wang-2021-heracles]], [[kang-2022-iotdb-separation]], [[wang-2023-iotdb]], [[zhao-2024-tsfile]], [[pace-2025-lance]], [[kong-2027-promtcs]].
