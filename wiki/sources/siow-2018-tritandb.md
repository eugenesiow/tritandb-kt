---
title: "Siow et al. 2018 — TritanDB: Time-series Rapid Internet of Things Analytics"
type: source
tags: [tritandb, iot, compression, storage-engine, query-translation, rdf, benchmark]
sources: [../paper/1801.07947v1.pdf, https://arxiv.org/abs/1801.07947]
updated: 2026-12-28
---

# Siow, Tiropanis, Wang, Hall (2018). *TritanDB: Time-series Rapid Internet of Things Analytics*

**TL;DR.** This University of Southampton paper (arXiv 1801.07947, 36 pages) does four things. It measures the *shape* of public IoT data: flat, wide, numerical, with a mix of evenly and unevenly spaced series. It microbenchmarks compression codecs and block storage structures on real IoT datasets. From those results it designs **TritanDB**, a Kotlin/JVM TSDB built on immutable **TrTables** and a **quantum re-ordering buffer**. Finally, it adds a formal **map-match-operate** query translation, so that rich graph models (RDF/SPARQL) can query that storage with little overhead. The paper reports 1.7× to 10× better storage and 1.5× to 1000× faster ingestion than InfluxDB, Akumuli, OpenTSDB, MongoDB, Cassandra, H2 and ElasticSearch, on both Raspberry Pi-class "Things" and servers.

Raw source: `paper/1801.07947v1.pdf`.

## Contributions
1. **The shape of IoT data** (Section 3). See [[iot-data-characteristics]].
2. **Microbenchmarks** of timestamp and value compression and of block storage structures (Section 4). See [[timestamp-compression]], [[gorilla-xor-compression]], [[trtable]] and [[block-size-tradeoffs]].
3. **Map-match-operate**, a formal abstraction for translating graph queries (SPARQL) into time-series operators (Section 5). See [[map-match-operate]].
4. **The TritanDB design**: a ZeroMQ broker feeding a Disruptor ring buffer, the QRB, a memtable and TrTables, with a swappable query engine (Section 6). See [[disruptor-ingest-pipeline]], [[quantum-reordering-buffer]] and [[tritandb]].
5. **Analytics**: resampling, Simple Moving Average (SMA) for unevenly spaced series, and seasonal ARIMA forecasting through SPARQL extensions (Section 8). See [[unevenly-spaced-time-series]].

## Key claims and numbers

### Data shape (Section 3)
| Finding | Value |
|---|---|
| Dweet.io schemata analysed | 11,560 unique IoT Things (1 month, 2016) |
| Flat (single-level) schemata | 99.2% |
| Wide (≥2 fields besides timestamp) | 80.0%; 57.3% have ≥5 fields; only ~6% have >8 |
| Numerical fields | 87.2% (Sparkfun: 93.5%) |
| Unevenly spaced | 62.1% (37.9% evenly spaced) |
| RDF triples that are *observation metadata* (IDs linking obs/time/value) | 87.3% in LSD Blizzard; 81.7% in Smart Home |

### Compression (Section 4.2, Table 5)
| Dataset | Best timestamp codec | Best value codec (size) | Fastest (Table 6) |
|---|---|---|---|
| SRBench (s precision) | Delta-RLE-Rice 0.4 MB | Gorilla 8.2 MB | Gorilla |
| Shelburne (ms / ns) | Delta-of-delta 8.0 / 35.9 MB | FPC 419.3 MB | Gorilla (30.7 s vs FPC 42.0 s) |
| GreenTaxi (s) | Delta-RLE-Rice 1.5 MB | FPC 317.1 MB | Gorilla |

- After good encoding, **timestamps are only 2–12% of total size**. Values dominate.
- FPC compresses best on high-decimal-count floats but encodes up to 25% slower than Gorilla. TritanDB chose **Gorilla for values**, **Rice for low-precision timestamps** and **delta-of-delta for ms/ns timestamps**.

### Storage structures (Section 4.3)
- Four structures were compared, each storing compressed time-partitioned (TP) blocks: B+-tree (B^link), hash tree, LSM (bLSM-style) and TrTables.
- TrTables gave the smallest DB, the fastest ingest (about 8–16 s faster than LSM, with no compaction), the fastest full scans and the fastest range queries.
- **The best block size was 2^12 × 2^4 = 64 KB.** Smaller blocks compress better with Gorilla, because the "localised" leading and trailing zeros reset at each block. They cost more index entries and slower writes for the tree structures.

### System benchmarks (Section 7)
- Storage (GB), Shelburne / Taxi / SRBench: TritanDB **0.350 / 0.294 / 0.009**; InfluxDB 0.595 / 0.226* / 0.015; Akumuli 0.666 / 0.637 / 0.005. (*InfluxDB silently overwrote rows with duplicate timestamps.)
- Ingest on Server1 (10³ rows/s), Shelburne: TritanDB **173.6** vs H2 80.2, Akumuli 49.6, InfluxDB 1.08.
- Query-translation overhead was about 52–58 ms on the servers and about 380–580 ms on the Pi/Gizmo for the first query on a cold JVM. Warm, it is under 2 ms on the servers and under 10 ms on the Pi.
- Cross-sectional range queries ran 2.4× faster than OpenTSDB and 4.7× faster than Akumuli. Aggregation was 3.3× / 1.2× faster than Akumuli, because the block-index aggregates are kept in memory.

## Limitations noted in the paper or found by us
- There are no updates or deletes ("no established use case" for IoT). Retention, corrections and GDPR deletes are not addressed.
- One file per series per TrTable means **high-cardinality** workloads (millions of series) would mean millions of files. See [[high-cardinality]].
- Resampling cannot use block boundaries, because blocks are size-based rather than time-aligned. In the worst case a query scans every block.
- The benchmarks date from 2017 and the competitors have changed a lot since (InfluxDB 3, Prometheus out-of-order support, QuestDB, VictoriaMetrics). See [[storage-engine-landscape]].
- Durability is a journaler on the ring buffer. The design of fsync and recovery is not described.
- The code in this repo implements only part of the paper. See [[tritandb-code-map]].

## See also
[[tritandb]] · [[tritandb-code-map]] · [[lightweight-tsdb-blueprint]] · [[pelkonen-2015-gorilla]] · [[andersen-2016-btrdb]]

## References
- arXiv: https://arxiv.org/abs/1801.07947
- Datasets: http://dx.doi.org/10.5258/SOTON/D0076 and http://dx.doi.org/10.5258/SOTON/D0202
