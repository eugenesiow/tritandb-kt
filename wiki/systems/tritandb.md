---
title: TritanDB
type: system
tags: [tritandb, kotlin, jvm, iot, rdf, fog-computing]
sources: [siow-2018-tritandb]
updated: 2026-12-28
---

# TritanDB

**TL;DR.** TritanDB (*Time-series Rapid Internet of Things Analytics Database*) is a research TSDB from the University of Southampton (2017–18), written in Kotlin on the JVM. It targets IoT data on resource-constrained "Things" (Raspberry Pi) and cloud servers. Its core is immutable compressed **TrTables**, written through a **quantum re-ordering buffer** and memtable. Ingestion goes through a **ZeroMQ broker feeding a Disruptor ring**, and **map-match-operate** query translation lets SPARQL over RDF/SSN models query the time-series columns directly. This repository (`tritandb-kt`) holds the code.

## Architecture at a glance
| Layer | Design | Page |
|---|---|---|
| Ingest | ZeroMQ Router/Dealer → Disruptor ring → journaler, QRB and query processor | [[disruptor-ingest-pipeline]] |
| Reorder | Per-series QRB: insertion-sort a quantum, flush `a·q` | [[quantum-reordering-buffer]] |
| Buffer | Per-series memtable holding a compressed open block + index entry | [[trtable]] |
| Storage | TrTable files: 64 KB TP blocks + in-memory block index with aggregates | [[trtable]], [[block-size-tradeoffs]] |
| Codecs | ΔΔ (ms/ns) or Delta-RLE-Rice (s) timestamps; Gorilla XOR values | [[timestamp-compression]], [[gorilla-xor-compression]] |
| Model | Per-series `m_map` (RDF/SSN templates) in an in-memory `M_map`, persisted as RDF Thrift | [[map-match-operate]] |
| Query | Swappable parser / matcher (Jena, rdf4j) / operator (SWIPE iterators) | [[map-match-operate]] |
| Analytics | Resampling, SMA (Eckner), seasonal ARIMA as SPARQL extensions | [[unevenly-spaced-time-series]] |

## Reported performance (2017 hardware, [[siow-2018-tritandb]])
- Storage: best on Shelburne and Taxi (0.350 / 0.294 GB). Second to Akumuli on SRBench.
- Ingest: 173.6k rows/s on Shelburne on Server1 (2×2.6 GHz, 32 GB). 7.4k rows/s on a Pi 2 B+ (SD card bound).
- Queries: fastest cross-sectional, deep-history and aggregation queries among 8 databases. Aggregations are answered from in-memory block aggregates.

## Strengths worth keeping
- Workload-driven design ([[iot-data-characteristics]]) and microbenchmark-first methodology.
- Immutable, append-only, compressed time-partitioned blocks with an aggregate index.
- Separating metadata (graph or model) from data (columns), with virtualised translation.
- Evaluated on edge hardware as well as servers.

## Weaknesses to fix in a successor
- One file per series, and no handling of high cardinality.
- Late data beyond the QRB window is rejected. No deletes, updates or retention.
- Row-major interleaved blocks hurt single-column scans.
- JVM cold-start and footprint on the Pi. Durability is unspecified.
- SPARQL-only surface (in the paper). There is no SQL or PromQL.
- The repo implements only part of the paper ([[tritandb-code-map]]).

These are addressed in [[lightweight-tsdb-blueprint]].

## See also
[[siow-2018-tritandb]] · [[tritandb-code-map]] · [[lightweight-tsdb-blueprint]] · [[storage-engine-landscape]]

## References
- Paper: [[siow-2018-tritandb]], https://arxiv.org/abs/1801.07947
- Code: https://github.com/eugenesiow/tritandb-kt
- Docs: https://eugenesiow.gitbooks.io/tritandb
