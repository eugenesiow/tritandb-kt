---
title: TimescaleDB (hypertables, chunks, Hypercore)
type: system
tags: [storage-engine, postgres, chunks, time-partitioning, columnar, compression]
sources: [https://www.tigerdata.com/docs/use-timescale/latest/hypercore/real-time-analytics-in-hypercore, https://www.tigerdata.com/docs/learn/hypertables/sizing-hypertable-chunks, https://docs.timescale.com/use-timescale/latest/compression/about-compression]
updated: 2026-12-28
---

# TimescaleDB

**TL;DR.** A PostgreSQL extension (now sold by Tiger Data). A **hypertable** is a virtual table auto-partitioned into **chunks** (child tables), by time and optionally space. Recent chunks are ordinary Postgres heap tables (row store) with B-tree indexes. Older chunks are converted to a **columnstore** ("Hypercore") where ~1,000 rows per `segmentby` key are packed into one row of compressed arrays. It shows that time-partitioning plus "rows hot, columns cold" works well, and also that inheriting a general-purpose row engine costs disk and RAM.

## Structure
| Concept | Detail | Source |
|---|---|---|
| Chunk | Child table per time range. Default `chunk_time_interval` **7 days** | [sizing docs](https://www.tigerdata.com/docs/learn/hypertables/sizing-hypertable-chunks) |
| Sizing rule | Indexes of the chunks being ingested should fit in **25% of RAM** (`shared_buffers`). E.g. 64 GB RAM, 2 GB/day of index → 7 days | same |
| Rowstore | Newest chunks: Postgres heap + B-tree. Fast inserts, updates, point reads | [Hypercore docs](https://www.tigerdata.com/docs/use-timescale/latest/hypercore/real-time-analytics-in-hypercore) |
| Columnstore | A policy converts chunks older than X. **1,000 rows per batch per `segmentby` value**, ordered by `orderby` (usually time DESC) | [compression docs](https://docs.timescale.com/use-timescale/latest/compression/about-compression) |
| Codecs | Ints/timestamps: delta, delta-of-delta, simple-8b, RLE (an "Adaptive Integer Compressor" since 2.32). Floats: XOR (Gorilla-like). Others: dictionary | Hypercore docs |
| Mutations | INSERT/UPDATE/DELETE/UPSERT on compressed chunks are supported. The rowstore acts as write-through. Backfill guidance: pause the policy, insert, recompress | Hypercore docs |
| Retention | `drop_chunks`, which drops whole child tables | |

Claims (vendor): "up to 98%" chunk size reduction, ">90%" typical. The docs' worked example goes from 194 MB to 24 MB (~88%). A third-party post reports ~25× with a good per-device `segmentby` and ~3× with a high-cardinality one ([DEV](https://dev.to/polliog/timescaledb-compression-from-150gb-to-15gb-90-reduction-real-production-data-bnj)).

## Relevance to a lightweight TSDB
- **Adopt:** time-partitioned chunks sized against RAM; *segment by series, order by time* inside a compressed batch. That is the same insight as per-series blocks in [[trtable]], arrived at from the relational side. Batch ≈1,000 values is a good order of magnitude for codec efficiency ([[block-size-tradeoffs]]).
- **Adapt:** the hot rowstore is where OOO and updates are cheap. A lightweight engine can get the same effect with a small mutable head plus an OOO side buffer ([[out-of-order-ingestion]]).
- **Avoid:** Postgres heap rows (~24 B tuple header + B-tree entries per point) as the hot format on a Pi. Disk and WAL volume are several times a native TSDB's.

## See also
[[time-partitioning]] · [[columnar-file-formats]] · [[clickhouse]] · [[questdb]] · [[storage-engine-landscape]] · [[retention-and-ttl]]

## References
- Hypercore, real-time analytics: https://www.tigerdata.com/docs/use-timescale/latest/hypercore/real-time-analytics-in-hypercore
- Sizing hypertable chunks: https://www.tigerdata.com/docs/learn/hypertables/sizing-hypertable-chunks
- About compression: https://docs.timescale.com/use-timescale/latest/compression/about-compression
