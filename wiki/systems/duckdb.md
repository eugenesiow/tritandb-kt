---
title: DuckDB (as a building block and as an embedded time-series store)
type: system
tags: [embedded, olap, columnar, edge, query-engine, raspberry-pi]
sources: [https://www.duckdb.org/2025/01/17/raspberryi-pi-tpch, https://duckdb.org/2025/02/19/asof-plans, https://www.duckdb.org/2023/09/15/asof-joins-fuzzy-temporal-lookups, https://duckdb.org/docs/current/guides/performance/environment, https://duckdb.org/docs/current/dev/building/raspberry_pi]
updated: 2026-12-28
---

# DuckDB

**TL;DR.** DuckDB is an in-process, single-file, columnar OLAP database (C++, MIT). It has vectorised execution, lightweight compression (including [[alp-compression]] for floats), Parquet/CSV/Arrow I/O and rich SQL (ASOF joins, window functions, `time_bucket`/`date_trunc`). It runs well on a Raspberry Pi 5: all TPC-H queries up to SF300, and SF1000 on 1.2.2+. It is **not a TSDB**. Single-writer-process concurrency, poor small-insert performance, no retention or ingest protocols, and memory appetite for joins rule it out as the ingest engine. It is excellent as a **query engine over sealed blocks**, an analytical sidecar, or the cloud-side reader of shipped Parquet.

## Facts
| Aspect | Detail | Source |
|---|---|---|
| Pi 5 (16 GB) TPC-H | SF100 geomean 23.8 s (microSD) → 11.7 s (NVMe); SF300 171.9 s → 55.2 s; no crashes or wrong results | [DuckDB blog, Jan 2025](https://www.duckdb.org/2025/01/17/raspberryi-pi-tpch) |
| Memory guidance | ≥ 125 MB per thread; join-heavy workloads 3–4 GB per thread; limit with `SET threads`, `SET memory_limit` | [performance/environment docs](https://duckdb.org/docs/current/guides/performance/environment) |
| ARM | First-class ARM64; Pi builds documented; 32-bit needs `-latomic` | [building on Raspberry Pi](https://duckdb.org/docs/current/dev/building/raspberry_pi) |
| ASOF join | Native operator; a loop-join plan for small left sides (`asof_loop_join_threshold`, default 64). In the blog's benchmark, the standard plan needed ~48 GB at 1B right-side rows vs ~64 MB for the loop plan | [Planning AsOf Joins](https://duckdb.org/2025/02/19/asof-plans) |
| Concurrency | One read-write process (or many read-only); MVCC within the process | DuckDB docs |
| Durability | WAL + checkpoint to a single file | DuckDB docs |
| Ingest | Bulk paths (Appender, COPY, Arrow) are fast; row-at-a-time INSERT is slow (per-statement overhead) | DuckDB docs |

## Use in a lightweight TSDB
| Role | Verdict |
|---|---|
| Primary ingest store on the Pi | **Avoid.** No line protocol, remote write or retention; small batches create overhead; single writer process |
| Query engine over our own sealed blocks (via Arrow or a table function / extension) | **Adapt.** Gives full SQL quickly, but adds a large C++ dependency (tens of MB) and a memory appetite |
| Cloud-side analytics over shipped Parquet blocks ([[edge-cloud-sync]]) | **Adopt.** Zero-ops |
| Benchmark baseline | **Adopt** (Appender ingest; queries) ([[benchmarking-methodology]]) |

In Rust, **DataFusion** is the equivalent embeddable engine (used by InfluxDB 3 and GreptimeDB) and composes with arrow-rs natively. DuckDB is the better choice if the engine is C/C++ or users want a SQL REPL on the Pi.

## Query interface
In-process, so no wire protocol: results come out as Arrow zero-copy (`fetch_arrow_table`, streaming RecordBatchReader). Its authors wrote the client-protocol critique [[raasveldt-2017-client-protocols]]. See [[arrow-flight]], [[query-wire-formats]].

## Relevance to a lightweight TSDB
**Adapt as a peer, not a core.** Make sealed blocks readable as Arrow/Parquet so DuckDB (and Polars and DataFusion) can query them, rather than embedding DuckDB in the edge binary.

## See also
[[sqlite-timeseries]] · [[chdb]] · [[vectorized-execution]] · [[parquet]] · [[alp-compression]] · [[edge-cloud-sync]] · [[lightweight-systems-landscape]]

## References
- TPC-H on a Raspberry Pi: https://www.duckdb.org/2025/01/17/raspberryi-pi-tpch
- Planning AsOf joins: https://duckdb.org/2025/02/19/asof-plans ; AsOf joins intro: https://www.duckdb.org/2023/09/15/asof-joins-fuzzy-temporal-lookups
- Environment/memory guidance: https://duckdb.org/docs/current/guides/performance/environment
- Raspberry Pi build: https://duckdb.org/docs/current/dev/building/raspberry_pi
