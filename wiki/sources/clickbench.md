---
title: "ClickBench (ClickHouse Inc.)"
type: source
tags: [benchmarking, olap, analytics]
sources: [https://github.com/ClickHouse/ClickBench/, https://motherduck.com/blog/perf-is-not-enough/, https://questdb.com/blog/lies-damn-lies-and-database-benchmarks]
updated: 2026-12-28
---

# ClickBench

**TL;DR.** ClickBench is an open benchmark from ClickHouse Inc.: one flat ~100M-row web-analytics table (`hits`) and 43 queries, with results submitted for dozens of systems (DuckDB, ClickHouse, DataFusion, Postgres, QuestDB, TimescaleDB, Druid, …). It has broad coverage and is easy to reproduce, but it is **not a time-series benchmark** and is maintained by a vendor.

## Stated limitations (from the README)
One flat table (disadvantages star-schema systems); improvised queries; sequential execution, so no concurrency; few runs per query; some metrics are not comparable (storage for in-memory systems, load time for stateless engines); a narrow workload that may favour specialised systems.

## External critiques
- MotherDuck: fine for single-table scans, misleading for star-schema warehousing; no joins; heavy on COUNT DISTINCT ([MotherDuck](https://motherduck.com/blog/perf-is-not-enough/)).
- QuestDB: questions restarting the CLI or process per query and hot-vs-cold handling (ClickBench issue #936) ([QuestDB](https://questdb.com/blog/lies-damn-lies-and-database-benchmarks); itself a vendor post).

## Relevance to a lightweight TSDB
Useful mainly to sanity-check the *query engine* (e.g. if we embed DataFusion or DuckDB) against a known baseline. Use TSBS and TSM-Bench for TSDB claims ([[benchmarking-methodology]]).

## See also
[[benchmarking-methodology]] · [[tsbs]] · [[duckdb]] · [[clickhouse]]

## References
- https://github.com/ClickHouse/ClickBench/
- https://motherduck.com/blog/perf-is-not-enough/
- https://questdb.com/blog/lies-damn-lies-and-database-benchmarks
