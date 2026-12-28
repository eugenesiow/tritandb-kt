---
title: chDB (in-process ClickHouse)
type: system
tags: [embedded, olap, clickhouse, python]
sources: [https://clickhouse.com/es/resources/engineering/what-is-chdb]
updated: 2026-12-28
---

# chDB

**TL;DR.** chDB is ClickHouse packaged as an **in-process** engine (mainly a Python package; `pip install chdb`). It has no server, queries local and remote files (Parquet, CSV, Arrow), and is the library counterpart of `clickhouse-local`. chDB 4.0 (March 2026) added parametrised queries and DB-API 2.0 ([ClickHouse](https://clickhouse.com/es/resources/engineering/what-is-chdb)). It plays the same role as [[duckdb]]: an embeddable analytical engine, not an ingest-oriented TSDB.

## Relevance to a lightweight TSDB
**Peer, not core.** Like DuckDB, it is a consumer of our sealed blocks (via Parquet/Arrow) in the cloud or on a beefy edge box. The library is large (ClickHouse-sized), so it is unsuitable for embedding in a Pi binary.

## See also
[[duckdb]] · [[timeplus-proton]] · [[clickhouse]] · [[lightweight-systems-landscape]]

## References
- https://clickhouse.com/es/resources/engineering/what-is-chdb
