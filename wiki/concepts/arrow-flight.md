---
title: Arrow Flight, Flight SQL, ADBC and Arrow IPC over HTTP
type: concept
tags: [query-results, wire-protocol, arrow, arrow-flight, flight-sql, adbc, grpc, columnar, compression]
sources: [https://arrow.apache.org/docs/format/FlightSql.html, https://arrow.apache.org/docs/format/Columnar.html, https://arrow.apache.org/blog/2025/01/10/arrow-result-transfer/, https://apache.googlesource.com/arrow-experiments/+show/HEAD/http/get_compressed/README.md, https://arrow.apache.org/adbc/current/index.html, https://docs.starrocks.io/docs/unloading/arrow_flight_best_practices/, https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/]
updated: 2026-12-28
---

# Arrow Flight, Flight SQL, ADBC and Arrow IPC over HTTP

**TL;DR.** Apache Arrow defines a columnar in-memory layout. Its **IPC stream format** is a schema message followed by record batches; the same bytes serve in memory, on disk and on the wire, so a columnar client does no per-value parsing. Four layers build on it. **Arrow IPC over HTTP** is a plain HTTP response with `Content-Type: application/vnd.apache.arrow.stream`. **Arrow Flight** is a gRPC service (`DoGet`, `DoPut`, `DoExchange`) that streams record batches. **Flight SQL** is a SQL client protocol on top of Flight (queries, prepared statements, catalog metadata). **ADBC** is a client API (like ODBC/JDBC, but Arrow-native) with drivers for Flight SQL, PostgreSQL, SQLite, Snowflake and others. Together they are the 2026 industry answer to the problems in [[raasveldt-2017-client-protocols]]. [[influxdb-3]], Dremio, Doris, StarRocks and GizmoSQL serve Flight SQL. [[greptimedb]] serves Flight `DoGet`. [[clickhouse]], GreptimeDB and others offer Arrow over HTTP. [[duckdb]] produces Arrow zero-copy. For a lightweight TSDB, **Arrow IPC over HTTP is the cheap 80% win**. Full Flight SQL (gRPC + HTTP/2 + protobuf) is a cloud-profile feature.

## Arrow IPC stream: what's on the wire
| Element | Detail |
|---|---|
| Messages | Schema message, then N × RecordBatch (plus dictionary batches). Each is a flatbuffer header + 8-byte-aligned body buffers |
| Columns | Fixed-width values buffer + validity bitmap (**nulls distinct from NaN**). Timestamps are typed (`timestamp[ns, tz]`) |
| Compression | Optional **per-buffer** LZ4 *frame* or ZSTD. Each buffer is prefixed with its uncompressed i64 length, and `-1` means "left uncompressed" ([columnar spec](https://arrow.apache.org/docs/format/Columnar.html)) |
| Streaming | Batches are independent, so the client processes batch k while batch k+1 is in flight. Batch size is the memory bound |

## Arrow IPC over HTTP (no gRPC)
- This is an Arrow project initiative (the `arrow-experiments/http` repo) with example servers and clients in many languages. The media type `application/vnd.apache.arrow.stream` is registered with IANA. It is not yet a formal spec.
- **Compression guidance:** use *either* HTTP `Content-Encoding` (zstd > br > gzip) *or* IPC buffer codecs negotiated with `Accept: application/vnd.apache.arrow.stream; codecs="zstd, lz4"`, never both. Browser JS Arrow cannot decompress IPC buffer codecs, so **use HTTP compression for browser clients** ([get_compressed README](https://apache.googlesource.com/arrow-experiments/+show/HEAD/http/get_compressed/README.md)).
- Shipped by: [[greptimedb]] (`/v1/sql?format=arrow`, optional `compression=zstd|lz4`, default none; [docs](https://docs.greptime.com/user-guide/protocols/http)) and [[clickhouse]] (`FORMAT ArrowStream` over HTTP).

## Flight and Flight SQL
| Concept | Detail | Source |
|---|---|---|
| Transport | gRPC over HTTP/2. `FlightData` messages wrap IPC payloads, so they are zero-copy on the receive side in C++/Rust/Java | [Flight SQL spec](https://arrow.apache.org/docs/format/FlightSql.html) |
| Query flow | `GetFlightInfo(CommandStatementQuery)` → `FlightInfo` with **one or more endpoints and tickets** → `DoGet(ticket)` per endpoint → stream of record batches. Multiple endpoints enable **parallel or distributed fetch** | spec |
| Prepared statements, metadata | `DoAction` creates a handle; bind parameters with `DoPut`. Catalogs/tables/SqlInfo are returned as Arrow too | spec |
| Backpressure / cancellation | Inherited from HTTP/2 flow control and gRPC cancellation, plus a `CancelFlightInfo` action | spec |
| Drivers | JDBC (`jdbc:arrow-flight-sql`), ODBC (Dremio), ADBC Flight SQL driver (C/Go, Python, R, Java) | [ADBC](https://arrow.apache.org/adbc/current/index.html) |

**Why InfluxData chose it:** Flight spared them from designing a network protocol and implementing it in many languages. Flight SQL lets JDBC/ODBC/Python DB-API tools connect unmodified. "InfluxDB 3.0 does not have a client driver team and likely won't need one" ([FDAP post](https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/)). Grafana's official InfluxDB data source uses Flight SQL for SQL queries on InfluxDB 3 (Grafana ≥ 10.3), and proxies must support HTTP/2 ([InfluxData blog](https://www.influxdata.com/blog/official-influxdb-v3-data-source-grafana-released/)).

## Reported performance (all vendor-run unless noted)
| Comparison | Result | Source |
|---|---|---|
| StarRocks: Arrow Flight vs MySQL protocol, raw fetch | 20 numeric cols × 100M rows: 178.4 s → 19.0 s (**9.4×**). 20 VARCHAR × 100M: 2.3×. Overall 3×–9× | [StarRocks docs](https://docs.starrocks.io/docs/unloading/arrow_flight_best_practices/) (vendor) |
| StarRocks: into a pandas DataFrame | ADBC vs PyMySQL: **19×–97×**. PyMySQL hit OOM at 20 × 100M | same (vendor) |
| StarRocks: Flight JDBC vs MySQL JDBC (Java row API) | Only 1.8×–4.2×, because the row-wise JDBC API re-transposes columns | same (vendor) |
| Doris 2.1: Flight SQL vs PyMySQL/pandas (ClickBench) | "20 to several hundreds" × | [Doris blog](https://doris.apache.org/blog/arrow-flight-sql-in-apache-doris-for-10x-faster-data-transfer/) (vendor) |
| Others, as collected by the Arrow project | BigQuery up to 31×, Dremio > 10×, DuckDB 38×, Snowflake up to 10× | [Arrow blog 2025-01](https://arrow.apache.org/blog/2025/01/10/arrow-result-transfer/) (vendor claims, compiled) |
| Ser/de share of query time | One ODBC/PostgreSQL case: 99.996%. "90% or higher in many real-world cases" | same |

The gains are largest when the **client is columnar** (pandas, Polars, DuckDB, Spark). With row-wise client APIs (JDBC `getObject`), or Doris's mysql-client comparisons, the advantage shrinks and can even reverse ([Doris docs note](https://doris.apache.org/docs/2.1/db-connect/arrow-flight-sql-connect/)).

## Costs for an edge build
- Arrow IPC writer only: small. Rust `arrow-ipc` + `arrow-array` need no Tokio/gRPC, and a hand-written IPC writer for f64/i64/timestamp/utf8 columns is a few hundred lines.
- Flight SQL: gRPC stack (tonic + h2 + prost) plus the Flight SQL protobufs and an async runtime. It typically adds several MB to a static binary *(our estimate, unmeasured; to verify in the P2 build)* and requires HTTP/2-capable proxies.

## Relevance to a lightweight TSDB
- **Adopt** Arrow IPC stream over HTTP as the bulk/analytics result format on both profiles. It is cheap, streamable and decodes natively in pandas, Polars, DuckDB and Grafana's frame model.
- **Adopt (cloud profile)** Flight SQL behind a feature flag, for JDBC/ODBC/ADBC tools and parallel multi-endpoint fetch.
- **Avoid** stacking IPC compression and HTTP compression. Pick LZ4 for LAN and zstd for slow uplinks ([[raasveldt-2017-client-protocols]]).

## See also
[[query-wire-formats]] · [[query-wire-format-recommendation]] · [[postgres-wire-protocol]] · [[prometheus-query-api]] · [[influxdb-3]] · [[duckdb]] · [[parquet]] · [[ingestion-protocols]]

## References
- Flight SQL spec: https://arrow.apache.org/docs/format/FlightSql.html
- Arrow columnar/IPC spec (compression): https://arrow.apache.org/docs/format/Columnar.html
- Arrow over HTTP experiments: https://apache.googlesource.com/arrow-experiments/+/HEAD/http ; compression: https://apache.googlesource.com/arrow-experiments/+show/HEAD/http/get_compressed/README.md
- ADBC: https://arrow.apache.org/adbc/current/index.html
- Arrow result transfer blog (2025-01-10): https://arrow.apache.org/blog/2025/01/10/arrow-result-transfer/
- StarRocks Flight benchmarks: https://docs.starrocks.io/docs/unloading/arrow_flight_best_practices/
- Doris Flight SQL: https://doris.apache.org/blog/arrow-flight-sql-in-apache-doris-for-10x-faster-data-transfer/
- InfluxDB FDAP: https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/
