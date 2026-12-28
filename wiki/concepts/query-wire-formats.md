---
title: Query result wire formats (JSON, CSV, PG wire, Arrow, Flight SQL, native, raw chunks)
type: concept
tags: [query-results, wire-protocol, json, arrow, arrow-flight, postgres-wire, prometheus, clickhouse, grafana, streaming, compression]
sources: [raasveldt-2017-client-protocols, wang-2022-connectorx, https://prometheus.io/docs/prometheus/latest/querying/api/, https://prometheus.io/blog/2019/10/10/remote-read-meets-streaming/, https://docs.influxdata.com/influxdb3/core/query-data/execute-queries/influxdb-v3-api/, https://clickhouse.com/docs/interfaces/http, https://questdb.com/docs/reference/api/rest/, https://docs.greptime.com/user-guide/protocols/http, https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/, https://arrow.apache.org/blog/2025/01/10/arrow-result-transfer/]
updated: 2026-12-28
---

# Query result wire formats

**TL;DR.** No single format is "best". Leading TSDBs and OLAP engines all ship **several**, split by result size and client type. **Small and interactive results** (dashboards, alerts, aggregates of a few thousand points) go out as **JSON over HTTP**: the Prometheus `/api/v1/query_range` format for metrics, row JSON or JSON-lines for SQL. Every tool reads it, and decode cost is irrelevant at this size. **Large raw ranges and analytics exports** go out as **columnar binary**. The industry has converged on **Apache Arrow**: Arrow IPC over HTTP, Arrow Flight / Flight SQL ([[influxdb-3]], Doris, Dremio, StarRocks, [[greptimedb]]), or a native columnar block protocol ([[clickhouse]] Native). These are 5–100× faster than row protocols for columnar clients (vendor numbers). **Compatibility** comes from the **PostgreSQL wire protocol** ([[questdb]], [[timescaledb]], [[greptimedb]]). For **TSDB-to-TSDB transfer** (federation, edge→cloud), the fastest option is to send **stored compressed chunks without decoding them**, as Prometheus remote read `STREAMED_XOR_CHUNKS` does. The research basis is [[raasveldt-2017-client-protocols]]: row-wise protocols spend 10–60× longer than the raw transfer time. Columnar ~1 MB chunks with lightweight compression fix it.

## Comparison
Decode cost and binary size are relative grades. Binary size is our estimate for a Rust edge build, not measured.

| Format | Encoding | Compression | Streaming | Client ecosystem | Grafana support | Client decode cost | Edge binary-size cost |
|---|---|---|---|---|---|---|---|
| **Prometheus JSON** (`/api/v1/query_range`) | Text, per-series arrays of `[float_sec, "value"]` | HTTP gzip | No: one document | Universal for metrics (Grafana, Thanos, Mimir, alerting, SaaS) | **Native data source, no plugin** | High: float-from-string per sample | Tiny (JSON writer) |
| **Row JSON / JSON-lines** (InfluxDB 3 `json`/`jsonl`, QuestDB `/exec`, GreptimeDB `greptimedb_v1`, VictoriaMetrics `/export`) | Text rows; JSONL is one object per line | HTTP gzip/zstd | JSONL: yes, line by line | Universal (curl, browsers, scripts) | Infinity/JSON plugins; vendor plugins | High | Tiny |
| **CSV** (InfluxDB 3, QuestDB `/exp`, VM `/export/csv`, ClickHouse `CSV`/TSV default) | Text rows | HTTP gzip | Yes | Spreadsheets, pandas, shell | CSV plugin | High; untyped | Tiny |
| **PostgreSQL wire** (TimescaleDB, QuestDB, GreptimeDB) | Binary protocol, **row** messages; values text or binary | None in-protocol (TLS only) | Yes: portal `Execute(max_rows)`, cursors | Every language driver, BI tools, psql | **Core PostgreSQL data source** | Medium (binary) to high (text); row→column transposes | Small–medium (protocol + `pg_catalog` emulation) |
| **MySQL wire** (GreptimeDB, Doris, StarRocks) | Row, mostly text | Optional zlib/zstd | Yes | Every driver | Core MySQL data source | High | Small–medium |
| **Arrow IPC stream over HTTP** (GreptimeDB `format=arrow`, ClickHouse `ArrowStream`) | Binary **columnar** record batches; validity bitmaps | Per-buffer LZ4/zstd *or* HTTP zstd/gzip | Yes, batch by batch | pandas/Polars/DuckDB/Arrow libraries in 10+ languages | Via backend plugin (frames are Arrow) | **Lowest: zero-copy** | Small (IPC writer, no gRPC) |
| **Arrow Flight / Flight SQL** (InfluxDB 3, Doris, Dremio, StarRocks, GizmoSQL; GreptimeDB `DoGet`) | gRPC + Arrow batches; parallel endpoints | Per-buffer LZ4/zstd | Yes; HTTP/2 flow control, gRPC cancel | JDBC/ODBC/ADBC drivers, Python, Go, Rust, Java | **Core InfluxDB data source (SQL mode)**; FlightSQL plugin | Lowest | **Large**: gRPC + HTTP/2 + protobuf |
| **ClickHouse Native** (TCP 9000, or `FORMAT Native` over HTTP) | Binary columnar blocks | LZ4 (default) / ZSTD frames | Yes, block by block | clickhouse-client, clickhouse-go, other ClickHouse drivers | ClickHouse plugin (Native is the default transport) | Low | Medium; proprietary |
| **Parquet download** (InfluxDB 3, QuestDB `/exp?fmt=parquet`, ClickHouse) | Columnar file; encodings + zstd | Built-in | No (footer at end) | Data lakes, pandas, DuckDB, Spark | No | Low–medium (page decode) | Medium–large (Parquet writer) |
| **Prometheus remote read, `STREAMED_XOR_CHUNKS`** | protobuf frames carrying **raw Gorilla chunks** | Already compressed (+snappy) | Yes: ~1 MB CRC-framed messages | Thanos, Prometheus-ecosystem Go clients | No (server-to-server) | Low (Gorilla decode ~1–2 B/sample) | Small if storage is already Gorilla |
| **Protobuf rows/samples** (remote read `SAMPLES`, Mimir internal) | Binary row messages | snappy | No / per message | gRPC ecosystems | No | Medium: 3× slower than a native layout in [[raasveldt-2017-client-protocols]] | Small–medium |

## What each major system returns
| System | Query result paths | Notes |
|---|---|---|
| [[prometheus-tsdb]] | HTTP JSON (`vector`/`matrix`), remote read protobuf (`SAMPLES` or streamed XOR chunks) | See [[prometheus-query-api]] |
| [[influxdb-3]] | **Flight SQL / Flight (gRPC)** as primary; HTTP `/api/v3/query_sql` and `query_influxql` with `format=json` (default) \| `jsonl` (recommended: "streams results back") \| `csv` \| `pretty` \| `parquet`; v1 `/query` InfluxQL JSON/CSV with `chunked=true` (per series or every 10k points) | [v3 API](https://docs.influxdata.com/influxdb3/core/query-data/execute-queries/influxdb-v3-api/), [v1 API](https://docs.influxdata.com/influxdb3/core/query-data/execute-queries/influxdb-v1-api/) |
| [[clickhouse]] | Native TCP protocol (columnar blocks, LZ4/ZSTD); HTTP with any of 70+ formats (default TabSeparated; Native, RowBinary, ArrowStream, Parquet, JSONEachRow …), `compress=1` internal compression or `Accept-Encoding` gzip/br/zstd/lz4. Headers are sent before the query finishes, and errors can appear mid-body. Queries do **not** stop automatically on client disconnect | [HTTP interface](https://clickhouse.com/docs/interfaces/http). Vendor input-format benchmarks rank Native first ([FastFormats](https://github.com/ClickHouse/FastFormats/)); no comparable official *output* benchmark was found |
| [[questdb]] | PG wire (binary encoding recommended), HTTP `/exec` JSON (`columns` + row-wise `dataset`), `/exp` CSV or `fmt=parquet` (zstd level 9, 100k-row groups); queries stop when the socket closes | [REST](https://questdb.com/docs/reference/api/rest/), [PGWire](https://questdb.com/docs/reference/api/postgres/) |
| [[timescaledb]] | PostgreSQL wire (text/binary, COPY BINARY) | [[postgres-wire-protocol]] |
| [[greptimedb]] | MySQL + PG wire; HTTP `/v1/sql?format=greptimedb_v1\|influxdb_v1\|csv\|arrow\|table`, Arrow with optional zstd/lz4; gRPC Arrow Flight `DoGet`; Prometheus HTTP API | [HTTP docs](https://docs.greptime.com/user-guide/protocols/http), [SDK guide](https://docs.greptime.com/v0.6/contributor-guide/how-to/how-to-write-sdk) |
| [[victoriametrics]] | Prometheus query API; `/api/v1/export` JSON lines (one series per line: `metric`, `values[]`, `timestamps[]`), `/export/csv`, `/export/native` ("the most efficient format for data export") | [docs](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/) |
| [[duckdb]] | In-process: results as Arrow zero-copy (`fetch_arrow_table`, RecordBatchReader streaming) | [DuckDB + Arrow](https://duckdb.org/2021/12/03/duck-arrow.html) |
| [[tdengine]] | Native C client; REST and WebSocket via taosAdapter (WebSocket is the recommended path for large queries; REST was documented as about 30% slower than native) | [taosAdapter](https://docs.tdengine.com/reference/components/taosadapter/) (older connector docs) |
| [[apache-iotdb]] | Thrift RPC; results are column-oriented `TsBlock`s (formerly `TSQueryDataSet`: time buffer + value buffers + null bitmaps), fetched in batches | [client code](https://apache.googlesource.com/iotdb-client-nodejs/+/HEAD/thrift/client.thrift) |

## Time-series-specific concerns
- **Large raw ranges.** Stream them. Use bounded batches (about 1 MB per Raasveldt; Arrow batches of 8k–64k rows; Prometheus remote-read frames of 1 MB) so that server and client memory stay flat. Prometheus remote read went from about 2.5 GB to about 50 MB per request by streaming ([[prometheus-query-api]]).
- **Raw chunks vs decoded values.** Sending stored compressed chunks costs zero server CPU and about 1–2 bytes per sample on the wire. It works only if the client shares the codec. It suits TSDB↔TSDB transfer. End users need decoded columns.
- **Backpressure and cancellation.** HTTP/1.1 chunked responses get TCP backpressure for free if the server writes as it scans. gRPC adds HTTP/2 flow control and explicit cancel. pgwire has `CancelRequest`. ClickHouse warns that a lost HTTP connection does **not** stop the query, so a TSDB should check for client disconnect between batches.
- **Errors mid-stream.** Once a streaming 200 status has been sent, errors must go in-band: an error trailer, a final JSON line, or a gRPC status. ClickHouse writes the error as text into the body.
- **Timestamps.** Prometheus JSON uses float seconds (millisecond precision). PG binary uses int64 µs since 2000. Arrow has typed `timestamp[ns|µs|ms, tz]`. InfluxDB v1 uses `epoch=ns|us|ms|s`. Use int64 epoch values with an explicit unit in binary formats, and RFC 3339 or epoch-ms in JSON.
- **NaN vs null.** JSON has neither NaN nor ±Inf, which is why Prometheus quotes values. Arrow and PG distinguish null (validity bitmap, or length −1) from NaN. IoT gaps need null, and metrics staleness is internal. A format that conflates them loses information.
- **Grafana.** Grafana's internal data frames *are* Arrow tables, serialised backend → browser as Arrow ([Grafana dataplane](https://grafana.com/developers/dataplane/dataframes)). Built-in sources need no plugin: Prometheus (JSON API), PostgreSQL/MySQL (wire), InfluxDB (InfluxQL JSON, or SQL via Flight SQL). A custom Arrow source needs a backend plugin.

## Relevance to a lightweight TSDB
**Adopt** a layered set ([[query-wire-format-recommendation]]): Prometheus JSON API + JSONL/CSV (P1), Arrow IPC over HTTP (P1), pgwire subset (P2), Flight SQL (cloud, P3), and raw-block streaming for edge→cloud sync. **Avoid** a bespoke binary protocol (TritanDB's ZeroMQ + protobuf). It has no client ecosystem, and per-row protobuf is slow to decode ([[raasveldt-2017-client-protocols]]).

## See also
[[query-wire-format-recommendation]] · [[arrow-flight]] · [[postgres-wire-protocol]] · [[prometheus-query-api]] · [[raasveldt-2017-client-protocols]] · [[wang-2022-connectorx]] · [[ingestion-protocols]] · [[m4-aggregation]] · [[parquet]]

## References
- [[raasveldt-2017-client-protocols]] · [[wang-2022-connectorx]]
- Prometheus API: https://prometheus.io/docs/prometheus/latest/querying/api/ ; remote read streaming: https://prometheus.io/blog/2019/10/10/remote-read-meets-streaming/
- InfluxDB 3 v3 / v1 query APIs: https://docs.influxdata.com/influxdb3/core/query-data/execute-queries/influxdb-v3-api/ , https://docs.influxdata.com/influxdb3/core/query-data/execute-queries/influxdb-v1-api/
- ClickHouse HTTP interface: https://clickhouse.com/docs/interfaces/http ; native TCP: https://clickhouse.com/docs/interfaces/tcp ; Grafana plugin transports: https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/configure/
- QuestDB REST and PGWire: https://questdb.com/docs/reference/api/rest/ , https://questdb.com/docs/reference/api/postgres/
- GreptimeDB HTTP: https://docs.greptime.com/user-guide/protocols/http
- VictoriaMetrics export: https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/
- Arrow result transfer (vendor speedups compiled): https://arrow.apache.org/blog/2025/01/10/arrow-result-transfer/
- Grafana data frames: https://grafana.com/developers/dataplane/dataframes
