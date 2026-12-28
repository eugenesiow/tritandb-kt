---
title: PostgreSQL wire protocol as a query interface (text vs binary, COPY BINARY)
type: concept
tags: [query-results, wire-protocol, postgres-wire, sql, row-oriented, questdb, timescaledb, greptimedb]
sources: [https://www.postgresql.org/docs/current/protocol-overview.html, https://questdb.com/docs/reference/api/postgres/, https://arrow.apache.org/blog/2025/02/28/data-wants-to-be-free/, raasveldt-2017-client-protocols, wang-2022-connectorx]
updated: 2026-12-28
---

# PostgreSQL wire protocol (pgwire) for query results

**TL;DR.** The PostgreSQL frontend/backend protocol (v3, 2003) is the most widely spoken SQL client protocol. [[timescaledb]] has it natively. [[questdb]], [[greptimedb]], CrateDB, CockroachDB, Redshift, Materialize and others implement it to inherit every driver, BI tool and Grafana's PostgreSQL data source. It is **row-oriented**: each row is a `DataRow` message with a field count, and each field carries a 4-byte length. Values are in **text** (format 0) or **binary** (format 1, big-endian) format, chosen per column by the client. It is good for small and interactive results, and poor for bulk export. Raasveldt & Mühleisen measured stock PostgreSQL at 202 s to ship SF10 lineitem, versus 10 s for netcat, sending 10.4 GB for 7.2 GB of CSV ([[raasveldt-2017-client-protocols]]). For a lightweight TSDB it is the right **compatibility** protocol (P2), not the fast path.

## How results flow
| Step | Detail | Source |
|---|---|---|
| Simple query | `Query` → `RowDescription` → N × `DataRow` → `CommandComplete`. Always text format | [PG docs §54.1](https://www.postgresql.org/docs/current/protocol-overview.html) |
| Extended query | Parse → Bind (format codes per result column) → Execute(max_rows). A portal works like a cursor, and repeated `Execute` calls with a row limit **fetch incrementally** | PG docs |
| Text vs binary | "Text has format code zero, binary has format code one". Binary integers use network byte order. Binary representations of complex types "might change across server versions" | PG docs |
| COPY | `COPY (SELECT …) TO STDOUT (FORMAT binary)` streams a file-like binary format. ConnectorX found it is the fastest way to pull results from PG; CSV COPY is smaller on slow links | [ConnectorX docs](https://sfu-db.github.io/connector-x/databases/postgres.html) |
| Per-row overhead | Message type (1) + length (4) + field count (2) per row, plus a 4-byte length per field. One int32 column: 4 bytes of data, 6 bytes of overhead (60%) | [Arrow blog 2025](https://arrow.apache.org/blog/2025/02/28/data-wants-to-be-free/) |
| Timestamps | Binary `timestamp` is int64 microseconds since 2000-01-01. **No nanoseconds** | PG type docs |
| NULL / NaN | NULL is field length −1. Float8 NaN/Infinity are representable in both formats | PG protocol docs |
| Cancellation | Out-of-band `CancelRequest` on a new connection, using the backend key | PG protocol docs |

## Real-world caveats for TSDBs that emulate it
- **QuestDB** recommends the extended protocol and **binary encoding** "for performance and type fidelity". It warns that "most PostgreSQL drivers load the entire result set into memory", so cursors or fetch-size settings are needed. It sends timestamps as `TIMESTAMP WITHOUT TIMEZONE` (UTC). There is no SSL, no `COPY`, and forward-only cursors ([QuestDB PGWire docs](https://questdb.com/docs/reference/api/postgres/)).
- Drivers differ in their default format. libpq/psycopg default to text, and JDBC switches to binary after a statement has been prepared several times. A server must support **both** formats and the `pg_catalog` queries that tools issue on connect, which is the real implementation cost.
- Type mapping is lossy for TSDB-specific types (nanosecond timestamps, histograms, sketches).

## Relevance to a lightweight TSDB
- **Adopt (P2, cloud and optionally edge):** a pgwire subset with simple + extended query, text **and** binary results, portal row limits for streaming, and `CancelRequest`. It unlocks psql, Grafana's PostgreSQL data source, BI tools and every language driver. Rust has a maintained server library (`pgwire` crate, used by GreptimeDB). Its binary-size cost is modest: no gRPC/HTTP2.
- **Adapt:** for bulk reads, point users at Arrow ([[arrow-flight]]) or support `COPY … TO STDOUT (FORMAT binary)`.
- **Avoid:** treating pgwire as the primary analytics path. Its row-at-a-time framing forces a column→row transpose on the server and a row→column transpose in columnar clients.

## See also
[[query-wire-formats]] · [[arrow-flight]] · [[raasveldt-2017-client-protocols]] · [[wang-2022-connectorx]] · [[questdb]] · [[timescaledb]] · [[query-wire-format-recommendation]]

## References
- PostgreSQL protocol overview: https://www.postgresql.org/docs/current/protocol-overview.html
- QuestDB PGWire guide: https://questdb.com/docs/reference/api/postgres/
- Arrow vs PG binary byte-level comparison: https://arrow.apache.org/blog/2025/02/28/data-wants-to-be-free/
- ConnectorX protocol options: https://sfu-db.github.io/connector-x/databases/postgres.html
- [[raasveldt-2017-client-protocols]] · [[wang-2022-connectorx]]
