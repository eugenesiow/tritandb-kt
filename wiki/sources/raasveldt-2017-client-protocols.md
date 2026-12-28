---
title: "Raasveldt & Mühleisen 2017: Don't Hold My Data Hostage (client protocol redesign)"
type: source
tags: [query-results, wire-protocol, serialization, compression, columnar, postgres-wire, research]
sources: [https://www.vldb.org/pvldb/vol10/p1022-muehleisen.pdf, https://github.com/Mytherin/Protocol-Benchmarks]
updated: 2026-12-28
---

# Raasveldt & Mühleisen 2017: "Don't Hold My Data Hostage: A Case for Client Protocol Redesign"

**TL;DR.** Mark Raasveldt and Hannes Mühleisen (CWI; later the authors of [[duckdb]]), PVLDB 10(10), 2017, pp. 1022–1033. They measured how long it takes to get a large result out of a database. On every system, **result-set (de)serialization and transfer cost far more than running the query**: fetching TPC-H SF10 `lineitem` took 101–686 s over loopback, against 10.25 s for netcat to send the same data as CSV. Row-wise protocols carry a header per row and per field and are expensive to (de)serialize. The authors propose a **column-major, chunked, optionally compressed** protocol. Implemented in PostgreSQL and MonetDB, it is about an order of magnitude faster. For a TSDB this paper is the argument for returning large range scans as **columnar batches** (Arrow IPC is the standard version of the idea), with **compression chosen by link speed**. See [[query-wire-formats]].

## Setup
ODBC clients (JDBC for Hive) run `SELECT * FROM lineitem` on SF10 (about 60M rows, 7.2 GB as CSV). The authors isolate connection time (`SQLDriverConnect`), execution time (`SQLExecDirect`) and result-set serialization plus transfer (`SQLFetch`). Network limits were simulated with netem: LAN = 1 Gbit/s at 0.3 ms; WAN = 100 Mbit/s at 25 ms with 1% packet loss.

## Table 1: (de)serialization plus transfer, SF10 lineitem, loopback
| System | Time (s) | Bytes (GB) |
|---|---|---|
| netcat CSV (baseline) | 10.25 | 7.19 |
| MySQL | 101.22 | 7.44 |
| DB2 | 169.48 | 7.33 |
| DBMS X | 189.50 | 6.35 |
| PostgreSQL | 201.89 | 10.39 |
| MonetDB | 209.02 | 8.97 |
| MySQL + gzip | 391.27 | 2.85 |
| Hive | 627.75 | 8.69 |
| MongoDB | 686.45 | 43.6 |

Connection and query execution were "insignificant compared to" these costs. PostgreSQL sends *more* bytes than CSV (10.4 vs 7.2 GB) because every field has a 4-byte length and every row has a header. On the integer-heavy ACS dataset this "almost doubles the size". MongoDB repeats field names in every BSON document (6× the CSV size).

## Design-space findings
| Question | Finding (paper's numbers) |
|---|---|
| Row vs column | Column-major chunks compress better and avoid per-row headers. A *pure* column-major format forces the client to buffer the whole result, so use **vectors (chunks of rows, column-major inside each chunk)** |
| Chunk size | Lineitem, Snappy: 2 KB chunks took 55.9 s, 1 MB took 10.0 s, 100 MB took 13.3 s. Ontime: the optimum is about 1–10 MB. **Around 1 MB is the sweet spot** (Table 3) |
| Compression vs link speed | Lineitem column chunks, times in seconds (Table 5): uncompressed 1.5 local / 10.4 at 1 Gbit / 848 at 10 Mbit. Snappy 3.3 / 3.8 / 373. LZ4 4.5 / 4.9 / 383. GZIP 59.8 / 60.4 / 226. XZ 695 / 689 / 649. **None wins locally, lightweight (Snappy/LZ4) wins at ≥ 1 Gbit and on typical WANs, heavier codecs win only at about 10 Mbit, and XZ never wins** |
| Column-specific codecs (PFOR, binpacking) | Better than Snappy on some integer columns, but poor on wide tables with small per-chunk vectors. Not adopted; left as future work (Table 6) |
| Generic serializer (protobuf) | Custom format 10.3 s vs protobuf 33.1 s locally. Protobuf output is smaller (varints) but "(un)packing of protobuf messages is very expensive" (Table 7) |
| Strings | Fixed-width only for VARCHAR(1). Null-terminated for longer strings because it compresses better (Tables 8–9) |
| NULLs | PostgreSQL++ sends a null bitmask per column and omits it for NOT NULL columns. MonetDB++ uses in-band sentinel values |

## Results: the new protocol (Table 10, lineitem SF10, seconds)
| System | Local | LAN | WAN | GB |
|---|---|---|---|---|
| MonetDB++ (uncompressed) | 10.6 | 50.3 | 510.8 | 5.80 |
| MonetDB++C (compressed) | 15.5 | **19.9** | **200.6** | 2.27 |
| Postgres++ | 39.3 | 46.1 | 518.8 | 5.36 |
| Postgres++C | 42.4 | 43.8 | 229.5 | 2.53 |
| PostgreSQL (stock) | 205.8 | 301.1 | 2108.8 | 10.4 |
| MySQL+C | 380.3 | 379.4 | 367.4 | 2.85 |
| DB2 / DBMS X / Hive | 167–657 | 282–949 | timeout (> 1 h) | |

Compression is chosen by a heuristic: lightweight compression unless the server is local. The authors list adaptive, network-speed-driven codec choice as future work. Postgres++ is slower than MonetDB++ because it has to transpose row storage into columns.

## Relevance to a lightweight TSDB
- **Adopt:** return large results as column-major chunks of about 1 MB (Arrow record batches), with per-column validity bitmaps and no per-row headers. TSDB columns (timestamps, floats) are fixed width, which is the best case for this design.
- **Adopt:** make compression negotiable. Use none on localhost and LZ4 on LAN. Use zstd only on slow edge uplinks (cellular, LoRa backhaul), and never a heavy codec on a Pi CPU.
- **Avoid:** inventing a protobuf message per row or sample for bulk results. The paper measured 3× slower decoding than a native layout.
- **Note:** a TSDB already stores compressed columns. The paper's PFOR/binpacking idea is the precursor of sending *stored* compressed chunks directly (Prometheus `STREAMED_XOR_CHUNKS`, see [[prometheus-query-api]]).

## See also
[[query-wire-formats]] · [[arrow-flight]] · [[postgres-wire-protocol]] · [[wang-2022-connectorx]] · [[query-wire-format-recommendation]] · [[general-purpose-compressors]] · [[duckdb]]

## References
- Paper: https://www.vldb.org/pvldb/vol10/p1022-muehleisen.pdf (Tables 1, 3, 5, 7, 10 quoted above)
- Benchmark code: https://github.com/Mytherin/Protocol-Benchmarks
- Arrow's retrospective on the paper: https://arrow.apache.org/blog/2025/02/28/data-wants-to-be-free/
