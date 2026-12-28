---
title: "Wang et al. 2022: ConnectorX (loading query results into dataframes)"
type: source
tags: [query-results, client-side, deserialization, postgres-wire, arrow, research]
sources: [https://www.vldb.org/pvldb/vol15/p2994-wang.pdf, https://sfu-db.github.io/connector-x/databases/postgres.html]
updated: 2026-12-28
---

# Wang et al. 2022: "ConnectorX: Accelerating Data Loading From Databases to Dataframes"

**TL;DR.** Xiaoying Wang, Jiannan Wang and colleagues (SFU, Columbia, Tencent), PVLDB 15(11), 2022. They profiled `pandas.read_sql` loading TPC-H `lineitem` (7 GB) from PostgreSQL. It took **12.5 minutes and 95.6 GB of RAM** for a 24.4 GB DataFrame (4× memory overhead). Query execution took under 1 minute. The authors "surprisingly find that the main overhead comes from the client side rather than query execution or data transfer". **Deserialization and conversion to a dataframe each take about 40% of the time**, and the stock client runs each step sequentially, buffering everything. ConnectorX (Rust; Polars' default DB reader) streams, parallelises with query partitioning, and writes straight into the destination buffers. It is **13× faster and uses 3× less memory than pandas**. The lesson for a TSDB: **client decode cost is the bottleneck**, so the wire format should match the client's in-memory layout (columnar). See [[query-wire-formats]].

## Key points
| Finding | Detail |
|---|---|
| Where time goes | On the client: deserialization ≈ 40% and dataframe conversion ≈ 40%. Compressing the wire (the [[raasveldt-2017-client-protocols]] approach) is "less effective" when the client dominates |
| Memory | `read_sql` holds about 3 copies of the data (raw bytes, Python objects, the DataFrame) |
| PostgreSQL protocol choice | ConnectorX recommends PG **binary COPY** ("fast data parsing speed"). CSV COPY is for slow networks (smaller on the wire). The conventional cursor protocol is "the slowest" ([docs](https://sfu-db.github.io/connector-x/databases/postgres.html)) |
| Server-side proposal | The server partitions results so clients can fetch them in parallel (compare multiple Flight endpoints in [[arrow-flight]]) |
| Adoption | Polars, Modin, DataPrep; 300K+ downloads in its first year |

## Relevance to a lightweight TSDB
- **Adopt:** stream results in bounded batches so that neither server nor client buffers the whole result.
- **Adopt:** a columnar, binary, fixed-width result format (Arrow) for Python/Polars/DuckDB users. It removes both of the 40% steps.
- **Adapt:** if PG wire is offered, make sure binary result format and COPY BINARY work. Many tools default to text ([[postgres-wire-protocol]]).

## See also
[[query-wire-formats]] · [[raasveldt-2017-client-protocols]] · [[arrow-flight]] · [[postgres-wire-protocol]] · [[query-wire-format-recommendation]]

## References
- Paper: https://www.vldb.org/pvldb/vol15/p2994-wang.pdf
- ConnectorX PostgreSQL protocols: https://sfu-db.github.io/connector-x/databases/postgres.html
- Code: https://github.com/sfu-db/connector-x
