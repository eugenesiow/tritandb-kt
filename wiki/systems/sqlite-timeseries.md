---
title: SQLite for time series at the edge
type: system
tags: [embedded, sqlite, edge, row-store, raspberry-pi]
sources: [https://www.sqlite.org/withoutrowid.html, https://sqlite.org/forum/forumpost/355303a4750979a9?raw, https://greptime.com/blogs/2024-08-30-sqlite, https://arxiv.org/pdf/1605.01435, https://community.home-assistant.io/t/raspberry-pi-filesystem-stability/21302/16]
updated: 2026-12-28
---

# SQLite as a time-series store

**TL;DR.** SQLite is the default "just store it" choice on edge devices (Home Assistant, EdgeX-adjacent gateways, mobile). Its strengths are a ~1 MB library, ~10 MB RSS, rock-solid durability and testing, and universal tooling. It is a row-store B-tree with no time-series compression, so storage per point is ~10–20× a TSDB's. Write amplification from page rewrites hurts SD cards. With batching, `WITHOUT ROWID` on `(series_id, ts)`, and WAL mode, it reaches hundreds of thousands of rows/s on desktop hardware. It is the **baseline to beat** for an edge TSDB, and a good **metadata store** inside one.

## Numbers (reported)
| Measurement | Value | Source |
|---|---|---|
| Tuned insert rate (WITHOUT ROWID, WAL, `synchronous=0`, page/cache tuning) | ~250k rows/s (forum anecdote, desktop) | [SQLite forum](https://sqlite.org/forum/forumpost/355303a4750979a9?raw) |
| SQLite vs GreptimeDB Edge on Qualcomm (vendor test, WAL off, sync off) | SQLite ~72k rows/s; GreptimeDB ~1.7× faster; storage 1,686 MB vs 87 MB (~19×); RSS ~10 MB vs ~200 MB | [GreptimeDB, vendor](https://greptime.com/blogs/2024-08-30-sqlite) |
| SD-card wear complaints | SQLite flushes after each change, rewriting DB pages and FS metadata (Home Assistant recorder) | [HA forum](https://community.home-assistant.io/t/raspberry-pi-filesystem-stability/21302/16) |
| IoT store paper | Chose not to use WAL mode because of read locking (pre-2016 trade-off) | [arXiv 1605.01435](https://arxiv.org/pdf/1605.01435) |

## How to make SQLite a decent TSDB
- Schema: `CREATE TABLE p(series INTEGER, ts INTEGER, v REAL, PRIMARY KEY(series, ts)) WITHOUT ROWID;` stores data clustered by series and time ([WITHOUT ROWID docs](https://www.sqlite.org/withoutrowid.html)).
- Or store **compressed chunks as BLOBs**: `(series, start_ts, end_ts, blob)` with Gorilla-encoded payloads ([[gorilla-xor-compression]]). This regains ~10× storage and is a pattern used by several lightweight TSDBs.
- `journal_mode=WAL`, `synchronous=NORMAL` (durable at checkpoint; may lose the last transactions on power loss) or `FULL`; batch thousands of rows per transaction.
- Retention: partition by day into **attached databases** or tables, and `DROP` them rather than `DELETE` + VACUUM (VACUUM rewrites the whole file, which is bad for flash).
- Replication: [[litestream]] (WAL → S3), LiteFS, rqlite.

## Relevance to a lightweight TSDB
**Adopt** as (a) the benchmark baseline on the Pi and (b) possibly the catalog/metadata store (series registry, block manifest). Its testing culture and crash-safety are a model to emulate. **Avoid** as the sample store for high-rate data: no columnar compression, B-tree write amplification.

## See also
[[duckdb]] · [[litestream]] · [[flash-and-sd-card-wear]] · [[greptimedb-edge]] · [[benchmarking-methodology]] · [[lightweight-systems-landscape]]

## References
- WITHOUT ROWID: https://www.sqlite.org/withoutrowid.html
- SQLite forum, fast inserts: https://sqlite.org/forum/forumpost/355303a4750979a9?raw
- GreptimeDB vs SQLite (vendor): https://greptime.com/blogs/2024-08-30-sqlite
- A Fast Lightweight Time-Series Store for IoT Data: https://arxiv.org/pdf/1605.01435
