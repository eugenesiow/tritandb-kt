---
title: Litestream (SQLite streaming replication to object storage)
type: system
tags: [replication, sqlite, object-storage, edge, backup]
sources: [https://fly.io/blog/litestream-revamped/, https://fly.io/blog/litestream-v050-is-here/, https://pkg.go.dev/github.com/benbjohnson/litestream@v0.5.3]
updated: 2026-12-28
---

# Litestream

**TL;DR.** Litestream is a Go sidecar (by Ben Johnson, now at Fly.io) that continuously replicates a SQLite database to S3-compatible storage. It takes over WAL checkpointing and ships changes. v0.5 (2025) replaced "generations" of snapshot + WAL segments with **LTX files**: sorted, transaction-ranged page sets identified by TXID, which can be **compacted** by merging (latest page wins), limited only by I/O. For a TSDB it is the model of operationally trivial edge → cloud durability ([[edge-cloud-sync]]).

## Design points
| Point | Detail | Source |
|---|---|---|
| Original | Shadow WAL copied to S3; "generations" reset on gaps or restarts | [Fly.io](https://fly.io/blog/litestream-revamped/) |
| LTX (v0.5) | Ordered page ranges per transaction; mergeable; Litestream compacts itself instead of relying on SQLite checkpoints | same |
| Breaking change | v0.5 can't restore v0.3 WAL segments; `litestream wal` → `litestream ltx`; references by TXID | [v0.5.0 post](https://fly.io/blog/litestream-v050-is-here/) |
| Ecosystem | `walrust` (Rust) reuses LTX for lower memory | [docs.rs](https://docs.rs/crate/walrust/0.3.2) |

## Relevance to a lightweight TSDB
**Adopt the UX**: one config line → continuous backup to S3, point-in-time restore. Our version is simpler because sealed TSDB blocks are already immutable: ship blocks plus the WAL tail, and compact on the cloud side. LTX's "sorted, mergeable, TXID-ranged" property maps directly onto time-ranged blocks.

## See also
[[edge-cloud-sync]] · [[sqlite-timeseries]] · [[object-storage-tiering]] · [[write-ahead-log]]

## References
- https://fly.io/blog/litestream-revamped/
- https://fly.io/blog/litestream-v050-is-here/
