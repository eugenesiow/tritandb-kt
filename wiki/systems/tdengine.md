---
title: TDengine
type: system
tags: [storage-engine, iot, one-table-per-device, super-table, lsm, time-partitioning, sma]
sources: [https://docs.tdengine.com/internals/storage/, https://docs.tdengine.com/2.0/architecture, https://tdengine.com/tsdb-architecture-core-technology-explained/]
updated: 2026-12-28
---

# TDengine

**TL;DR.** A C IoT TSDB (open-source core, from TAOS Data) whose data model is **one table per device** (data collection point), with **super tables** as schema templates plus static tags. Tables are hashed onto **vnodes**, the unit of storage, query and backup. Each vnode has a WAL, a B+tree metadata store, and a time-series store that is an LSM-ish set of **file sets per time range**: `.head` (block index), `.data` (columnar blocks per table), `.sma` (per-block sum/min/max), `.stt` (small leftovers merged on later flushes), `.tomb`. "One table per device" is the relational spelling of TrTables' "one file per series". TDengine avoids the small-file problem by putting many tables' blocks into shared file sets.

## Storage ([internals docs](https://docs.tdengine.com/internals/storage/))
| Part | Detail |
|---|---|
| Write path | Replica preprocessing → **WAL** append → vnode memory pool. Flushed to META + TSDB at a threshold, and WAL marked flushed |
| MemTable | **Red-black tree of tables, skip list per table** keyed by (ts, version) |
| Metadata (TDB) | Page-based B+tree with an undo log. Several trees in one file |
| File sets | Data split into file sets by **time range**, so a query's range maps directly to file sets and TTL drops whole file sets ([[time-partitioning]], [[retention-and-ttl]]) |
| `.head` | BRIN-style index: per block time range, offset, length. Itself columnar-compressed |
| `.data` | Compressed columnar block per table per time range |
| `.sma` | Precomputed sum/min/max per column per block, the same idea as the TrTable block index ([[zone-maps]]) |
| `.stt` | Fragments from a flush too small for a full block, merged with later flushes. Docs advise several stt files for many low-frequency tables so merged blocks are bigger |
| `.tomb` | Deletes as (suid, uid, start, end, version) |
| Block format | Columns as arrays + bitmap (NONE/NULL/value). Var-len columns add an offset array. Tuple vs key-value row encoding for sparse rows |

OOO: rows are ordered by (ts, version) in memory and on disk. Late rows for an already-flushed range land in new blocks and are merged by background file merging (the docs don't detail the policy).

## Relevance to a lightweight TSDB
- **Adopt:** the **stt idea**. Low-rate series produce tiny flushes, so park the fragments in a shared "last" file and merge them into proper blocks later. This fixes the main weakness of one-file-per-series TrTables for slow sensors. Also `.sma`-style per-block aggregates beside a BRIN-like time index.
- **Adapt:** the super-table + tags model maps directly to IoT device schemas ([[semantic-iot-models]]).
- **Avoid:** the cluster machinery (mnode/dnode/vnode groups) for a single-node Pi build.

## See also
[[apache-iotdb]] · [[trtable]] · [[time-partitioning]] · [[lsm-tree]] · [[storage-engine-landscape]] · [[iot-data-characteristics]]

## References
- Storage internals (3.x): https://docs.tdengine.com/internals/storage/
- Data model and architecture (2.0): https://docs.tdengine.com/2.0/architecture
- Vendor overview: https://tdengine.com/tsdb-architecture-core-technology-explained/
