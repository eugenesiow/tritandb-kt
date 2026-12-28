---
title: M3DB (Uber)
type: system
tags: [storage-engine, commit-log, fileset, block, out-of-order, cold-writes, m3tsz]
sources: [https://m3db.io/docs/architecture/m3db/engine/, https://deploy-preview-2795--m3db.netlify.app/docs/m3db/architecture/commitlogs]
updated: 2026-12-28
---

# M3DB

**TL;DR.** Uber's distributed Go TSDB (open source, part of M3). Each series encodes points into an in-memory **M3TSZ** stream (a Gorilla/TSZ variant) inside per-**block** buckets (e.g. 2 h). An uncompressed **commit log** is used for recovery only, never for reads. When a block's window closes it is flushed as an immutable **fileset** (data, index, summaries, bloom filter, digests, checkpoint). Late writes beyond `bufferPast` are **cold writes**: buffered separately and merged into a new superset fileset by a "cold flush". It is a clean warm/cold split for late data.

## Engine ([M3DB engine docs](https://m3db.io/docs/architecture/m3db/engine/))
| Aspect | Detail |
|---|---|
| Hierarchy | database → namespaces (retention, blockSize) → shards (hash of series ID) → series → buffer + cached blocks |
| Buffer | Buckets per block start. Bucket version 0 is active. **OOO writes get a new encoder**, and a background tick merges encoders per series+block |
| Warm vs cold | Writes in `(now − bufferPast, now)` are warm. Older ones are cold |
| Flush | Warm flush writes a fileset per shard+block. Cold flush merges cold buckets with the existing fileset into a **new superset volume** |
| Fileset | info, index, summaries, bloom filter, data, digests, checkpoint (digest of digests, written last = commit marker) |
| Commit log | One per process. Uncompressed. fsync per write or batched. Snapshots (same format as filesets) let old commit logs be deleted and speed bootstrap ([commit log docs](https://deploy-preview-2795--m3db.netlify.app/docs/m3db/architecture/commitlogs)) |
| Compression | M3TSZ ≈ **1.45 B/point** vs 2.42 for standard TSZ on Uber workloads (vendor) |
| Read | buffer + cache + filesets (bloom → summaries → index → data). Returns whole compressed blocks |
| Limits | No deletes. Retention mandatory. No far-future writes |

## Relevance to a lightweight TSDB
- **Adopt:** a **checkpoint file written last** as the atomic commit marker of an immutable file set (Gorilla and VictoriaMetrics do the same). The warm/cold window split for late data. A cold flush that writes a *new* superset file rather than mutating one.
- **Adapt:** smaller blocks mean less memory but worse compression, and M3 exposes this as `blockSize`. TrTables flush per 64 KB block, which bounds memory per series by bytes rather than time ([[block-size-tradeoffs]]).
- **Avoid:** an uncompressed commit log on SD cards. Compress or batch it ([[write-ahead-log]], [[flash-and-sd-card-wear]]).

## See also
[[prometheus-tsdb]] · [[gorilla-beringei]] · [[out-of-order-ingestion]] · [[head-block-and-wal]] · [[storage-engine-landscape]]

## References
- M3DB storage engine: https://m3db.io/docs/architecture/m3db/engine/
- Commit logs and snapshots: https://deploy-preview-2795--m3db.netlify.app/docs/m3db/architecture/commitlogs
