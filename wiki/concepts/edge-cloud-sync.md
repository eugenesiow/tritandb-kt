---
title: Edge-to-cloud synchronisation for time-series data
type: concept
tags: [edge, cloud, replication, sync, fog-computing, object-storage]
sources: [https://fly.io/blog/litestream-revamped/, https://iotdb.apache.org/UserGuide/latest/User-Manual/Data-Sync_apache.html, https://www.vldb.org/pvldb/vol17/p4064-song.pdf, https://dev.to/reductstore/reductstore-vs-minio-influxdb-on-lte-network-who-really-wins-the-speed-race-5c0g]
updated: 2026-12-28
---

# Edge-cloud sync

**TL;DR.** In fog computing, the edge node (a Pi) ingests locally, keeps serving queries during disconnection, and ships data upstream when the link allows. Time series make this easier than general replication: data is **append-mostly, time-ordered and immutable once a block is sealed**. The best pattern is **block shipping**: replicate sealed, compressed, checksummed immutable blocks (plus optionally the WAL tail) to the cloud tier or to object storage, idempotently, keyed by (node, series-set, time range, content hash). Industry exemplars are IoTDB's TsFile sync and Pipe, Litestream's LTX page shipping for SQLite, ReductStore's append-only replication, and Prometheus remote write as the "push samples" alternative.

## Patterns
| Pattern | How | Examples | Pros | Cons |
|---|---|---|---|---|
| **Sample forwarding** | Re-send samples via a write protocol | Prometheus remote write / Agent mode; OTel Collector | Simple; cloud can be any TSDB | Re-encodes data; WAN cost; at-least-once dupes |
| **Block / file shipping** | Upload sealed immutable files; cloud loads them | IoTDB Sync Tool → Pipe ([docs](https://iotdb.apache.org/UserGuide/latest/User-Manual/Data-Sync_apache.html)); Thanos sidecar; TsFile ([PVLDB'24](https://www.vldb.org/pvldb/vol17/p4064-song.pdf)) | Ships compressed bytes (≈10× less WAN); idempotent by hash; cheap on the edge CPU | Latency = block seal interval; cloud must read the edge format |
| **WAL / page shipping** | Stream log or page deltas to object storage | Litestream (SQLite) LTX files with TXIDs and compaction ([Fly.io](https://fly.io/blog/litestream-revamped/)) | Point-in-time restore; near-real-time | Tied to the storage format; restore semantics needed |
| **Append-only blob replication** | Replicate records by bucket/entry with filters | ReductStore replication ([[reductstore]]) | Selective (by label); works over flaky links | Blob-oriented |
| **Pull / federation** | Cloud queries the edge | Prometheus federation | No upstream storage | Edge must be reachable; NAT |

## Design for a lightweight TSDB
1. **Sealed blocks are the replication unit.** Name them by content hash plus time range. Upload with `PUT if-not-exists` (S3 conditional writes) so retries are idempotent.
2. **A cursor per destination**, persisted locally (last shipped block id / WAL offset). Resume after reboot or link loss.
3. **Store-and-forward with a retention floor.** Never delete unshipped blocks unless the disk is critically full. Then apply an explicit policy (drop oldest, or downsample first), and count what was dropped ([[retention-and-ttl]]).
4. **Optional downsampling at the edge** (e.g. 1 s → 1 min aggregates) for constrained links. Ship raw blocks when the link is good.
5. **Low-latency tail.** For dashboards, optionally forward the WAL tail as remote write while blocks follow later. The cloud dedups by (series, ts).
6. **Same file format edge and cloud** (columnar, e.g. a [[parquet]]-compatible or custom block format) so the cloud tier can query shipped blocks in place on [[object-storage-tiering]].
7. **Bandwidth shaping and backoff**; resumable multipart uploads for cellular links. ReductStore's LTE comparison against MinIO and InfluxDB is a vendor benchmark ([dev.to](https://dev.to/reductstore/reductstore-vs-minio-influxdb-on-lte-network-who-really-wins-the-speed-race-5c0g)).
8. **Clock sanity.** Edge clocks drift; record ingest-time and device-time and expose the skew.

## Relevance to a lightweight TSDB
**Adopt** block shipping of immutable, checksummed blocks to S3-compatible storage with a persisted cursor (Litestream-style operational simplicity), plus optional remote-write forwarding for the tail. This turns TritanDB's immutable per-series files ([[trtable]]) into a natural replication unit.

## See also
[[object-storage-tiering]] · [[parquet]] · [[reductstore]] · [[litestream]] · [[sqlite-timeseries]] · [[retention-and-ttl]] · [[ingestion-protocols]] · [[lightweight-systems-landscape]]

## References
- Litestream revamped (LTX): https://fly.io/blog/litestream-revamped/
- IoTDB data sync / Pipe: https://iotdb.apache.org/UserGuide/latest/User-Manual/Data-Sync_apache.html
- Apache TsFile, PVLDB 17: https://www.vldb.org/pvldb/vol17/p4064-song.pdf
- ReductStore LTE benchmark (vendor): https://dev.to/reductstore/reductstore-vs-minio-influxdb-on-lte-network-who-really-wins-the-speed-race-5c0g
