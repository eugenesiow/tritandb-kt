---
title: Out-of-order and late data ingestion
type: concept
tags: [out-of-order, late-data, write-path, compaction, iot]
sources: [kang-2022-iotdb-separation, wang-2023-iotdb, adams-2020-monarch, https://grafana.com/blog/2022/09/07/new-in-grafana-mimir-introducing-out-of-order-sample-ingestion, https://questdb.com/docs/concepts/out-of-order-data/, https://m3db.io/docs/architecture/m3db/engine/]
updated: 2026-12-28
---

# Out-of-order (OOO) ingestion

**TL;DR.** IoT data arrives out of order because of clock skew, network jitter, gateway batching, and backfill after outages. Industry converged on **two tiers**: (1) a small in-memory window that absorbs *mild* disorder at near-zero cost (TritanDB's [[quantum-reordering-buffer]], Prometheus' 30-sample OOO buffer, IoTDB's delayed MemTable), and (2) a **separate late-data path** that writes overlapping files and reconciles at query and compaction time. Rejecting data older than a window (Monarch) is the third option. No major system rewrites immutable files in place.

## Approaches
| System | Mild disorder | Truly late data | Reconcile |
|---|---|---|---|
| [[tritandb]] (2017) | QRB insertion-sorts a window of q points | Rejected if older than the min allowed timestamp | n/a |
| [[prometheus-tsdb]] ≥2.39 | Per-series OOO buffer ≤30 samples, uncompressed. `out_of_order_time_window` | OOO chunks mmapped, logged in a **write-behind log** | Query merges in-order + OOO readers. Compaction may emit overlapping blocks, then vertical compaction ([Grafana](https://grafana.com/blog/2022/09/07/new-in-grafana-mimir-introducing-out-of-order-sample-ingestion)) |
| [[apache-iotdb]] | — | Point older than device's **stable time** → delayed MemTable → unsequence TsFile | Compaction into non-overlapping sequence files. Separation chosen adaptively ([[kang-2022-iotdb-separation]]) |
| [[questdb]] | Sorted in WAL apply blocks | O3 merge: prefix/merge/suffix, **partition split** then squash | At commit. Memory 16 MB per column ([docs](https://questdb.com/docs/concepts/out-of-order-data/)) |
| [[m3db]] | New encoder per OOO write, merged on tick | **Cold writes** beyond `bufferPast` | Cold flush writes a new superset fileset ([docs](https://m3db.io/docs/architecture/m3db/engine/)) |
| [[victoriametrics]], [[clickhouse]] | Irrelevant: each batch is sorted into a part | Overlapping parts | Background merges |
| [[monarch]] | Bucketing within admission window | **Rejected** (negligible fraction) | Buckets finalized and immutable ([[adams-2020-monarch]]) |
| [[btrdb]] | Coalescence buffer (5 s / 16k points) | Any time: new COW version | Versioned tree |
| [[timescaledb]] | Rowstore chunk | Insert into compressed chunk via rowstore write-through | Recompress chunk |

## What research says
- **Separation is workload-dependent** ([[kang-2022-iotdb-separation]]). Few, short delays favour separating late data. Systematic batch resends (gateways reconnecting) can make separation *worse* in write amplification. Measure the delay distribution and adapt.
- **Detection is O(1)** with a per-series high-water mark of flushed time (IoTDB "stable time", Prometheus head maxt).
- Real fractions are small: ~0.0375% OOO in one IoTDB deployment ([[kang-2022-iotdb-separation]]), and "negligible" rejected traffic at Monarch.
- Cost when present: Grafana saw 0 to +50% ingester CPU at high OOO rates (vendor).
- Multi-column compaction in IoTDB targets the space amplification caused by OOO inserts and updates ([VLDB 2024](https://vldb.org/pvldb/vol17/p2974-song.pdf)).

## Recommended pattern for a lightweight TSDB
1. **Reorder buffer** per series (QRB, a few seconds or ≤N points) → in-order head block.
2. **High-water mark** per series = max flushed timestamp. Anything older goes to a **late-data side buffer** (one per time partition, not per series), flushed as small overlay files with their own block index.
3. Query = merge(in-order blocks, overlays) only where the time ranges overlap (block-index min/max makes this cheap).
4. Background **per-partition fold**: rewrite only affected blocks of affected series, then publish atomically. This is the only "compaction" in the system.
5. Optional **admission window** (reject beyond X days) to bound how far back immutable data can be reopened.

## See also
[[quantum-reordering-buffer]] · [[trtable]] · [[time-partitioning]] · [[lsm-tree]] · [[head-block-and-wal]] · [[storage-engine-landscape]] · [[iot-data-characteristics]] · [[unevenly-spaced-time-series]]

## References
- [[kang-2022-iotdb-separation]], [[wang-2023-iotdb]], [[adams-2020-monarch]]
- Grafana Mimir OOO: https://grafana.com/blog/2022/09/07/new-in-grafana-mimir-introducing-out-of-order-sample-ingestion
- PromLabs 2.39: https://promlabs.com/blog/2022/10/05/whats-new-in-prometheus-2-39/
- QuestDB OOO: https://questdb.com/docs/concepts/out-of-order-data/
- M3DB engine: https://m3db.io/docs/architecture/m3db/engine/
- IoTDB multi-column compaction: https://vldb.org/pvldb/vol17/p2974-song.pdf
