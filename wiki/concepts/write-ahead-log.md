---
title: Write-ahead log (WAL) design for a TSDB
type: concept
tags: [durability, wal, group-commit, checksums, crash-recovery, ingestion]
sources: [rebello-2020-fsync, fsyncgate-2018, siow-2018-tritandb, https://pkg.go.dev/github.com/prometheus/prometheus@v0.51.2/tsdb/wlog, https://www.usenix.org/conference/fast18/presentation/alagappan]
updated: 2026-12-28
---

# Write-ahead log (WAL)

**TL;DR.** A WAL is an append-only, checksummed log of incoming writes. It is made durable (fsynced) before a write is acknowledged and replayed on restart to rebuild the in-memory head. For a TSDB, the WAL is the only durability mechanism for the mutable head: blocks/segments on disk are immutable once flushed (see [[head-block-and-wal]]). The design questions are: record framing, checksums, segment size, **group commit** (amortising fsync), what happens on a **torn tail**, and when segments can be deleted (after the head is flushed). TritanDB's "journaler" is a WAL-shaped ring-buffer consumer, but the paper leaves fsync policy, checksums and replay undefined ([[disruptor-ingest-pipeline]], [[siow-2018-tritandb]]).

## Reference design: Prometheus `wlog` (LevelDB lineage)
| Property | Prometheus TSDB WAL |
|---|---|
| Framing | Segment files written in **32 KiB pages**. Records that don't fit are split into first/middle/last fragments |
| Fragment header | 1 B type + 2 B length + **4 B CRC32** + payload |
| Segments | Default **128 MiB**; records never cross a segment, so old segments can be deleted whole |
| Torn writes | Only the last page of the newest segment may be partial |
| Recovery | On a read/CRC error, *repair* truncates everything after the corruption point |
| Checkpointing | After head compaction, live series records are rewritten into a checkpoint, and old segments are dropped |

Source: [Prometheus wlog package docs](https://pkg.go.dev/github.com/prometheus/prometheus@v0.51.2/tsdb/wlog). It inherits the LevelDB/RocksDB log format, which is a good, battle-tested default.

## Design checklist
1. **Record = batch, not point.** Log a whole ingest batch (series refs + timestamps + values), ideally already lightly encoded. Per-point records multiply header and CRC overhead.
2. **Series-definition records separate from sample records** (as Prometheus does). Then sample records carry a 4–8 byte series ref, not the label set.
3. **Checksum every record** (CRC32C has hardware support on x86 SSE4.2 and ARMv8). On replay, stop at the first bad CRC *in the tail*. Corruption in the middle is a different failure (media error) and must not be silently truncated. [Protocol-aware recovery (FAST'18 best paper)](https://www.usenix.org/conference/fast18/presentation/alagappan) shows that confusing crash-truncation with corruption loses data in replicated systems.
4. **Group commit.** One writer thread drains the ingest queue, appends N batches, issues **one fsync**, then acks all N. This is "natural batching" ([[ring-buffer-ingestion]]): the batch is whatever accumulated during the previous fsync. With fsync at ~1–20 ms on flash, this is the difference between ~100 acks/s and ~100k+ points/s per core. Group commit raises p99 above p50, so report both ([example implementation note](https://docs.rs/fsqlite-wal/0.1.10/src/fsqlite_wal/group_commit.rs.html)).
5. **Durability modes** must be explicit: `sync` (ack after fsync), `batch(interval)` (ack immediately; fsync every X ms, bounded loss window), `none`. Edge devices on SD cards often want `batch(1–30s)` to save flash wear ([[flash-and-sd-card-wear]]).
6. **Pre-allocate segments** (`fallocate`) and fsync the *directory* after creating or renaming a segment. Otherwise the file itself may vanish on crash ([Pillai et al., OSDI'14](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai)).
7. **On fsync error, crash and replay** rather than retry ([[fsync-and-durability]]).
8. **Bound the WAL.** Flush the head to an immutable block at a size or time threshold, then truncate. Replay time is a footprint metric: on a Pi, a 128 MiB WAL replay should take seconds, not minutes.

## Alternatives
- **No WAL, small immutable segments** (write-ahead *data*): flush every few seconds straight to small files; lose at most one interval. Used by some edge stores; simpler but causes more compaction.
- **Replicated WAL / object-store WAL** (cloud-native TSDBs): durability comes from quorum or S3. Not relevant on one Pi, but relevant for [[edge-cloud-sync]].
- **Upstream durability**: if the source is MQTT QoS1 or Kafka, the DB can ack late and rely on redelivery ([[ingestion-protocols]]).

## Relevance to a lightweight TSDB
**Adopt** a LevelDB-style framed log: 32 KiB blocks, CRC32C, batch records, series-ref records, group commit from a single writer, explicit durability modes, and panic-on-fsync-error. **Adapt** the fsync interval to the medium (NVMe: per batch; SD card: seconds). **Avoid** journaling every ring-buffer slot one by one, as TritanDB's journaler implies.

## See also
[[fsync-and-durability]] · [[head-block-and-wal]] · [[ring-buffer-ingestion]] · [[disruptor-ingest-pipeline]] · [[flash-and-sd-card-wear]] · [[deterministic-simulation-testing]] · [[lightweight-systems-landscape]]

## References
- Prometheus WAL format: https://pkg.go.dev/github.com/prometheus/prometheus@v0.51.2/tsdb/wlog
- Alagappan et al., Protocol-Aware Recovery for Consensus-Based Storage, FAST 2018: https://www.usenix.org/conference/fast18/presentation/alagappan
- Pillai et al., All File Systems Are Not Created Equal, OSDI 2014: https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai
- [[rebello-2020-fsync]], [[fsyncgate-2018]], [[siow-2018-tritandb]]
