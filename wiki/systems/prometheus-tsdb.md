---
title: Prometheus TSDB (v2/v3 storage engine)
type: system
tags: [storage-engine, head-block, wal, mmap, compaction, out-of-order, inverted-index, metrics]
sources: [https://ganeshvernekar.com/blog/prometheus-tsdb-the-head-block/, https://ganeshvernekar.com/blog/prometheus-tsdb-persistent-block-and-its-index/, https://ganeshvernekar.com/blog/prometheus-tsdb-compaction-and-retention/, https://prometheus.io/docs/prometheus/latest/storage/, https://grafana.com/blog/2022/09/07/new-in-grafana-mimir-introducing-out-of-order-sample-ingestion]
updated: 2026-12-28
---

# Prometheus TSDB

**TL;DR.** The canonical modern "head + immutable blocks" TSDB. Writes go to a WAL and to an in-memory **head block** of per-series compressed chunks (≤120 samples). Full chunks are **mmapped** to disk right away. Every ~2h the oldest 2h of the head is cut into an immutable **block** directory: chunks + inverted index + `meta.json` + tombstones. Blocks are then compacted in time-aligned ×3 steps (2h→6h→18h…). It averages **1–2 bytes/sample**. Out-of-order (OOO) ingestion was bolted on in 2022 as a separate per-series OOO head and a write-*behind* log. For a lightweight TSDB this is the most battle-tested reference design for the hot path. Its weak spot is memory per active series, which is what [[victoriametrics]] attacked.

## Write path
| Stage | Detail | Source |
|---|---|---|
| WAL | `wal/` dir, **128 MB segments**, at least 3 kept; checkpointed when the head is truncated | [storage docs](https://prometheus.io/docs/prometheus/latest/storage/) |
| Head chunk | Cut at **120 samples** or at the chunk-range (2h) boundary. At 15 s scrape, 120 samples ≈ 30 min | [Vernekar, head block](https://ganeshvernekar.com/blog/prometheus-tsdb-the-head-block/) |
| mmapped head chunks | Since v2.19 (2020) a full chunk is flushed to `chunks_head/` and mmapped. Only a reference stays on the heap. Grafana reported **up to 40% less memory** | [Grafana blog](https://grafana.com/blog/2020/06/10/new-in-prometheus-v2.19.0-memory-mapping-of-full-chunks-of-the-head-block-reduces-memory-usage-by-as-much-as-40) |
| Head → block | When the head spans `chunkRange × 3/2` (3h), the oldest 2h are compacted into a persistent block. The WAL is truncated and checkpointed | Vernekar |
| Restart | Replay mmapped chunks, then the WAL (snapshots on shutdown speed this up: `memory_snapshot.md` in format docs) | [format docs](https://github.com/prometheus/prometheus/blob/main/tsdb/docs/format/README.md) |

See [[head-block-and-wal]] for the general pattern and [[write-ahead-log]] for durability details.

## On-disk block layout ([Vernekar, part 4](https://ganeshvernekar.com/blog/prometheus-tsdb-persistent-block-and-its-index/))
```
01H...ULID/
  meta.json     ULID, minTime/maxTime (ms), stats, compaction{level, sources}
  chunks/000001 ≤512 MiB segment files; chunk = len(uvarint) | enc(1B) | data | CRC32
  index         symbol table | series (16B-aligned; id = offset/16) | postings | postings-offset table | TOC(52B)
  tombstones    (seriesRef, mint, maxt) intervals. The only file ever rewritten
```
- A chunk reference is 8 bytes: `file<<32 | offset`. Chunk metadata (mint/maxt delta-encoded) lives in the series entry of the index.
- The index is an [[inverted-index]] of label pair → sorted series-ID postings.
- Values use [[gorilla-xor-compression]], timestamps delta-of-delta ([[timestamp-compression]]).

## Compaction and retention ([Vernekar, part 6](https://ganeshvernekar.com/blog/prometheus-tsdb-compaction-and-retention/))
- Runs every minute. Priority: (1) **overlapping blocks** (vertical compaction: decode, dedup by timestamp, re-chunk to ≤120 samples); (2) **time-range buckets** 2h, 6h, 18h, 54h, 162h, 486h (each ×3). Max block = min(31 d, 10% of retention); (3) blocks with tombstones covering >5% of series.
- Retention deletes whole blocks only, by time or size. This is the big win of [[time-partitioning]]: deletes are `rm -r`.

## Out-of-order ingestion (Prometheus 2.39, Oct 2022)
Contributed by Grafana from Mimir ([PromLabs 2.39](https://promlabs.com/blog/2022/10/05/whats-new-in-prometheus-2-39/), [Grafana blog](https://grafana.com/blog/2022/09/07/new-in-grafana-mimir-introducing-out-of-order-sample-ingestion)):
- Opt-in `out_of_order_time_window`. Before this, any sample older than the series' last timestamp was rejected.
- Each series in the head gets an **OOO buffer of up to 30 samples, uncompressed**. When full it is compressed into an OOO chunk and mmapped. OOO chunks may overlap each other and in-order chunks.
- Durability uses a **write-behind log (WBL)**: it is written *after* the head is updated, because only then is it known whether a sample is OOO.
- Queries see two head readers (in-order and OOO) and merge overlapping chunks on the fly.
- After the normal 2h compaction, OOO data is compacted immediately. It may produce **several blocks** that overlap existing ones. Vertical compaction cleans them up later.
- Cost (Grafana, vendor): 0 to +50% CPU on ingesters at high OOO rates. Memory increase not noticeable.

## Numbers
| Metric | Value | Source |
|---|---|---|
| Bytes/sample on disk | 1–2 (avg) | [storage docs](https://prometheus.io/docs/prometheus/latest/storage/) |
| RAM per active series | ~8 GB per 1M series (third-party estimate) vs ~1 GB for VictoriaMetrics | [elest.io](https://blog.elest.io/inside-victoriametrics-why-it-needs-less-ram-than-prometheus/) (third-party) |
| Heracles (VLDB'21) on top of Prometheus TSDB | +171% insert throughput, −32% query latency, −30% space | [[wang-2021-heracles]] |
| PromTCS (FAST'27) | measured compaction write amplification of 5.4× for Prometheus-style blocks | [[kong-2027-promtcs]] |

## Query interface
HTTP JSON API (`/api/v1/query`, `query_range`): float-second timestamps and string values, not streamed. Remote read: snappy protobuf, with `STREAMED_XOR_CHUNKS` (2.13+) streaming raw Gorilla chunks in ~1 MB CRC frames, which cut memory from ~2.5 GB to ~50 MB per request. Grafana consumes the JSON natively. See [[prometheus-query-api]], [[query-wire-formats]].

## Relevance to a lightweight TSDB
- **Adopt:** the head/WAL/mmapped-full-chunk lifecycle, ULID-named immutable block directories with an atomic `meta.json` commit, retention by deleting whole time-partition directories, and the OOO design: a small bounded per-series OOO buffer, separate OOO chunks, merge at query time, fold in at compaction.
- **Adapt:** 120-sample chunks are tuned for 15–60 s scrapes. IoT sensors at 1–100 Hz want byte-sized blocks (e.g. 4–64 KB, see [[block-size-tradeoffs]]). Per-series in-RAM head structures cost ~KBs per series. On a Pi with 100k series that is fine. With 10M it is not.
- **Avoid:** the ×3 leveled block compaction if the per-series append-only layout ([[trtable]]) makes it unnecessary. The 5.4× WA measured by [[kong-2027-promtcs]] matters on SD cards ([[flash-and-sd-card-wear]]).

## See also
[[head-block-and-wal]] · [[out-of-order-ingestion]] · [[time-partitioning]] · [[victoriametrics]] · [[m3db]] · [[gorilla-beringei]] · [[object-storage-tiering]] · [[storage-engine-landscape]] · [[inverted-index]] · [[mmap-pitfalls]]

## References
- Ganesh Vernekar, Prometheus TSDB series (parts 1–7): https://ganeshvernekar.com/blog/prometheus-tsdb-the-head-block/
- Prometheus storage docs: https://prometheus.io/docs/prometheus/latest/storage/
- Format docs: https://github.com/prometheus/prometheus/blob/main/tsdb/docs/format/README.md
- Grafana, v2.19 mmapped chunks: https://grafana.com/blog/2020/06/10/new-in-prometheus-v2.19.0-memory-mapping-of-full-chunks-of-the-head-block-reduces-memory-usage-by-as-much-as-40
- Grafana, OOO ingestion in Mimir: https://grafana.com/blog/2022/09/07/new-in-grafana-mimir-introducing-out-of-order-sample-ingestion
- PromLabs, What's new in 2.39: https://promlabs.com/blog/2022/10/05/whats-new-in-prometheus-2-39/
