---
title: Quantum Re-ordering Buffer (QRB)
type: concept
tags: [ingestion, out-of-order, buffer, tritandb]
sources: [siow-2018-tritandb]
updated: 2026-12-28
---

# Quantum Re-ordering Buffer (QRB)

**TL;DR.** The QRB is a small per-series window that absorbs **bounded out-of-order arrivals** before data reaches the memtable. When it holds `q` elements (a *quantum*), it insertion-sorts them, which is cheap because they are almost sorted. It flushes the oldest `a·q` to the memtable and keeps the newest `(1−a)·q` as the start of the next window. Points older than the buffer's minimum timestamp are **rejected as "late"**. It is a simple and effective answer to jitter from wireless networks. Modern TSDBs replace hard rejection with a separate out-of-order path ([[out-of-order-ingestion]]).

## Definition ([[siow-2018-tritandb]], Definition 4.1)
- `Q`: a list-like window of (timestamp, row) pairs.
- `q`: the size that triggers an **expiration**. Insertion-sort the window, flush the first `a × q` elements to the memtable, and keep the remaining `(1−a) × q`.
- The paper writes `1 < a < 0`, a typo: it means `0 < a < 1`.
- Insertion sort is `O(nk)`, where `k` is the furthest any element sits from its sorted position. That is near-linear for slightly disordered data.
- `t_minA` is the first timestamp left in the buffer. A new point with `t < t_minA` is **rejected and marked late**, and a warning is returned.
- Example (Fig. 5): q=6, a=4/6. Sort, flush 4, keep 2, then append the next arrivals.

## Concurrency
In the paper, the QRB is backed by a concurrent `ArrayBlockingQueue`. Drain, sort and putting the remainder back are `synchronized`. The flush to the memtable is synchronized with the memtable flush (Listing 6.2a). Reads call `QRB.get(start, end)` and scan it linearly.

## Tuning trade-offs
| Larger q | Smaller q |
|---|---|
| Tolerates more disorder | Lower latency until data is queryable in compressed form |
| More memory per series (× number of series!) | Less memory |
| Longer sort | More frequent flushes |

The tolerance is defined in *count*, not *time*. A slow, uneven sensor and a 1 kHz sensor need very different `q` for the same lateness in seconds. Tolerance should be expressed as a **time window** (as Prometheus does with `out_of_order_time_window`, or QuestDB with its O3 lag).

## In this repo
`src/main/kotlin/com/tritandb/engine/tsc/QRB.kt` implements drain, insertion sort and split. However:
- the **memtable flush is commented out** (the flushed array is dropped),
- **`min` is never updated**, so late points are never rejected,
- the insertion sort is a bubble-style swap loop. It is correct, but uses swaps rather than shifts.

See [[tritandb-code-map]].

## Relevance to a lightweight TSDB
**Adapt.** Keep a small sorted in-memory head, but:
1. Size the window by **time**, not count. A head block covering the last N minutes is effectively one large QRB.
2. **Don't drop late data.** Route points older than the head to an out-of-order buffer that is flushed as separate overlapping blocks and merged at query time or during compaction. This is what Prometheus has done since v2.39 and what IoTDB's sequence/unsequence separation does ([[out-of-order-ingestion]], [[kang-2022-iotdb-separation]]).
3. Use a per-series sorted structure (e.g. append plus a "sorted until" watermark) rather than a blocking queue, and avoid locks on the hot path ([[ring-buffer-ingestion]]).

## See also
[[trtable]] · [[out-of-order-ingestion]] · [[head-block-and-wal]] · [[disruptor-ingest-pipeline]] · [[tritandb]]

## References
- [[siow-2018-tritandb]], Section 4.3.4 and Listing 6.2
