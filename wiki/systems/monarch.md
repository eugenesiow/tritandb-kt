---
title: Monarch (Google)
type: system
tags: [in-memory, distributed, recovery-log, admission-window, collection-aggregation, metrics]
sources: [adams-2020-monarch]
updated: 2026-12-28
---

# Monarch

**TL;DR.** Google's planet-scale, multi-tenant, **in-memory** TSDB (VLDB 2020), in production since 2010 and the successor to Borgmon. It holds close to **1 PB of compressed data in RAM**, ingests TB/s, and serves millions of QPS. Storage is deliberately simple: **leaves** keep data in a lightly compressed in-memory store, write **best-effort recovery logs** to Colossus (without waiting for acks), and background jobs rewrite logs into a long-term repository. For late data it uses a **sliding admission window**: deltas older than the window are *rejected*, so buckets become immutable and compress well. That is a policy answer to OOO, not a storage one.

## Storage-relevant design ([[adams-2020-monarch]])
| Mechanism | Detail |
|---|---|
| Leaf in-memory store | Timestamp sequences **shared across series of the same target** (~10 series per timestamp sequence on average). Delta + RLE for values incl. distributions. Optimised for low fragmentation and allocation churn. "Only light compression" to balance CPU vs memory |
| Recovery logs | Same data as leaves, on disk, in a write-optimised format. Leaves **don't wait for acks**, so the system keeps running even if all Colossus instances are unavailable. Logs are compacted into a read-optimised format and merged into the long-term repository |
| Range moves | The destination leaf replays recovery logs for the range, after waiting ~1 s for the source's logs to land |
| Collection aggregation | Clients send **deltas** (TD = 10 s). Leaves bucket deltas by end time and reduce them (e.g. sum). Admission window TW = TD + TrueTime uncertainty. Older deltas are rejected ("negligible fraction"). Finalized buckets are written to the store and logs |
| Sharding | Lexicographic by target key, so all of a target's metrics land on one leaf. Called out as a key lesson |

## Relevance to a lightweight TSDB
- **Adopt:** **shared timestamp columns** for series from the same device. Heracles ([[wang-2021-heracles]]), TsFile aligned series ([[zhao-2024-tsfile]]) and PromTCS ([[kong-2027-promtcs]]) all exploit the same fact: IoT devices emit many sensors on one clock ([[iot-data-characteristics]]). Also an **admission window** as an explicit, configurable late-data cutoff. It bounds how far back any immutable block can be reopened.
- **Adapt:** best-effort logging is acceptable for monitoring and probably not for IoT records. Offer it as a durability level ([[fsync-and-durability]]).
- **Avoid:** an all-in-RAM design on a Pi. Monarch can afford it because a long-term repository sits behind it.

## See also
[[gorilla-beringei]] · [[out-of-order-ingestion]] · [[head-block-and-wal]] · [[storage-engine-landscape]] · [[downsampling-and-rollups]] · [[sketches]]

## References
- [[adams-2020-monarch]]: PVLDB 13(12): 3181–3194, 2020. https://www.vldb.org/pvldb/vol13/p3181-adams.pdf
