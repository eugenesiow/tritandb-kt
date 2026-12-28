---
title: "Kang et al. 2022: Separation or Not: On Handling Out-of-Order Time-Series Data in Leveled LSM-Tree"
type: source
tags: [out-of-order, lsm, write-amplification, iotdb, memtable]
sources: [https://sxsong.github.io/doc/22icde-separation.pdf]
updated: 2026-12-28
---

# Kang, Huang, Song, et al. (2022). *Separation or Not*. IEEE ICDE 2022

**TL;DR.** An industrial paper from the Apache IoTDB team. It asks whether late points should be buffered in a **separate out-of-order MemTable** (IoTDB's policy πs) or mixed into one MemTable (conventional LSM policy πc), given a fixed memory budget. Answer: **it depends on the delay distribution**. The paper builds analytic models of write amplification (WA) for both policies, finds the (sub)optimal split of memory between the in-order and OOO MemTables, and ships an analyzer in IoTDB that picks the policy online. Note: often cited as "VLDB 2022", but it was published at **ICDE 2022** (DOI 10.1109/ICDE53745.2022.00315).

## Key claims
- **Why separate (πs):** in-order SSTables never overlap, so time-range queries read fewer files. OOO points accumulate, so each merge rewrites a given period fewer times.
- **Why not:** when the OOO MemTable fills, it may overlap **many** L1 SSTables that πc would never have rewritten. With heavy disorder πs can have *higher* WA (paper Fig. 2). With few OOO points, πc compacts rarely and WA ≈ 1.
- **Models:** a point is in-order iff it is newer than everything on disk. WA estimates under πc and under πs as a function of C_seq capacity, for given delay distribution and generation interval. They fit experiments on 12 synthetic delay distributions and real datasets (a sliding-window estimator handles changing distributions).
- **Memory split matters:** under πs, too small a C_seq forces frequent flushes. Too small a C_nonseq means frequent overlapping merges. The minimum-WA C_seq is computed.
- **Case study (engineering machinery, dataset H):** devices buffer data during link failures and resend every ~5×10⁴ ms, creating systematic delays. There **πc had lower WA** and the analyzer chose it. On another real dataset (S-9, irregular intervals) πs won. Query latency: πs is better for historical windows ≥20 s, and similar for recent data.
- Average OOO fraction in one deployment: about 0.0375% of points (paper, industrial deployment case study).

## Relevance to a lightweight TSDB
- **Adopt:** treat "separate late data" as a *measured* decision. Track a cheap delay histogram per series or device and switch policy. The stable-time test (newer than anything flushed?) is O(1).
- **Adapt:** TrTables have no compaction, so "WA" turns into "how many blocks get rewritten or overlaid by late data". The same model applies to choosing the [[quantum-reordering-buffer]] size versus a late-data side file.
- **Avoid:** assuming separation is always good. Batch-resend delays (very common for IoT gateways, [[edge-cloud-sync]]) favour *not* separating, or a larger reorder window.

## See also
[[apache-iotdb]] · [[out-of-order-ingestion]] · [[lsm-tree]] · [[wang-2023-iotdb]] · [[quantum-reordering-buffer]]

## References
- PDF: https://sxsong.github.io/doc/22icde-separation.pdf
