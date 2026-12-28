---
title: Block size trade-offs (why 64 KB)
type: concept
tags: [storage-engine, block-size, compression, read-amplification]
sources: [siow-2018-tritandb]
updated: 2026-12-28
---

# Block size trade-offs

**TL;DR.** The size of a compressed time-partitioned block (`b_size`) trades **compression ratio** against **index size and write cost**, and **range-query precision** against **scan efficiency**. TritanDB swept `b_size = 2^12 × 2^x` bytes for `x ∈ {2..8}` (16 KB to 1 MB) across four storage structures. It picked **64 KB (x=4)** as the best balance for reads, with TrTables best at every size. Industry converges on similar orders of magnitude: Prometheus chunks hold about 120 samples, about 1–2 KB; Parquet pages are around 1 MB and row groups 128 MB; ClickHouse granules are 8192 rows.

## Effects measured ([[siow-2018-tritandb]], Figs. 6–9)
| Effect | Smaller blocks | Larger blocks |
|---|---|---|
| **DB size** with Gorilla | **Smaller.** Localised leading/trailing-zero windows reset more often. | Larger. Windows widen over time and are never reset. |
| Index entries | More (index memory grows) | Fewer |
| Ingest, B+/hash tree | Much slower (up to 10× at x=2): more keys to maintain | Converges with TrTables/LSM at x=8 |
| Ingest, TrTables/LSM | Flat across sizes (append-only) | Flat |
| Full scan | Slower at x=2 (more per-block overhead) | Slower at x=8 |
| Range query | Less over-read at the edges | More wasted decode at range edges |
| **Sweet spot** | **x=4, i.e. 64 KB** (reads) | |

Other observations:
- In SRBench the largest per-station block was smaller than the smallest `b_size`, so block size made no difference. **Many small series never fill a block**, which argues for multi-series files.
- Taxi data has many identical timestamps. Blocks must be larger than the longest run of the same timestamp to avoid key clashes in tree stores.

## Generalising
- Block size should cap **both bytes and time span**. A time cap aligns blocks to rollup boundaries ([[time-partitioning]]). A byte cap bounds decode cost.
- Gorilla's ratio grows as blocks shrink, but this is an artefact of XOR window drift. Codecs with per-block parameters (ALP, FOR/bit-packing) prefer **fixed row counts** (1024 values for FastLanes/ALP vectors).
- SIMD decoders want fixed-count vectors (1024). I/O wants block sizes aligned to pages or erase blocks: 4 KB pages, 128 KB+ SD-card erase blocks ([[flash-and-sd-card-wear]]).

## Relevance to a lightweight TSDB
**Adopt the methodology, revisit the number.** Use a two-level scheme:
- **Vectors of 1024 values** per column as the unit of encoding and SIMD (ALP/FastLanes style), each with min/max/sum/count.
- **Blocks/row groups of about 64 KB–1 MB**, aligned to a time partition, as the I/O unit.

Re-run the paper's sweep on the new codecs, and on SD cards and NVMe ([[benchmarking-methodology]]).

## See also
[[trtable]] · [[gorilla-xor-compression]] · [[fastlanes]] · [[zone-maps]] · [[time-partitioning]] · [[storage-engine-landscape]]

## References
- [[siow-2018-tritandb]], Sections 4.3.5–4.3.8
