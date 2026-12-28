---
title: Pcodec (Pco), a binning + tANS numerical codec
type: concept
tags: [compression, integers, floating-point, entropy-coding, ans, pcodec, cold-storage]
sources: [loncaric-2025-pcodec, matt-2025-ts-compression-study, https://arxiv.org/abs/2502.06112, https://github.com/pcodec/pcodec]
updated: 2026-12-28
---

# Pcodec (Pco)

**TL;DR.** Pco (Loncaric, Jeppesen & Zinberg; arXiv 2502.06112, 2025; work started 2021) is a lossless codec for numeric columns (u/i8–64, f16/32/64). It aims at **ratio first**, speed second. It works in three steps. (1) A **mode** splits numbers into smoother integer latents: Classic, IntMult (e.g. ms timestamps stored as µs), FloatMult (prices in multiples of 0.01), FloatQuant. (2) Optional **delta** encoding (order chosen automatically, or "lookback"). (3) The latents are put into **histogram bins**, each latent stored as a tANS-coded bin index plus a raw offset. On six real datasets it gets **29–94% higher compression ratio** than the best alternative (Blosc Shuffle+Zstd, Parquet Dict/Delta+Zstd, SPDP, TurboPFor+Zstd, Vortex), even when those get 50% more compression time. Decompression is "> 1 GiB/s per thread". Zarr and CnosDB use it. For a lightweight TSDB, Pco is the **cold-tier / archival codec** for large chunks (≥ 10k values). It is too chunk-hungry for small hot blocks.

## Numbers
| Dataset | Best alternative | Alt ratio | Pco ratio | Gain |
|---|---|---|---|---|
| Air Quality | Blosc Shuffle+Zstd (L4) | 7.54 | 14.62 | +94% |
| Housing | Blosc Shuffle+Zstd (L5) | 2.37 | 3.07 | +29% |
| Payments | Zstd (L4) | 9.06 | 12.21 | +35% |
| r/place | Blosc Shuffle+Zstd (L4) | 4.18 | 6.30 | +51% |
| Taxi | Parquet Dict+Zstd (L2) | 5.29 | 6.94 | +31% |
| Twitter | SPDP (L3) | 13.74 | 18.04 | +31% |

Source: [[loncaric-2025-pcodec]], Table 4. The datasets are columnar, not specifically IoT. Pco at level 2 was 37% faster than Parquet Delta+Zstd L1 at equal ratio, in the closest case.

**Independent check:** in the ETH/ABB comparative study ([[matt-2025-ts-compression-study]]), "Sprintz and Pcodec achieve the best trade-off". Pco "compresses better than any other method" and is slower than Sprintz but faster than Brotli, LZMA and bzip2. Zstd, zlib, LZSS and Blosc fell *below* the Pareto front.

## Structure and constraints ([GitHub README](https://github.com/pcodec/pcodec))
- **Chunk** (one mode, delta and bin config) should hold > ~10k numbers. **Page** > ~1k numbers. **Batch** = 256 numbers, the unit of decompression. Default max page 2¹⁸.
- The wrapped API lets a host format (your block format) own nulls, columns and seeking. The standalone format is for proofs of concept.
- Compression suffers if a chunk mixes different series, has too few numbers, or is inherently 2-D.
- Bindings: Rust (reference), Python, Java, C, and a CLI with benchmarks for competitor codecs.

## Relevance to a lightweight TSDB
- **Adapt for cold data.** When compacting old partitions (e.g. day or week files, or object-storage tiering; see [[object-storage-tiering]] and [[retention-and-ttl]]), re-encode each column with Pco. The expected gain over ALP/delta+bit-pack is roughly 1.3–2× in size, at the cost of slower, tANS-bound decode (≈1 GiB/s/thread, still fine on a Pi for cold scans).
- **Avoid for hot blocks.** 64 KB blocks hold ≈8k doubles, below Pco's recommended chunk size, and tANS decode is serial within a batch.
- **Steal ideas:** *IntMult/GCD detection* and *FloatMult* (find a common decimal base) are cheap. The FloatMult idea overlaps ALP's decimal scaling.

## See also
[[integer-encodings]] · [[alp-compression]] · [[sprintz]] · [[general-purpose-compressors]] · [[compression-landscape]]

## References
- [[loncaric-2025-pcodec]]: https://arxiv.org/abs/2502.06112
- https://github.com/pcodec/pcodec
- [[matt-2025-ts-compression-study]]: https://arxiv.org/abs/2510.07015
