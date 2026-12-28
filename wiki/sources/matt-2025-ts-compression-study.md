---
title: "Matt, Huang & Maag (2025): Lossless Compression of Time Series Data — A Comparative Study"
type: source
tags: [compression, benchmark, survey, time-series, paper]
sources: [https://arxiv.org/abs/2510.07015]
updated: 2026-12-28
---

# Matt et al. 2025: comparative study (ETH Zürich / ABB; arXiv 2510.07015)

**TL;DR.** The study frames every compressor as **transform** (delta, RLE, BWT/MTF, Quantile Reshuffling) **+ entropy coder** (Huffman, Golomb, LZ, ANS). It ablates each stage on synthetic signals (sine, sine+noise, noise, switching) and five real datasets (UCR archive, PAMAP2, AMPds2, ABB Drive, MSRC-12). Methods: Huffman, DRH, Golomb, Blosc, LZSS, Snappy, LZ4, zlib, Zstd, Brotli, bzip2, LZMA, Sprintz, Pcodec. Data is re-quantised to 16-bit integers.

## Key findings
- **Sprintz and Pcodec form the Pareto front.** Sprintz runs at Snappy/LZ4 speed with near-Brotli ratio. Pcodec "compresses better than any other method" and is faster than Brotli, LZMA and bzip2.
- Zstd, zlib, LZSS and Blosc "lie below the Pareto front, yielding strictly worse trade-offs".
- **Delta coding is crucial.** Brotli/bzip2 scores rise by > 10% with delta on UCR and PAMAP2 (Table II: Brotli 0.31 → 0.43 on UCR). But delta *hurts* on switching or constant-run data (ABB Drive: Brotli 0.60 → 0.56).
- Quantile Reshuffling rescues Sprintz on ABB Drive (0.23 → 0.45).
- "No single algorithm universally outperforms others across all datasets."

## Caveats
- Integer (re-quantised) data, so the float-specific codecs (Gorilla, Chimp, ALP, Elf) are not compared.

## Pages updated
[[sprintz]] · [[pcodec]] · [[general-purpose-compressors]] · [[compression-landscape]]

## References
- https://arxiv.org/abs/2510.07015
