---
title: "Loncaric, Jeppesen & Zinberg (2025): Pcodec — Better Compression for Numerical Sequences"
type: source
tags: [compression, integers, floating-point, entropy-coding, paper]
sources: [https://arxiv.org/abs/2502.06112]
updated: 2026-12-28
---

# Loncaric et al. 2025: Pcodec (arXiv 2502.06112v2)

**TL;DR.** Pco has three stages: a *mode* (Classic / IntMult / FloatMult / FloatQuant) that decomposes numbers into smooth integer latents; automatic *delta* order or lookback; and a provably near-entropy *binning* step with tANS coding. It targets ratio over speed, for columnar and long-term storage.

## Key claims and numbers
- 29–94% higher compression ratio than the next best codec on six real datasets (Air Quality, Housing, Payments, r/place, Taxi, Twitter), even when competitors get 50% more compression time (Table 4).
- Competitors: Blosc2 Shuffle+Zstd, Parquet Delta/Dict+Zstd, SPDP, TurboPFor+Zstd, Vortex, Zstd.
- Decompression "consistently surpass[es] 1GiB/s per thread".
- In the closest case, Pco level 2 was 37% faster than Parquet Delta+Zstd L1 at equal ratio.
- Mathematical convergence bound for SIID (smooth, independent, identically distributed) data.
- Used by Zarr and CnosDB "to store petabytes".
- Batches of 256 numbers. Chunks should hold > 10k numbers (README).

## Caveats
- The authors are Pco's developers, so these are vendor-style benchmarks. The datasets are columnar/analytic, not specifically sensor data. An independent study ([[matt-2025-ts-compression-study]]) did confirm Pco as the best-ratio method on time series.

## Pages updated
[[pcodec]] · [[integer-encodings]] · [[compression-landscape]]

## References
- https://arxiv.org/abs/2502.06112
- https://github.com/pcodec/pcodec
