---
title: "Liakos, Papakonstantinopoulou & Kotidis (2022): Chimp — Efficient Lossless Floating Point Compression for Time Series Databases"
type: source
tags: [compression, floating-point, xor, streaming, paper]
sources: [https://vldb.org/pvldb/vol15/p3058-liakos.pdf]
updated: 2026-12-28
---

# Liakos et al. 2022: Chimp (PVLDB 15(11): 3058–3070)

**TL;DR.** The authors analyse XOR statistics of real float series: few trailing zeros, leading zeros mostly ≤ 24, frequent exact repeats. From this they redesign Gorilla's control codes (Chimp) and add a 128-value reference window with a hash index (Chimp128). Chimp128 uses "on average around 50% of the space required by state-of-the-art streaming approaches". It approaches zstd's ratio while being as fast as Gorilla. This is the standard post-Gorilla baseline that every later paper compares against.

## Key claims and numbers
- Gorilla stores an average of 6.49 explicit zero bits per value in its "reuse window" case. 3-bit leading-zero buckets {0, 8, 12, 16, 18, 20, 22, 24} save 0.95 bits/value.
- Table 3 (bits/value, 14 time series): Chimp128 26.44, Chimp 43.57, Gorilla 47.79, FPC 47.38, Zstd 24.57, Snappy 31.09, LZ4 32.23, Brotli 22.29, Xz 20.03.
- Table 4 (µs per 1,000-value block, comp/decomp): Chimp 31.2/30.7, Chimp128 35.8/28.5, Gorilla 39.3/31.8, Zstd 163.3/56.6.
- Better-ratio general-purpose codecs are 4.5–47.9× slower to compress than Chimp128.
- Testing all 128 previous values would take 125.8 µs/block for only 47% vs 45% improvement, so the hash-index shortcut matters.
- 32-bit (Table 5): Chimp64 17.04, Chimp 19.60, Gorilla 22.53, VictoriaMetrics 23.36 bits/value.
- Lossy (Table 6): PMC-MR and Swing need ε such as ±4 °C to match Chimp128.
- Datasets: 14 time series (City-temp, Stocks UK/USA/DE, IR-bio-temp, Wind-dir, PM10-dust, Dew-point-temp, Air-pressure, Basel wind/temp, Bitcoin, Bird-migration, Air-sensor) plus 5 non-TS (Food-prices, POI-lat/lon, Blockchain-tr, SSD-bench). These became the de-facto benchmark suite reused by Elf, ALP and DeXOR.

## Caveats
- Java implementation on an older i7 with 1,000-value blocks. Zstd on 8 KB blocks is handicapped relative to MB-scale use.
- Later independent tests (DeXOR) found plain Chimp no better than Gorilla on a broader set (see [[chimp-compression]]).

## Pages updated
[[chimp-compression]] · [[gorilla-xor-compression]] · [[lossy-compression]] · [[general-purpose-compressors]] · [[compression-landscape]]

## References
- https://vldb.org/pvldb/vol15/p3058-liakos.pdf ; DOI 10.14778/3551793.3551852
- Code: https://github.com/panagiotisl/chimp
