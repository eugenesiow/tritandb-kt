---
title: "Chen et al. (2024): FCBench — Cross-Domain Benchmarking of Lossless Compression for Floating-Point Data"
type: source
tags: [compression, floating-point, benchmark, survey, paper]
sources: [https://arxiv.org/abs/2312.10301]
updated: 2026-12-28
---

# Chen et al. 2024: FCBench (PVLDB 17(6): 1418–1431)

**TL;DR.** This benchmark covers 8 CPU and 5 GPU lossless float compressors from both the database and HPC communities: Gorilla, Chimp128, BUFF, fpzip, pFPC, SPDP, ndzip, MPC, GFC, bitshuffle+LZ4/zstd, nvCOMP LZ4/bitcomp. It uses 33 datasets across HPC, time series, observation and database domains, with roofline profiling. Its main message: **float data is hard to compress**, and there is no single winner.

## Key claims and numbers
- Median compression ratio 1.16 across all measurements, with outliers from 2.0 to 22.8. Median 1.225 for single and 1.202 for double precision. By domain: OBS 1.292, HPC 1.206, TS 1.223, DB 1.080.
- "Dictionary-based" (bitshuffle+zstd, bitshuffle+LZ4, Chimp128) beats delta- and Lorenzo-based on ratio. **bitshuffle::zstd ranks top on ratio**, though not statistically separable from the next group.
- Chimp128 outperforms Gorilla thanks to the window. Chimp128 decompression throughput is ≈ 4× its compression throughput.
- Median throughput: GPU 73.71 GB/s vs CPU 0.21 GB/s (≈ 350×). Among serial CPU methods, BUFF is notably fast (Rust).
- Recommends single precision when the domain allows it.

## Caveats
- ALP, Elf and Pco are not included (they postdate it or were omitted). Gorilla and Chimp were run through InfluxDB's Go implementation.

## Pages updated
[[byte-stream-split]] · [[general-purpose-compressors]] · [[chimp-compression]] · [[buff-compression]] · [[compression-landscape]]

## References
- https://arxiv.org/abs/2312.10301 ; DOI 10.14778/3648160.3648180
