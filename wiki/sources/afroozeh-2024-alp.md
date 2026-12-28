---
title: "Afroozeh, Kuffó & Boncz (2024): ALP — Adaptive Lossless floating-Point Compression"
type: source
tags: [compression, floating-point, simd, vectorized, paper, duckdb]
sources: [https://ir.cwi.nl/pub/33334/33334.pdf]
updated: 2026-12-28
---

# Afroozeh et al. 2024: ALP (SIGMOD 2024; PACMMOD 1(4), DOI 10.1145/3626717)

**TL;DR.** The authors studied the datasets used by Gorilla, Chimp, PDE, Patas and Elf. 28 of 30 "originate as decimals". They built ALP: per 1024-value vector, find a decimal exponent/factor pair (via two-level sampling), convert to integers exactly, handle failures as exceptions, then FOR + bit-pack with FastLanes. For genuine high-precision doubles there is ALP-RD: front bits go to a skewed dictionary, back bits are bit-packed. It is **1–2 orders of magnitude faster** than all competitors, with the best ratio of any float encoding (only Zstd is close). It won SIGMOD's Best Artifact award. DuckDB's default float codec since v0.10.

## Key claims and numbers
- Table 4, bits/value averaged over 30 datasets: **ALP 21.7**, Elf 23.1, Chimp128 28.7, PDE 31.4, Patas 35.5, Chimp 37.7, Gorilla 42.2, **Zstd 20.6**. ALP with a Dictionary/RLE cascade: 18.8. Time series only: ALP 16.4, Zstd 17.2, Elf 18.2, Chimp128 24.5.
- Table 5, tuples per cycle (Ice Lake), comp/decomp: **ALP 0.487 / 2.609**; Gorilla 0.052/0.047; Chimp128 0.040/0.040; Patas 0.060/0.157; PDE 0.002/0.387; Elf 0.010/0.012; Zstd 0.035/0.101.
- ALP beats Chimp128 and PDE on 27/30 datasets. ALP-RD is used on 2/30 (POI-lat/lon).
- Kernel fusion (FFOR) gives ≈ 40% faster decompression. Second-level sampling costs ≈ 6% of compression time.
- Auto-vectorised scalar code ≈ SIMD intrinsics on Ice Lake, Zen3, M1, Graviton2 and Graviton3.
- In end-to-end DuckDB, SCAN/SUM on ALP was faster than on uncompressed data.
- Zstd's block granularity hurts: with 256 KB blocks you decompress 32 × 8 KB vectors to read one.

## Caveats
- The authors are the FastLanes/DuckDB-adjacent CWI group. The datasets come from prior papers plus Public BI.
- The ratio advantage depends on decimal-origin data. Independent Java tests (DeXOR) got much worse ALP numbers (see [[alp-compression]]).

## Pages updated
[[alp-compression]] · [[fastlanes]] · [[chimp-compression]] · [[elf-compression]] · [[general-purpose-compressors]] · [[compression-landscape]]

## References
- Paper: https://ir.cwi.nl/pub/33334/33334.pdf
- Code: https://github.com/cwida/ALP
- DuckDB 0.10 announcement: https://duckdb.org/2024/02/13/announcing-duckdb-0100.html
