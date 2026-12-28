---
title: Elf, Elf+, Elf*, SElf* and Serf (erasing-based float compression)
type: concept
tags: [compression, floating-point, xor, streaming, elf, error-bounded]
sources: [li-2023-elf, afroozeh-2024-alp, lv-2026-dexor, hishida-2025-beyond-compression, https://arxiv.org/abs/2306.16053, https://arxiv.org/abs/2308.11915]
updated: 2026-12-28
---

# Elf family

**TL;DR.** Elf (Li et al., PVLDB 16(7) 2023) observes that most sensor doubles come from short decimals (e.g. `23.4`). Their IEEE-754 tail bits beyond the decimal precision are "noise" that can be **erased** (zeroed) and recomputed exactly on decode, provided you store the decimal significand count β. Erasing makes XORs with the previous value full of trailing zeros. Elf is streaming and needs O(1) memory, and it has the **best ratio of the pure XOR family**: about 37% of the original size on time series, against Chimp128 at 42% and Gorilla at 76%. It is roughly **2–3× slower** than Gorilla, and far slower than [[alp-compression]], which matches its ratio on decimal data. For a lightweight TSDB, Elf is worth it only where you need *streaming, one-value-at-a-time* lossless coding with the best possible ratio, such as an edge-to-cloud link limited to tens of Mbit/s.

## How it works
1. For value v with decimal significand count β (e.g. 3.14 → β = 3), compute how many mantissa bits can be zeroed so that v′ still rounds back to v at precision β. Keep v′ (v′ ≤ v, |v − v′| < 10^−α, where α is the number of decimal places).
2. If erasing saves bits, emit flag `1` plus β* (4 bits), then XOR-encode v′ against the previous v′. Otherwise emit `0` and XOR-encode v.
3. The XOR encoder is a modified Chimp with better leading-zero coding.
4. Decode: XOR-decode v′, then restore v by rounding v′ up at precision β (Theorem in [[li-2023-elf]]).

**Elf+** (journal/arXiv version) encodes β* *relative to the previous value's* β, since most series have constant precision, and replaces log computations with numeric checks. **Elf\*** (batch) and **SElf\*** (streaming) ([arXiv 2308.11915](https://arxiv.org/abs/2308.11915)) use dynamic programming to choose globally optimal approximation rules for leading zeros, centre bits and the sharing condition. SElf* reports a 9.2% ratio gain over the best streaming competitor, and 55.0% / 26.4% over Gorilla / Chimp128.

## Reported numbers ([[li-2023-elf]], Table 3; 1,000-value blocks, Java; ratio = compressed/original, lower is better)
| Method | TS ratio | Non-TS ratio | TS comp µs | TS decomp µs |
|---|---|---|---|---|
| Gorilla | 0.76 | 0.88 | 18 | 18 |
| Chimp | 0.70 | 0.79 | 23 | 26 |
| Chimp128 | 0.42 | 0.63 | 32 | 20 |
| FPC | 0.75 | 0.84 | 35 | 28 |
| **Elf** | 0.37 | 0.55 | 60 | 44 |
| **Elf+** | **0.33** | **0.52** | 48 | 33 |
| Zstd | 0.40 | 0.57 | 217 | 57 |
| Xz | 0.33 | 0.51 | 1,235 | 272 |

- Elf beats LZ4, Zstd and Snappy on ratio by 30.2%, 7.5% and 27.5% on time series.
- Elf+ uses 79.5% of Elf's compression time and 80.2% of its decompression time.
- Elf fails on high-precision data (β ≥ 15): POI-lat/lon ratio 0.96–1.07, i.e. **expansion**.
- The authors' break-even model says Elf beats Chimp128 end-to-end only when the link is < 6.17×10⁷ bit/s (Elf+ < 1.96×10⁸ bit/s).

## Independent re-measurements (these disagree with the Elf paper)
| Study | Elf result |
|---|---|
| ALP paper ([[afroozeh-2024-alp]]) | 23.1 bits/value average over 30 datasets (ALP 21.7, Zstd 20.6); 18.2 on time series (ALP 16.4). Comp 0.010 / decomp 0.012 tuples/cycle: **ALP is 47× / 215× faster**. "Elf is inferior to Zstd on all performance metrics." |
| Beyond Compression ([[hishida-2025-beyond-compression]], Rust) | Ratio rank: Gzip > Zstd > ALP > Elf. XOR family has "relatively low throughput, including Elf". |
| DeXOR ([[lv-2026-dexor]], Java, 22 datasets, geomean) | Elf 29.72, Elf+ 27.31 bits/value; Elf* 17.55 (best of the buffered methods); DeXOR 17.82 |

> **Conflict:** Elf's paper reports Elf beating Zstd on ratio (0.37 vs 0.40). The ALP paper finds Elf (23.1 bits) worse than Zstd (20.6 bits) on its 30 datasets, though slightly worse on time series only (18.2 vs 17.2). Dataset choice and Zstd block size explain much of this: ALP runs Zstd on about 1 MB row-groups, while Elf runs it on 1,000-value (8 KB) blocks, where Zstd is handicapped.

## Serf (SIGMOD 2025): the error-bounded sibling
Same group. Serf-Qt quantises to an error bound ε, then applies Elias-gamma coding. Serf-XOR is a lossy XOR variant, streaming, aimed at IoT ([DOI 10.1145/3725353](https://doi.org/10.1145/3725353)). A 2026 third-party benchmark reports Serf-Qt's reconstruction error at about 0.58ε ([VIREL, arXiv 2607.22433](https://arxiv.org/abs/2607.22433)). Not read in full. See [[lossy-compression]].

## Relevance to a lightweight TSDB
- **Avoid as the default.** Elf's decode is per-value and branchy, and it needs β detection (log10, or iterative checks) per value. On a Raspberry Pi, without wide SIMD and with a weak FPU, this costs relatively more.
- **Adapt the idea.** "Most doubles are short decimals" is the key insight shared with ALP, [[buff-compression]], Camel and VictoriaMetrics. ALP exploits it per 1024-value vector at SIMD speed. Elf exploits it per value at streaming latency.
- **Consider SElf\*** only if the product requirement is per-sample, streaming, lossless and bandwidth-bound transmission from device to cloud (see [[edge-cloud-sync]]).

## See also
[[chimp-compression]] · [[alp-compression]] · [[camel-and-decimal-xor]] · [[gorilla-xor-compression]] · [[lossy-compression]] · [[compression-landscape]]

## References
- [[li-2023-elf]]: PVLDB 16(7) https://www.vldb.org/pvldb/vol16/p1763-li.pdf; extended (Elf+) https://arxiv.org/abs/2306.16053
- Elf*/SElf*: https://arxiv.org/abs/2308.11915
- Serf: https://doi.org/10.1145/3725353
- Code: https://github.com/Spatio-Temporal-Lab/elf
