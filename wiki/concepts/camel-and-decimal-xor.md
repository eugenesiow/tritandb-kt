---
title: Decimal-space float compression (Camel, DeXOR, Kangaroo) — the 2024–2026 frontier
type: concept
tags: [compression, floating-point, streaming, decimal, camel, dexor, kangaroo]
sources: [lv-2026-dexor, https://doi.org/10.1145/3698802, https://www.vldb.org/pvldb/vol19/p849-li.pdf]
updated: 2026-12-28
---

# Decimal-space streaming float compression

**TL;DR.** After Elf, research moved from "XOR the IEEE bits" to "**work in decimal space**". **Camel** (Yao et al., PACMMOD/SIGMOD 2024) splits a double into its integer part and decimal fraction, then encodes each separately. **DeXOR** (Lv et al., PVLDB 19(5) 2026) defines a *decimal XOR*: the longest common decimal prefix with the previous value, plus a scaled suffix. It adds error-tolerant rounding and an exception handler for high-precision values. **Kangaroo** (SIGMOD 2026) picks the XOR reference dynamically from a window. In DeXOR's 22-dataset streaming benchmark, DeXOR averages **17.8 bits/value**, against Elf+ 27.3, Chimp 51.2 and Gorilla 49.1. It also decompresses about 30% faster than Gorilla, but these are research codecs with Java reference implementations. For a lightweight TSDB, they matter only if **strictly streaming** per-value lossless coding is required. Otherwise vectorised [[alp-compression]] covers the same "doubles are decimals" insight more cheaply.

## Methods
| Method | Venue | Core idea | Limitation |
|---|---|---|---|
| **Camel** | PACMMOD 2(6), 2024 ([DOI](https://doi.org/10.1145/3698802)) | Separate integer and fractional parts. Encode integer deltas, and the fraction via decimal-aware XOR on a small number of bits | "works losslessly only in low-dp datasets" (dp ≤ 7 significant digits) ([[lv-2026-dexor]]); slow compression |
| **DeXOR** | PVLDB 19(5), 2026 | Decimal-space LCP + scaled suffix (64.5487 → 64.56: LCP "64.5", suffix 0.06 → 6). Scaled truncation with error-tolerant rounding, and an exponent-subtraction exception handler | Java; per-value branchy decode |
| **Kangaroo** | SIGMOD 2026 ([DOI](https://doi.org/10.1145/3802076)) | Dynamic reference selection from a history window, pruning, bit-flip erasure | not read in full here |

## Numbers ([[lv-2026-dexor]], Table 2; Java; 22 datasets; ACB = average compressed bits/value; geomean)
| Method | ACB, all 22 | ACB, low-dp | Comp MB/s | Decomp MB/s |
|---|---|---|---|---|
| Gorilla | 49.09 | 46.82 | 13.94 | 41.39 |
| Chimp | 51.18 | 48.31 | 15.69 | 44.41 |
| Elf | 29.72 | 23.18 | 10.93 | 31.86 |
| Elf+ | 27.31 | 20.57 | 15.14 | 25.90 |
| Camel | n/a (lossy on high-dp) | 14.86 | 4.23 (low-dp) | 48.28 (low-dp) |
| **DeXOR** | **17.82** | **12.70** | 14.94 | **53.12** |

With buffers (Table 4): Chimp128 31.37, SElf* 19.55, ALP 52.97 (see the conflict note on [[alp-compression]]), **Elf\* 17.55**, DeXOR 17.82. DeXOR has the fastest decompression (53.1 MB/s).

Also notable: the absolute speeds here (tens of MB/s in Java) are **10–100× lower** than C++ vectorised codecs. ALP decodes ≈ 2.6 values/cycle, i.e. ≈ 7–8 billion values/s at 3 GHz on L1-resident data ([[afroozeh-2024-alp]]). Treat cross-paper speed comparisons with care.

## Takeaways
- The **"floats are really decimals"** observation drives every recent winner: ALP, Elf, Camel, DeXOR, BUFF, PDE, VictoriaMetrics, Pco FloatMult.
- **Streaming vs batch** is the real axis. Streaming methods (Gorilla → Chimp → Elf → DeXOR) keep O(1) state and per-value latency. Batch methods (ALP, Elf*, Pco) see 1k–100k values and win on ratio and speed.
- **High-precision "real" doubles** (computed GPS, ML weights, scientific outputs) remain hard for everyone. They cost 52–58 bits/value on POI/PA/PO even for DeXOR.

## Relevance to a lightweight TSDB
- **Watch, don't adopt yet.** Reference implementations are research Java code, and the formats are not standardised. If streaming per-sample encoding (e.g. an MCU uplink) needs a better ratio than Chimp, SElf*/DeXOR are the candidates.
- For sealed blocks, ALP gives equal or better ratio on decimal data, at SIMD speed, with industry adoption (DuckDB, Parquet).

## See also
[[elf-compression]] · [[chimp-compression]] · [[alp-compression]] · [[gorilla-xor-compression]] · [[compression-landscape]]

## References
- [[lv-2026-dexor]]: https://www.vldb.org/pvldb/vol19/p849-li.pdf (arXiv 2601.00695); code https://github.com/SuDIS-ZJU/DeXOR
- Camel: https://doi.org/10.1145/3698802
- Kangaroo: https://doi.org/10.1145/3802076
