---
title: Chimp and Chimp128 (XOR float compression after Gorilla), plus Patas and TSXor
type: concept
tags: [compression, floating-point, xor, streaming, chimp, patas, tsxor]
sources: [liakos-2022-chimp, afroozeh-2024-alp, lv-2026-dexor, chen-2024-fcbench, https://vldb.org/pvldb/vol15/p3058-liakos.pdf]
updated: 2026-12-28
---

# Chimp / Chimp128

**TL;DR.** Chimp (Liakos, Papakonstantinopoulou & Kotidis, PVLDB 15(11) 2022) is a drop-in replacement for [[gorilla-xor-compression]]. It keeps the "XOR with the previous value" idea but redesigns the control bits for how real float XORs look: few trailing zeros, at most about 24 leading zeros. **Chimp128** also XORs against the best of the previous 128 values, chosen with a 14-bit hash of the low bits. On the authors' 14 time series, Chimp gets 43.6 bits/value and Chimp128 26.4, against Gorilla's 47.8. Both are as fast as Gorilla or faster. For a lightweight TSDB, Chimp is the cheapest upgrade from Gorilla: same streaming model, same code shape, about 1 day of work. But [[alp-compression]] now beats it on both ratio and speed for block-oriented storage.

## Algorithm (Chimp, 64-bit)
XOR `x = v ⊕ prev`. Four 2-bit flags ([[liakos-2022-chimp]], Fig. 6):

| Flag | Case | Payload |
|---|---|---|
| `00` | x == 0 (identical value) | none |
| `01` | trailing zeros > 6 | 3-bit leading-zero code + 6-bit centre length + centre bits |
| `10` | trailing ≤ 6, leading == previous leading | the 64 − lead bits |
| `11` | trailing ≤ 6, new leading | 3-bit leading code + 64 − lead bits |

- The leading-zero count is rounded down to one of **{0, 8, 12, 16, 18, 20, 22, 24}**, so it fits 3 bits instead of Gorilla's 5. This saves 0.95 bits/value on average, against 0.51 for a 4-bit/2-bit-granularity scheme.
- The rationale: in the authors' data, the share of XORs with more than 6 trailing zeros is small, so Gorilla's "reuse previous window" case rarely pays off. Gorilla spends an average of 6.49 bits storing zeros explicitly (Table 1).

**Chimp128.** Keep a ring buffer of the last 128 values and an index array of size 2¹⁴, keyed by the value's low 14 bits. Look up the most recent value with identical low bits. If it is within 128 positions and yields more trailing zeros, XOR with it and write a 7-bit index. Duplicates within the window then cost about 9 bits ([[li-2023-elf]], Sec. 8.2). The memory cost is about **33 KB of state per series** ([[li-2023-elf]]), which matters with thousands of active series on a Raspberry Pi.

## Reported numbers ([[liakos-2022-chimp]], Tables 3–5; 1,000-value blocks, Java, i7 3.4 GHz)
| Method | TS bits/value | Non-TS bits/value | Compress µs/block | Decompress µs/block |
|---|---|---|---|---|
| Gorilla | 47.79 | 54.61 | 39.3 | 31.8 |
| FPC | 47.38 | 53.16 | 56.1 | 38.0 |
| **Chimp** | 43.57 | 48.36 | **31.2** | 30.7 |
| **Chimp128** | **26.44** | 39.40 | 35.8 | **28.5** |
| Zstd (default) | 24.57 | 33.97 | 163.3 | 56.6 |
| Snappy | 31.09 | 42.23 | 89.6 | 34.2 |
| LZ4 | 32.23 | 41.19 | 1,199 | 25.3 |
| Xz | 20.03 | 30.54 | 1,680 | 298.7 |

- General-purpose codecs that beat Chimp128 on ratio are **4.5–47.9× slower** to compress.
- 32-bit floats: Chimp 19.6 and Chimp64 17.0 bits/value, against Gorilla 22.5 and VictoriaMetrics 23.4 (Table 5).
- Lossy comparison: matching Chimp128's ratio needs error bounds such as ±4 °C on City-temp or ±31.94 on Bitcoin price with PMC-MR or Swing (Table 6). Their point is that lossless XOR is often "good enough" (see [[lossy-compression]]).

## Independent re-measurements
| Source | Gorilla | Chimp | Chimp128 | Note |
|---|---|---|---|---|
| ALP paper ([[afroozeh-2024-alp]], Table 4, all 30 datasets) | 42.2 | 37.7 | 28.7 | bits/value; ALP gets 21.7 |
| ALP paper, speed (Table 5, tuples/cycle, comp / decomp) | 0.052 / 0.047 | 0.042 / 0.039 | 0.040 / 0.040 | ALP: 0.487 / 2.609 |
| DeXOR ([[lv-2026-dexor]], 22 datasets, geomean) | 49.09 | 51.18 | 31.37 | Chimp *worse* than Gorilla here |
| FCBench ([[chen-2024-fcbench]]) | — | — | ranks above Gorilla | decompression ≈ 4× compression throughput |

> **Conflict:** the Chimp paper reports Chimp beating Gorilla on every dataset. DeXOR's geomean over 22 datasets has Chimp slightly *worse* (51.18 vs 49.09 bits). The likely causes are different datasets (more high-precision data) and implementations. Treat Chimp's gain over Gorilla as data-dependent. Chimp128's gain is robust across all three studies.

## Variants
- **Patas** (DuckDB, 2022): a Chimp128 variant that stores byte-aligned rather than bit-aligned non-zero sequences. It trades ratio for faster decompression. ALP measures it at 35.5 bits/value (Chimp128: 28.7) with 0.157 tuples/cycle decompression, 4× Chimp128 ([[afroozeh-2024-alp]]). DuckDB replaced both Chimp and Patas with ALP in v0.10 (Feb 2024), reporting ALP "x2-4 times faster" than Patas at decompression ([DuckDB 0.10](https://duckdb.org/2024/02/13/announcing-duckdb-0100.html)).
- **TSXor** (Bruno et al., SPIRE 2021): uses a window of up to 127 previous values as a cache, with byte-oriented output. It reports up to 3× better compression and up to 2× faster decompression than Gorilla/FPC on 7 datasets, and trades encode speed for this ([GitHub](https://github.com/andybbruno/TSXor), [slides](https://jermp.github.io/assets/pdf/slides/SPIRE2021.pdf)).
- **Apache IoTDB** ships `CHIMP` as a column encoding ([[apache-iotdb]]; [docs](https://iotdb.apache.org/UserGuide/latest/Technical-Insider/Encoding-and-Compression.html)).
- **Kangaroo** (SIGMOD 2026) generalises reference selection from a historical window with pruning ([DOI](https://doi.org/10.1145/3802076)). Not yet read in full.

## Relevance to a lightweight TSDB
- **Adopt Chimp (not Chimp128) for the streaming head/WAL path** if you want something better than Gorilla with no extra memory. It is a ≈30-line change to a Gorilla encoder.
- **Avoid Chimp128 at the edge** with many series: 33 KB per open series × 10k series = 330 MB. It is fine in the cloud, or with a capped number of hot series.
- For sealed blocks, prefer [[alp-compression]]: ≈25% smaller than Chimp128 and ≈60× faster to decode on SIMD hardware.

## See also
[[gorilla-xor-compression]] · [[elf-compression]] · [[alp-compression]] · [[camel-and-decimal-xor]] · [[compression-landscape]] · [[block-size-tradeoffs]]

## References
- [[liakos-2022-chimp]]: https://vldb.org/pvldb/vol15/p3058-liakos.pdf
- [[afroozeh-2024-alp]]: https://ir.cwi.nl/pub/33334/33334.pdf
- [[li-2023-elf]] (Chimp128 memory, 9-bit duplicates): https://arxiv.org/abs/2306.16053
- [[lv-2026-dexor]]: https://www.vldb.org/pvldb/vol19/p849-li.pdf
- DuckDB lightweight compression (Chimp/Patas): https://duckdb.org/2022/10/28/lightweight-compression.html
