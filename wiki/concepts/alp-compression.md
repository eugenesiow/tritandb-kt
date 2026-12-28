---
title: ALP and ALP-RD (Adaptive Lossless floating-Point compression)
type: concept
tags: [compression, floating-point, simd, vectorized, alp, duckdb, parquet]
sources: [afroozeh-2024-alp, afroozeh-2023-fastlanes, hishida-2025-beyond-compression, lv-2026-dexor, https://ir.cwi.nl/pub/33334/33334.pdf]
updated: 2026-12-28
---

# ALP / ALP-RD

**TL;DR.** ALP (Afroozeh, Kuffó & Boncz, SIGMOD 2024, Best Artifact) losslessly turns doubles that *originated as decimals* into integers: `d = round(v × 10^e × 10^−f)`. It checks that decoding reproduces the exact IEEE bits, and stores failures as exceptions. It then applies **FOR + bit-packing** (FastLanes FFOR) per 1024-value vector. For "real" doubles (high precision, e.g. GPS from computation), **ALP-RD** splits each double at a bit position p ≥ 48. It dictionary-encodes the low-variance front bits and bit-packs the rest. On 30 datasets ALP averages **21.7 bits/value**, against Chimp128 28.7, Gorilla 42.2 and Zstd 20.6. It is **9–66× faster** to compress and **7–215× faster** to decompress than every competitor (2.6 values per CPU cycle decode). DuckDB uses it by default (since v0.10), and Parquet added it as encoding #10 in early 2026. **For a lightweight TSDB, ALP is the recommended float codec for sealed blocks.** The scalar code auto-vectorises, so it runs on ARM NEON (Raspberry Pi) and x86 without intrinsics.

## Algorithm
**Encode (per row-group → per vector of 1024):**
1. **Two-level sampling.** Per row-group (w vectors), sample m values from n vectors and search all (e, f) combinations with 0 ≤ f ≤ e ≤ 21 (253 in total). Keep the best k combinations (k = 5). Per vector, sample s values and pick among those k, with early exit. The first level is amortised over the whole row-group, and the second is skipped when k′ = 1. The second-level sampling costs ≈6% of compression time. Brute force over all combinations improves ratio by < 1% (Sec. 4.3).
2. **Encode:** `d = fast_round(v × 10^e × 10^−f)`. Decode check: `d × 10^f × 10^−e == v`? Failures become **exceptions**, stored as 64-bit value + 16-bit position. A placeholder is written in-line so the main loop stays branch-free.
3. **FFOR:** subtract the vector minimum and bit-pack to the max width, using FastLanes' fused FOR+bit-pack kernel (see [[fastlanes]]).
4. Vector header: e, f, bit-width, FOR base, exception count.

**Decode:** unpack + add base + multiply (`d × 10^f × 10^−e`), fused in one kernel; then patch exceptions. There are no data-dependent branches, which is why it reaches >2 values/cycle.

**ALP-RD (real doubles):** chosen per row-group when sampling predicts many exceptions or integers > 2⁴⁸. Find the smallest cut p ≥ 48 at which the top 64−p bits have low variance. The left part goes to a **skewed dictionary**: ≤ 8 entries (3 bits) plus exceptions. The right part is bit-packed at p bits. Only 2 of 30 datasets needed it (POI-lat/lon: 55.5 / 56.4 bits, still better than all XOR schemes). 28 of 30 datasets "originate as decimals" (Sec. 3.4).

## Reported numbers ([[afroozeh-2024-alp]], Tables 4–5; Ice Lake; Zstd level 3 on ~1 MB row-groups)
| Method | TS avg bits/val | All avg bits/val | Comp tuples/cycle | Decomp tuples/cycle |
|---|---|---|---|---|
| Gorilla | 48.1 | 42.2 | 0.052 | 0.047 |
| Chimp | 42.6 | 37.7 | 0.042 | 0.039 |
| Chimp128 | 24.5 | 28.7 | 0.040 | 0.040 |
| Patas | 30.9 | 35.5 | 0.060 | 0.157 |
| PDE (PseudoDecimals) | 30.0 | 31.4 | 0.002 | 0.387 |
| Elf | 18.2 | 23.1 | 0.010 | 0.012 |
| **ALP** | **16.4** | **21.7** | **0.487** | **2.609** |
| ALP + Dict/RLE cascade | 13.2 | 18.8 | — | — |
| Zstd | 17.2 | 20.6 | 0.035 | 0.101 |

The paper's prose states ALP is ≈49%, 39%, 43% and 24% better than Gorilla, Patas, Chimp and Chimp128, and ≈31% better than PDE. Elf (23.1) is "ALP's most fierce competitor" on ratio, but it is 47× slower to compress and 215× slower to decompress.

- **ALP + cascade beats Zstd** (18.8 vs 20.6 bits) when Dictionary or RLE is applied first on duplicate-heavy columns.
- ALP wins on 27 of 30 datasets vs Chimp128. It **loses** where XOR benefits from many exact repeats and precision varies (CMS/1, Medicare/1, NYC/29). The fix is DICT → ALP.
- End-to-end in DuckDB scans, ALP SCAN/SUM was faster than uncompressed in the paper's experiments.
- Auto-vectorised scalar code ≈ explicit SIMD on Graviton2/3, Ice Lake, M1 and Zen3 (Fig. 4).
- 32-bit floats: ALP-RD32 was best on ML-model weights (Table 7).

## Production and third-party evidence
| Where | Result |
|---|---|
| DuckDB 0.10 (Feb 2024) | Replaced Chimp/Patas. ALP 184 MB vs Patas 275 MB vs raw 489 MB; query 0.020 s vs 0.080 s (raw 0.012 s) ([blog](https://duckdb.org/2024/02/13/announcing-duckdb-0100.html)) |
| Parquet | `ALP = 10` for FLOAT/DOUBLE, "Preview" and opt-in ([spec](https://parquet.apache.org/docs/file-format/data-pages/encodings/)); commit "GH-533: Add ALP Encoding", Jan 2026 ([commit list](https://mail-archive.com/commits@parquet.apache.org/msg04050.html)) |
| Beyond Compression (VLDB 2025, Rust) | "ALP is the best choice when SIMD instructions are enabled". Highest comp/decomp throughput; ratio rank behind Gzip and Zstd ([[hishida-2025-beyond-compression]]) |
| Parquet dev list (Oct 2025) | ALP ratio "comparable to ZSTD at level 1"; real doubles remain hard ([thread](https://mail-archive.com/dev@parquet.apache.org/msg26861.html)) |
| DeXOR (VLDB 2026, Java) | ALP 52.97 bits/value geomean, 2.07 MB/s comp ([[lv-2026-dexor]], Table 4) |

> **Conflict:** DeXOR's Java benchmark puts ALP at 52.97 bits/value and 2.07 MB/s, far worse than the paper's 21.7 bits and >1 value/cycle. DeXOR's datasets include more high-precision series, and it ran a Java re-implementation with N = 1024 buffers. ALP's speed depends on the auto-vectorised C++ kernel. **Lesson:** ALP is only fast with a vectorising compiler (C++/Rust/Zig, or the JVM Vector API). A naive JVM port loses most of the advantage. Its ratio depends on decimal-origin data.

> **Conflict:** the paper shows ALP scans faster than uncompressed. DuckDB's own release table shows a query on ALP at 0.020 s vs 0.012 s uncompressed. The micro-benchmark and the end-to-end system differ.

## Relevance to a lightweight TSDB
- **Adopt** for sealed/immutable blocks of float columns. It is block-oriented (1024-value vectors), which aligns with TritanDB's 64 KB blocks: one 64 KB block ≈ 8 k doubles raw ≈ 8 vectors. Decode is trivially random-access per vector, which suits [[query-on-compressed-data]] and [[zone-maps]].
- **Not streaming:** you need a buffered vector of 1024 values. Use Gorilla or Chimp for the in-memory head chunk and WAL, then transcode to ALP at flush (see [[head-block-and-wal]]).
- Implementation: about 1–2 k lines in C++. Reference code at https://github.com/cwida/ALP, and a Rust crate exists (`alp` on crates.io). In Kotlin/JVM, use `jdk.incubator.vector` or accept a 5–10× slower scalar decode.
- Pi note: NEON is 128-bit. The ALP paper measured Graviton2 (Neoverse N1, 128-bit NEON) and auto-vectorised code was near SIMD speed. Expect similar results on Cortex-A76 (Pi 5). This is not measured in this wiki yet.

## See also
[[fastlanes]] · [[integer-encodings]] · [[chimp-compression]] · [[elf-compression]] · [[buff-compression]] · [[byte-stream-split]] · [[compression-landscape]] · [[duckdb]] · [[parquet]]

## References
- [[afroozeh-2024-alp]]: https://ir.cwi.nl/pub/33334/33334.pdf ; DOI https://doi.org/10.1145/3626717 ; code https://github.com/cwida/ALP
- DuckDB 0.10 release: https://duckdb.org/2024/02/13/announcing-duckdb-0100.html
- Parquet encodings: https://parquet.apache.org/docs/file-format/data-pages/encodings/
