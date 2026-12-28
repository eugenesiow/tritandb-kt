---
title: Time-series compression landscape 2015–2026, and the recommended codec stack for a lightweight TSDB
type: synthesis
tags: [compression, synthesis, design-decision, floating-point, timestamps, integers, strings, blueprint]
sources: [siow-2018-tritandb, pelkonen-2015-gorilla, liakos-2022-chimp, li-2023-elf, afroozeh-2024-alp, afroozeh-2023-fastlanes, loncaric-2025-pcodec, blalock-2018-sprintz, liu-2021-buff, kitsios-2023-sim-piece, chen-2024-fcbench, hishida-2025-beyond-compression, matt-2025-ts-compression-study, lv-2026-dexor, lemire-2015-simd-integer]
updated: 2026-12-28
---

# Compression landscape and recommended codec stack

**TL;DR.** Since TritanDB (2018) chose Gorilla XOR for speed, research has made three moves. (1) **Better XOR** (Chimp128, Elf, DeXOR) roughly halves Gorilla's bits, but stays serial and per-value. (2) **"Doubles are really decimals"** (ALP, BUFF, Elf, Camel, VictoriaMetrics, Pco) turns floats into small integers. (3) **Vectorised layouts** (FastLanes) make integer decoding nearly free. The combination, **ALP for floats and FOR/delta + FastLanes bit-packing for integers and timestamps**, gives about **16 bits/value on decimal-origin time-series doubles** (Gorilla: 48) with **10–60× faster decode** than any XOR codec. DuckDB and Parquet have adopted it. Recommendation: keep a **streaming Gorilla/Chimp + delta-of-delta head chunk** (cheap, O(1) state, Pi-friendly). At block seal, **transcode to ALP / FFOR / dictionary**. Use an optional **zstd** (or Pco) pass for cold tiers, kept only if it saves ≥ 10%. Stay lossless by default.

## 1. Comparison table

Ratios are *reported* numbers, mostly bits/value on 64-bit doubles (raw = 64). Speeds come from different papers and languages and are only comparable within a row group. "Impl." is our rough estimate of implementation effort.

### Floats
| Method (year) | Lossless | Bits/value, decimal TS data | Speed (reported) | SIMD-friendly | Streaming / block | Impl. | Notes |
|---|---|---|---|---|---|---|---|
| Gorilla XOR (2015) | yes | 47.8 [Chimp T3]; 48.1 [ALP T4]; 49.1 [DeXOR] | 39 µs comp / 32 µs decomp per 1k [Chimp]; 0.05 tuples/cycle [ALP] | no | streaming, O(1) state | ~150 LOC | industry default; see [[gorilla-xor-compression]] |
| FPC (2009) | yes | 47.4 [Chimp] | 56 / 38 µs per 1k | no | streaming, hash tables | ~200 LOC | ClickHouse `FPC` |
| Chimp (2022) | yes | 43.6 [Chimp]; 42.6 [ALP]; 51.2 [DeXOR] | 31 / 31 µs per 1k | no | streaming, O(1) | ~200 LOC | [[chimp-compression]] |
| Chimp128 (2022) | yes | 26.4 [Chimp]; 24.5 [ALP]; 31.4 [DeXOR] | 36 / 28 µs per 1k | no | streaming, **~33 KB state/series** | ~300 LOC | best on exact repeats |
| Patas (DuckDB 2022) | yes | 30.9 [ALP] | decomp 0.157 tuples/cycle | partly (byte-aligned) | streaming | ~300 LOC | superseded by ALP |
| Elf / Elf+ (2023) | yes | Elf+ ratio 0.33 ≈ 21 bits [Elf]; Elf 18.2 [ALP]; Elf+ 27.3 [DeXOR] | 48–60 / 33–44 µs per 1k [Elf]; 0.010 / 0.012 tuples/cycle [ALP] | no | streaming, O(1) | ~500 LOC | [[elf-compression]]; Elf* (batch) 17.6 [DeXOR] |
| Camel (2024) / DeXOR (2026) | yes (Camel: low-precision only) | DeXOR 17.8 geomean, 12.7 low-dp [DeXOR] | ~15 MB/s comp, ~53 MB/s decomp (Java) | no | streaming | ~600+ LOC | [[camel-and-decimal-xor]] |
| **ALP / ALP-RD (2024)** | yes (IEEE-exact) | **16.4** TS avg, 21.7 all [ALP] | **0.49 / 2.61 tuples/cycle** (9–66× faster comp, 7–215× faster decomp than others) [ALP] | **yes** (auto-vectorised) | block (1024 vector; row-group sampling) | ~1–2k LOC | [[alp-compression]]; DuckDB default, Parquet #10 |
| BUFF (2021) | to declared precision | comparable to Sprintz [BUFF] | fast; filters 35–50× faster in situ | yes (byte-sliced) | block | ~800 LOC | [[buff-compression]] |
| BYTE_STREAM_SPLIT + zstd | yes | ~57–59 on real doubles (POI) [Parquet list]; bitshuffle+zstd #1 ratio in FCBench | zstd-bound | transform yes | block | ~20 LOC + zstd | [[byte-stream-split]] |
| zstd alone | yes | 24.6 (1k blocks) [Chimp]; 17.2 TS (~1 MB) [ALP] | 0.035 / 0.10 tuples/cycle [ALP] | no | block, no random access | library | [[general-purpose-compressors]] |
| Pco (2025) | yes | 29–94% better ratio than next best on columnar sets [Pco] | > 1 GiB/s/thread decomp | partly | block (≥ 10k values) | library (Rust) | [[pcodec]]; cold tier |
| Sim-Piece / Mix-Piece (2023–24) | **no** (±ε) | > 2× PLA ratio at the same ε | 55× faster than the 2nd-best PLA | no | streaming | ~500 LOC | [[lossy-compression]] |

### Integers and timestamps
| Method | Lossless | Ratio | Speed | SIMD | Streaming / block | Impl. | Notes |
|---|---|---|---|---|---|---|---|
| Delta-of-delta varbit (Gorilla/Prometheus) | yes | ~1 bit/ts when periodic | scalar, bit-serial | no | streaming | ~100 LOC | [[timestamp-compression]] |
| Delta-RLE-Rice (TritanDB) | yes | best for second-precision ts [[siow-2018-tritandb]] | scalar | no | streaming | ~150 LOC | adaptive k |
| Simple-8b (+RLE) | yes | very good on small ints; SIMD-FastPFOR within 10% of it | scalar | no | near-streaming (≤ 240 values/word) | ~250 LOC | TSM, Timescale |
| FOR + bit-pack (BP128 / FastLanes) | yes | good; outliers hurt | **40–70 values/cycle** [FastLanes] | **yes** | block (128 / 1024) | ~400 LOC (generated kernels) | [[fastlanes]] |
| PFOR / FastPFor | yes | robust to outliers | ≥ 4 billion ints/s [FastPFor] | yes | block | library | [[integer-encodings]] |
| Parquet DELTA_BINARY_PACKED | yes | good | moderate | partly | block (128·k) | ~300 LOC | interop |
| Sprintz (2018) | yes (ints) | Pareto-optimal with Pco [Matt 2025] | > 3 GB/s decomp; < 1 KB RAM | yes | streaming (8-sample blocks) | ~500 LOC | [[sprintz]]; edge devices |
| T64 / GCD (ClickHouse) | yes | T64+ZSTD ≈ −25% vs ZSTD [CH blog, vendor] | fast | yes | block (64) | ~150 LOC | |
| Pco IntMult / delta | yes | best ratio [Pco; Matt 2025] | ~1 GiB/s decomp | partly | block ≥ 10k | library | |

Sources for the bracketed tags: [Chimp] [[liakos-2022-chimp]] · [ALP] [[afroozeh-2024-alp]] · [Elf] [[li-2023-elf]] · [DeXOR] [[lv-2026-dexor]] · [FastLanes] [[afroozeh-2023-fastlanes]] · [FastPFor] [[lemire-2015-simd-integer]] · [Pco] [[loncaric-2025-pcodec]] · [BUFF] [[liu-2021-buff]] · [Matt 2025] [[matt-2025-ts-compression-study]] · [Parquet list] https://mail-archive.com/dev@parquet.apache.org/msg26861.html · [CH blog] https://clickhouse.com/blog/optimize-clickhouse-codecs-compression-schema · FCBench [[chen-2024-fcbench]].

## 2. What the 2024–2026 benchmarks agree on
1. **ALP is the best ratio/speed balance when SIMD is available**: [[afroozeh-2024-alp]], [[hishida-2025-beyond-compression]] (independent, Rust), DuckDB production.
2. **zstd on large blocks is the ratio yardstick.** It matches or beats specialised float codecs on ratio, but it is slow and has no random access ([[general-purpose-compressors]]).
3. **XOR codecs are throughput-limited** by serial bit-level decoding, Elf included ([[hishida-2025-beyond-compression]]).
4. **Delta coding is the single most important transform** for integer-like series ([[matt-2025-ts-compression-study]]). Pco and Sprintz sit on the Pareto front.
5. **Float data is hard in general.** FCBench's median ratio is 1.16 across domains ([[chen-2024-fcbench]]). Sensor/decimal data is the easy case, so exploit it.
6. **Never normalise before storing**: z-scoring turns 11 bits/value into 57 ([[lv-2026-dexor]]).

## 3. Recommended codec stack for a lightweight TSDB

Design principles: lossless by default. Pi-friendly (scalar code that auto-vectorises on NEON; no mandatory intrinsics). Per-column, per-vector (1024 values) inside TritanDB-style time-partitioned blocks ([[block-size-tradeoffs]]). Every encoding self-describes with a 1-byte tag, so the writer can pick per vector, as DuckDB's analyse phase does.

### Two tiers
| Tier | Purpose | Codecs |
|---|---|---|
| **Head chunk / WAL** (in-memory, append-only, per series) | O(1) state, per-sample append, cheap on Pi | timestamps: **delta-of-delta varbit** (Gorilla/Prometheus). Floats: **Chimp** (or Gorilla); *not* Chimp128 (33 KB/series). Ints: zigzag-delta + **Simple-8b**. Bools: bit-append. See [[head-block-and-wal]] |
| **Sealed block** (on flush/compaction; immutable) | best ratio + vectorised, random-access-per-vector decode | per column type, below |

### Sealed-block stack
| Column | Primary | Fallback / alternatives | Why |
|---|---|---|---|
| **Timestamps** | Detect **constant step** → store (t₀, Δ) only (VictoriaMetrics `DeltaConst`). Else **delta → GCD → FOR → bit-pack** (FastLanes, 1024-value vectors), PFOR exceptions for gaps | Second-precision irregular data: **Delta-RLE-Rice** (TritanDB's winner). Interop: Parquet DELTA_BINARY_PACKED | Periodic IoT data costs ≈ 0 bits/ts; jittered data stays SIMD-decodable. TritanDB found timestamps are only 2–12% of storage after encoding ([[timestamp-compression]]) |
| **Floats** | **ALP** per vector (exact IEEE round-trip; exceptions ≤ ~10%) | Sampler reports "real doubles" → **ALP-RD**, or the simpler **BYTE_STREAM_SPLIT + zstd on the top 2 byte-streams**. Many exact repeats → **dictionary → ALP**. Declared precision `DECIMAL(p)` → fixed-point int path (BUFF-style) | 16.4 bits/value on TS vs 48 for Gorilla; 2.6 values/cycle decode; industry-standard (DuckDB, Parquet) |
| **Integers / counters** | **Const/RLE** shortcut → else zigzag(**delta** if smooth/monotonic, else raw) → **FOR → bit-pack** + PFOR exceptions | GCD pre-pass; Simple-8b for tiny vectors | Lemire/FastLanes speed; robust to outliers |
| **Booleans** | **bit-pack** (1 bit) + **RLE** if runs > 64 | Roaring bitmap for very sparse flags ([[roaring-bitmaps]]) | trivial; RLE wins for status flags |
| **Strings / tags** | **Dictionary** per block → codes bit-packed (FOR+BP) | High-cardinality free text: **FSST** or LZ4/zstd on the concatenated values + DELTA_LENGTH offsets | Tags are low-cardinality. FSST allows random access ([FSST, PVLDB 13](https://www.vldb.org/pvldb/vol13/p2649-boncz.pdf)) |
| **Block backend (optional)** | none on hot blocks | **zstd(1–3)** on cold/compacted blocks, kept only if saving ≥ 10% (VictoriaMetrics rule). **Pco** for archival exports | keeps hot-path decode SIMD-fast; cold data I/O-bound |

### Rationale
- **Ratio:** ALP's 16.4 bits/value on time series is ≈ 1/3 of Gorilla, matches large-block zstd (17.2), and beats Elf (18.2) ([[afroozeh-2024-alp]]). Periodic timestamps go to ≈ 0. Together a (ts, double) sample shrinks from 16 B raw to ≈ 2–2.5 B, against ≈ 6–7 B for Gorilla on the same datasets (computed from the ALP and Chimp tables; not our measurement).
- **Speed on a Pi:** ALP and FastLanes are scalar code that auto-vectorises. Graviton2's 128-bit NEON (the same width as the Pi 4/5) was measured near SIMD speed ([[afroozeh-2024-alp]], Fig. 4). XOR codecs are bit-serial on every CPU.
- **Streaming where it matters:** ALP needs 1024 values, so the head chunk keeps a streaming codec. TritanDB's 64 KB blocks ≈ 8k raw doubles ≈ 8 ALP vectors. Each vector decodes independently, which aligns with [[zone-maps]] and [[query-on-compressed-data]].
- **Simplicity:** the whole stack is about 3–4k LOC (estimate) plus a zstd dependency. ALP-RD is optional: BYTE_STREAM_SPLIT + zstd covers real doubles with ~20 LOC.

### Fallback ("minimum viable" stack, if ALP is too much to build first)
Timestamps: delta-of-delta varbit (what TritanDB has). Floats: **Chimp** (a ~30-line upgrade from Gorilla) on hot data, plus **BYTE_STREAM_SPLIT + zstd(3)** on sealed blocks. Ints: zigzag-delta + Simple-8b. Strings: dictionary + LZ4. Expected floats: ≈ 20–25 bits/value on sealed blocks (zstd-class, per [[liakos-2022-chimp]] and [[afroozeh-2024-alp]]), but with slower decode and no per-vector random access.

### What to avoid
- **Chimp128 / TSXor windows at the edge** (per-series memory). **Elf/DeXOR** as the default (slow, branchy decode; research-only implementations). **Lossy** by default ([[lossy-compression]]). **LZ4/Snappy as the numeric codec** (weak on numbers). **Normalised or scaled-float storage.**

## 4. Implications for this repo
- `src/main/kotlin/com/tritandb/engine/tsc/CompressorFlatChunk.kt` interleaves all columns in one Gorilla bitstream ([[tritandb-code-map]]). Moving to **columnar-within-block** is a precondition for per-column codecs (ALP, FOR/BP, dictionary).
- Kotlin/JVM: ALP/FastLanes speed needs `jdk.incubator.vector` or a native (Rust/C++) codec via FFM. A plain-Kotlin ALP still beats Gorilla on *ratio*, but loses much of the speed advantage ([[implementation-language-choice]]).

## 5. Open questions / to measure
- No paper measures ALP, Chimp or Gorilla **on a Raspberry Pi** (Cortex-A72/A76). Measure on SRBench/Shelburne/GreenTaxi (TritanDB's datasets) — see [[benchmarking-methodology]].
- The conflicting ALP numbers in DeXOR (52.97 bits/value) vs ALP's paper (21.7) need a re-run on TritanDB's datasets.
- How well does ALP handle **unevenly-sampled** or **high-precision computed** IoT values (e.g. GPS from fused sensors)? The ALP-RD vs BYTE_STREAM_SPLIT choice depends on this.
- Is Prometheus XOR2 a meaningful head-chunk upgrade over Chimp?

## See also
[[industry-codec-matrix]] · [[gorilla-xor-compression]] · [[timestamp-compression]] · [[alp-compression]] · [[fastlanes]] · [[integer-encodings]] · [[chimp-compression]] · [[elf-compression]] · [[camel-and-decimal-xor]] · [[pcodec]] · [[sprintz]] · [[buff-compression]] · [[byte-stream-split]] · [[general-purpose-compressors]] · [[lossy-compression]] · [[lightweight-tsdb-blueprint]] · [[block-size-tradeoffs]]

## References
- Papers: [[liakos-2022-chimp]] · [[li-2023-elf]] · [[afroozeh-2024-alp]] · [[afroozeh-2023-fastlanes]] · [[loncaric-2025-pcodec]] · [[blalock-2018-sprintz]] · [[liu-2021-buff]] · [[kitsios-2023-sim-piece]] · [[chen-2024-fcbench]] · [[hishida-2025-beyond-compression]] · [[matt-2025-ts-compression-study]] · [[lv-2026-dexor]] · [[lemire-2015-simd-integer]] · [[siow-2018-tritandb]] · [[pelkonen-2015-gorilla]]
- Industry: see [[industry-codec-matrix]] (all URLs inline)
- DuckDB ALP adoption: https://duckdb.org/2024/02/13/announcing-duckdb-0100.html
- Parquet encodings (ALP = 10): https://parquet.apache.org/docs/file-format/data-pages/encodings/
