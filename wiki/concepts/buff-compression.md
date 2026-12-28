---
title: BUFF (Decomposed Bounded Floats) and byte-sliced fixed-point storage
type: concept
tags: [compression, floating-point, bounded-precision, simd, query-on-compressed, buff]
sources: [liu-2021-buff, hishida-2025-beyond-compression, chen-2024-fcbench, https://www.vldb.org/pvldb/vol14/p2586-liu.pdf]
updated: 2026-12-28
---

# BUFF: decomposed bounded floats

**TL;DR.** BUFF (Liu, Jiang, Paparrizos & Elmore, PVLDB 14(11) 2021) targets **bounded, low-precision floats**: a thermometer in 80.0–120.9, GPS to 4 decimals, prices to 4 decimals. It converts each float to fixed point at a user-declared precision. It subtracts the column minimum (FOR) and splits the integer and fraction bits, using a precision→bits table (e.g. 1 decimal = 5 bits, 4 decimals = 15 bits). It stores the result **byte-sliced**: byte 0 of every value, then byte 1, and so on (ByteSlice layout). Predicates can then run **directly on the encoded bytes with SIMD** and can exit early once higher-order bytes decide the outcome. It reports up to **35× faster low-selectivity filters** and up to **50× faster aggregations and high-selectivity filters** than the best float compressor, with a comparable compression ratio. For a lightweight TSDB, BUFF is the template for **"declare precision, store fixed-point, query compressed"**. Be careful: it is lossless only relative to the declared precision.

## Mechanism
1. The schema declares precision p (decimal places). Bits needed for the fraction come from a table: 1→5, 2→8, 3→11, 4→15, 5→18, 6→21, 7→25, 8→28, 9→31, 10→35 ([[chen-2024-fcbench]], Table 2).
2. `int = round((v − min) × 2^fracbits)`. Integer-part bits depend on the range.
3. **Byte-slice** the resulting fixed-width code into ⌈bits/8⌉ sub-columns.
4. Outliers go into a sparse exception list ("mostly encoding").
5. Queries: for `v > c`, compare the most significant byte column first, using SIMD. Only ambiguous rows need the next byte. SUM/AVG can run approximately from the high bytes ("deterministic approximate aggregation").

## Numbers
| Source | Finding |
|---|---|
| [[liu-2021-buff]] | Up to 35× (low-selectivity filter) and 50× (aggregation, high-selectivity filter) faster than state of the art. Average 22× query speedup over the second-best float compressor. Ratio "performs similarly with Sprintz" (Sec. 4.4.1). All competitors were re-implemented in Rust for fairness |
| [[chen-2024-fcbench]] (FCBench) | "Among serial methods, BUFF stands out for its speed" |
| [[hishida-2025-beyond-compression]] | "For time-series data, Buff is a good choice": good compression and in-situ query execution with data skipping. Filter throughput is much higher than decompress-then-filter |

## Caveat: what "lossless" means
BUFF, ALP and Sprintz-for-floats differ in their definition of lossless. ALP guarantees the exact IEEE-754 bits. BUFF guarantees the value **to the declared precision**. If a sensor reports 23.456 and you declared p = 2, you get 23.46. Hishida et al. explicitly define lossless "on a defined precision given by the schema" ([[hishida-2025-beyond-compression]], Sec. 1). For IoT this is often acceptable *if the precision is a property of the sensor* (see [[iot-data-characteristics]]).

## Relevance to a lightweight TSDB
- **Adapt:** offer an optional `DECIMAL(p)` or "precision hint" per float column. With a hint, store fixed-point ints with FOR + bit-pack ([[integer-encodings]]), or byte-sliced if fast filters matter. Without a hint, use [[alp-compression]], which *discovers* the decimal exponent per vector and stays IEEE-exact.
- Byte-slicing composes with [[zone-maps]] and SIMD filtering ([[query-on-compressed-data]]). It is less useful when most queries are full-range aggregates over time windows.
- Rust implementations exist: https://github.com/johnpaparrizos/buff and the `buff-rs` crate.

## See also
[[alp-compression]] · [[byte-stream-split]] · [[lossy-compression]] · [[query-on-compressed-data]] · [[sprintz]] · [[compression-landscape]]

## References
- [[liu-2021-buff]]: https://www.vldb.org/pvldb/vol14/p2586-liu.pdf
- [[hishida-2025-beyond-compression]]: https://www.vldb.org/pvldb/vol18/p4396-hishida.pdf
- [[chen-2024-fcbench]]: https://arxiv.org/abs/2312.10301
