---
title: Integer encodings (zigzag, delta, FOR, bit-packing, PFOR/FastPFor, Simple-8b, varint, RLE, T64, GCD)
type: concept
tags: [compression, integers, timestamps, simd, bit-packing, simple8b, pfor, zigzag]
sources: [lemire-2015-simd-integer, afroozeh-2023-fastlanes, https://arxiv.org/abs/1209.2137, https://parquet.apache.org/docs/file-format/data-pages/encodings/]
updated: 2026-12-28
---

# Integer encodings

**TL;DR.** After a *transform* (delta, delta-of-delta, FOR, GCD, zigzag), almost every TSDB column becomes "many small non-negative integers". The remaining question is how to pack them. Four families exist: **bit-packing** at a per-block width (fastest, SIMD-friendly, decodes billions/s), **patched** bit-packing (PFOR/FastPFor: small width plus exceptions, robust to outliers), **word-aligned selectors** (Simple-8b: 1 × 64-bit word holds 1–240 values, good ratio, scalar), and **byte-aligned varints** (LEB128/VByte: simple, worst ratio). For a lightweight TSDB, use **zigzag + delta(-of-delta) → FOR → bit-pack per 1024-value vector**, with **PFOR-style exceptions**. Keep Simple-8b/RLE as the alternative for the streaming head chunk.

## Transforms (applied before packing)
| Transform | What | Used by |
|---|---|---|
| **Delta** | xᵢ − xᵢ₋₁ | Parquet DELTA_BINARY_PACKED, ClickHouse `Delta`, TSM, Timescale |
| **Delta-of-delta** | (xᵢ − xᵢ₋₁) − (xᵢ₋₁ − xᵢ₋₂); ≈0 for periodic timestamps | Gorilla, Prometheus, ClickHouse `DoubleDelta`, IoTDB `TS_2DIFF` ([[timestamp-compression]]) |
| **Zigzag** | (n << 1) ^ (n >> 63): signed → unsigned, small magnitude → small code | Parquet, protobuf, TSM integers, IoTDB `ZIGZAG` |
| **FOR** (frame of reference) | subtract the block min (or first value), then bit-pack | Parquet DELTA_BINARY_PACKED (min-delta), FastLanes FFOR, ALP |
| **GCD** | divide by the block GCD (e.g. ms timestamps stored in µs, ×10 sensors) | ClickHouse `GCD`, TSM timestamps ("scaled by a common divisor"), pcodec IntMult |
| **Constant / RLE** | one value, or (value, run) pairs | TSM (all-equal → RLE), VictoriaMetrics `Const`/`DeltaConst`, IoTDB `RLE` |
| **Bit transpose** | 64×64 bit-matrix transpose, then drop constant high bits | ClickHouse `T64` |

## Packers
| Packer | Idea | Ratio | Speed | SIMD | Notes |
|---|---|---|---|---|---|
| **Bit-packing (BP128 / FastLanes)** | all values in a block at width b = bits(max) | good unless outliers | SIMD-BP128 ≈ 2× faster than varint-G8IU/PFOR, saves up to 2 bits/int ([Lemire & Boytsov](https://arxiv.org/abs/1209.2137)); FastLanes 40–70 values/cycle ([[fastlanes]]) | yes | one outlier inflates the whole block |
| **PFOR / FastPFor / OptPFD** | width b chosen for ~90% of values; outliers stored as patched exceptions | better than BP with outliers | SIMD-FastPFOR: ratio within 10% of Simple-8b and 2× faster decode ([Lemire & Boytsov](https://arxiv.org/abs/1209.2137)) | yes | used by ALP (exceptions), DuckDB, Lucene-style indices |
| **Simple-8b** (Anh & Moffat 2010) | 4-bit selector + 60 payload bits per 64-bit word; selectors for 1×60b … 60×1b, plus 120/240 zeros | very good on small ints | scalar, branchy | partial | InfluxDB TSM timestamps and ints; TimescaleDB uses a 64-bit-capable variant with RLE ([Timescale](https://www.tigerdata.com/blog/time-series-compression-algorithms-explained)) |
| **Varint / LEB128 / VByte** | 7 bits per byte + continuation bit | worst (≥ 8 bits) | Stream VByte is SIMD-fast | Stream VByte | TritanDB's Delta-RLE-LEB128 lost on every dataset ([[timestamp-compression]]) |
| **Rice / Golomb (adaptive)** | unary quotient + k-bit remainder | near-optimal for geometric distributions | scalar, bit-serial | no | TritanDB's adaptive Delta-RLE-Rice won for second-precision timestamps |
| **Parquet DELTA_BINARY_PACKED** | blocks of 128 (a multiple of 128), miniblocks of ≥ 32 values, each with its own width after min-delta | good | moderate | partially | spec: [Parquet encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/) |

**Library numbers.** FastPFor (C++) claims "at least 4 billions of compressed integers per second" (≈15 GB/s) on x64, and supports SSE and NEON ([GitHub](https://github.com/fast-pack/FastPFor)). DuckDB's Parquet v2 writer with DELTA_BINARY_PACKED shrank a 0,1,2,… integer column from 3.7 GB to 1.3 MB and wrote it ≈2× faster ([DuckDB 2025](https://duckdb.org/2025/01/22/parquet-encodings.html); this is an extreme synthetic case).

**ClickHouse practice (vendor blog).** On a 1-billion-row weather table, `DoubleDelta, ZSTD(1)` cut a date column from 2.24 GiB to 24.28 MiB. `T64, ZSTD(1)` was best for most integer measures and reduced the largest by ≈25% vs ZSTD alone. "Avoid T64 for random numbers" ([ClickHouse blog](https://clickhouse.com/blog/optimize-clickhouse-codecs-compression-schema)).

## Booleans and enums
- Booleans: bit-pack at 1 bit/value (TSM; [InfluxDB docs](https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/)). Add RLE when runs are long (IoTDB defaults BOOLEAN to RLE; [IoTDB docs](https://iotdb.apache.org/UserGuide/latest/Technical-Insider/Encoding-and-Compression.html)). Parquet uses the RLE/bit-packing hybrid.
- Low-cardinality enums/tags: dictionary → bit-packed codes, as in Parquet RLE_DICTIONARY and FastLanes DICT.

## Relevance to a lightweight TSDB
- **Adopt:** a per-vector (1024) pipeline of `[zigzag] → delta or delta-of-delta → FOR → bit-pack`, with PFOR exceptions when a few outliers would raise the width by ≥ 4 bits. Add constant and RLE short-cuts (VictoriaMetrics-style `Const` and `DeltaConst` detection is nearly free, and periodic timestamps then cost about 0 bits).
- **Adopt GCD detection** for timestamps and scaled sensor integers. It is cheap, and it is a big win for "ms stored in ns" cases.
- **Avoid** byte-aligned varints in the block format. They are fine in headers and metadata.
- **Simple-8b** remains a good *streaming* packer: append 60 bits at a time, no lookahead beyond 240 values. Use it in the head chunk if you don't want 1024-value buffering.

## See also
[[timestamp-compression]] · [[fastlanes]] · [[pcodec]] · [[sprintz]] · [[alp-compression]] · [[compression-landscape]] · [[parquet]] · [[clickhouse]]

## References
- [[lemire-2015-simd-integer]]: https://arxiv.org/abs/1209.2137 ; https://github.com/fast-pack/FastPFor
- Anh & Moffat, "Index compression using 64-bit words", SPE 40(2), 2010 (Simple-8b): https://doi.org/10.1002/spe.948
- Parquet encodings: https://parquet.apache.org/docs/file-format/data-pages/encodings/
- ClickHouse codecs: https://clickhouse.com/docs/reference/statements/create/table/codec
- [[afroozeh-2023-fastlanes]]
