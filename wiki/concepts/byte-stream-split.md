---
title: BYTE_STREAM_SPLIT, byte shuffle and bitshuffle (transposition before a general-purpose codec)
type: concept
tags: [compression, floating-point, transform, parquet, shuffle, bitshuffle, zstd]
sources: [chen-2024-fcbench, afroozeh-2024-alp, https://parquet.apache.org/docs/file-format/data-pages/encodings/]
updated: 2026-12-28
---

# BYTE_STREAM_SPLIT / shuffle / bitshuffle

**TL;DR.** For N values of K bytes, write byte 0 of every value, then byte 1 of every value, and so on, giving K streams. This alone saves nothing (output = K×N bytes, no metadata). But the sign/exponent/high-mantissa streams become low-entropy and repetitive, so **zstd/LZ4 afterwards compresses much better**. Bitshuffle does the same at bit granularity. It is the cheapest float "codec" to implement (≈10 lines) and fully SIMD-friendly. Parquet ships it as `BYTE_STREAM_SPLIT` (FLOAT/DOUBLE, extended to INT32/INT64/FIXED_LEN_BYTE_ARRAY), and HDF5/Blosc ship shuffle and bitshuffle. In FCBench, **bitshuffle+zstd had the best average ratio rank of 13 compressors**. For a lightweight TSDB it is a useful **fallback** for floats that ALP cannot handle ("real doubles"), and a good general-purpose cold-tier transform.

## Spec (Parquet)
- `BYTE_STREAM_SPLIT = 9`. Types: FLOAT, DOUBLE, INT32, INT64, FIXED_LEN_BYTE_ARRAY. K streams of N bytes each, concatenated. "It does not shrink data by itself but can improve compression when a codec is applied afterward" ([Parquet encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/)).
- Integer support came via PARQUET-2414 ([JIRA](https://issues.apache.org/jira/browse/PARQUET-2414)).

## Evidence
| Source | Finding |
|---|---|
| FCBench, PVLDB 2024 ([[chen-2024-fcbench]]) | bitshuffle::zstd is top-ranked on ratio across 33 datasets (HPC, TS, observation, DB). "Bit-level transpose operations can expose subtle patterns". bitshuffle uses 4096-byte blocks to stay in L1, with SSE2/AVX2 |
| DuckDB Parquet v2 writer, 2025 | Synthetic float sequence (range/1e9): 6.3 GB → 610 MB (−90%), 31% faster write ([DuckDB](https://duckdb.org/2025/01/22/parquet-encodings.html)); extreme pattern, real data gains smaller |
| Parquet dev list, Nov 2025 | On real doubles (POI), BYTE_STREAM_SPLIT + ZSTD gave ~57–59 bits/value (~15% saving). ALP's author recommends ZSTD-compressing **only the first two byte streams**, since low mantissa bytes are incompressible and ZSTD can inflate them ([thread](https://mail-archive.com/dev@parquet.apache.org/msg26861.html)) |
| ALP-RD ([[afroozeh-2024-alp]]) | Same insight, done better: the front bits (≈16) are dictionary-coded, the tail is bit-packed raw. POI-lat/lon 55.5 / 56.4 bits/value |

## Variants
- **Byte shuffle** (Blosc, HDF5 shuffle filter) = BYTE_STREAM_SPLIT applied per block.
- **Bitshuffle** (Masui et al. 2015): a K·8-way bit transpose. Better on low-precision data, slower without SIMD.
- **ClickHouse T64**: a 64×64 bit transpose on integers that drops constant high bits ([codec docs](https://clickhouse.com/docs/reference/statements/create/table/codec)).
- **Partial-stream zstd** (the ALP author's suggestion above): compress the high streams, store the low ones raw.

## Relevance to a lightweight TSDB
- **Adopt as the fallback float path:** `BYTE_STREAM_SPLIT → zstd(1) on the top 2–3 streams, raw for the rest`. Use it when ALP's sampler reports a high exception rate and you don't want to implement ALP-RD.
- **Adopt for Parquet export.** Write float columns with BYTE_STREAM_SPLIT + ZSTD (or ALP once readers support it) for interoperability ([[parquet]]).
- **Not for hot reads.** It needs the full block decompressed by zstd. It cannot evaluate predicates in place, unlike BUFF's byte-slicing, which is the same transposition but done on fixed-point codes ([[buff-compression]]).

## See also
[[general-purpose-compressors]] · [[alp-compression]] · [[buff-compression]] · [[compression-landscape]] · [[parquet]]

## References
- Parquet encodings spec: https://parquet.apache.org/docs/file-format/data-pages/encodings/
- [[chen-2024-fcbench]]: https://arxiv.org/abs/2312.10301
- Bitshuffle: https://github.com/kiyo-masui/bitshuffle
