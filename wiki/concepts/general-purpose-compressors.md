---
title: General-purpose compressors as a backend (zstd, LZ4, Snappy, Brotli, xz) and when "encoding + zstd" wins
type: concept
tags: [compression, zstd, lz4, snappy, brotli, general-purpose, cascading]
sources: [liakos-2022-chimp, afroozeh-2024-alp, chen-2024-fcbench, matt-2025-ts-compression-study, hishida-2025-beyond-compression, https://github.com/facebook/zstd]
updated: 2026-12-28
---

# General-purpose compressors

**TL;DR.** Byte-oriented LZ-family codecs know nothing about numbers, but on ≥ 64 KB–1 MB blocks **zstd matches or beats most specialised float codecs on ratio**: ALP paper 20.6 bits/value vs ALP 21.7; Chimp paper 24.6 vs Chimp128 26.4. It is **3–15× slower** to encode, though, and decode needs the whole block, with no random access. LZ4 and Snappy are fast but weak on numeric data (≈30–40% worse ratio than zstd). The strongest practical pattern is **lightweight transform → zstd**: Delta/DoubleDelta/T64 → ZSTD in ClickHouse, BYTE_STREAM_SPLIT → ZSTD in Parquet, NearestDelta → zstd in VictoriaMetrics. For a lightweight TSDB, use a specialised codec first, then an **optional zstd level 1–3 pass per block on cold data only**. Skip it if it saves < 10%, as VictoriaMetrics does.

## Baseline speed (Silesia text corpus, i7-9700K, lzbench; vendor README)
| Codec | Ratio | Comp MB/s | Decomp MB/s |
|---|---|---|---|
| zstd 1.5.7 −1 | 2.896 | 510 | 1,550 |
| zstd --fast=1 | 2.439 | 545 | 1,850 |
| lz4 1.10.0 | 2.101 | 675 | 3,850 |
| snappy 1.2.1 | 2.089 | 520 | 1,500 |
| zlib −1 | 2.743 | 105 | 390 |
| brotli −1 | 2.883 | 290 | 425 |

Source: [zstd README](https://github.com/facebook/zstd). Text, not numeric data.

## On floating-point time series (bits/value, lower is better)
| Study | Block | zstd | LZ4 | Snappy | Best specialised |
|---|---|---|---|---|---|
| Chimp paper, 14 TS ([[liakos-2022-chimp]]) | 1,000 values | 24.57 | 32.23 | 31.09 | Chimp128 26.44 |
| Elf paper, 14 TS ([[li-2023-elf]]) | 1,000 values | ratio 0.40 | 0.53 | 0.51 | Elf+ 0.33 |
| ALP paper, 30 datasets ([[afroozeh-2024-alp]]) | ~1 MB row-group, level 3 | 20.6 (TS 17.2) | — | — | ALP 21.7 (TS 16.4); ALP + Dict/RLE 18.8 |
| FCBench, 33 datasets ([[chen-2024-fcbench]]) | — | bitshuffle+zstd ranks #1 on ratio (not statistically separable from the next group) | — | — | — |

Speed, in the same studies:
- Chimp paper: zstd compresses at 163 µs per 1k values vs Chimp 31 µs; decompression 57 vs 31 µs. LZ4 compression was very slow there (1,199 µs), possibly an HC mode or JNI artefact. The authors conclude LZ4 is "not suitable for time series compression".
- ALP paper: zstd at 0.035 / 0.101 tuples/cycle, vs ALP 0.487 / 2.609 (14× / 26× slower).

## When does "lightweight encoding + zstd" beat a specialised codec?
1. **Many exact repeats or long-range patterns** (repeated daily profiles, sparse zeros, enum-like floats). LZ matches across the whole block, while XOR and ALP see only neighbours or one vector. ClickHouse found "ZSTD offers the best compression of Floats" for lat/lon, and Gorilla/FPC *increased* size ([ClickHouse blog](https://clickhouse.com/blog/optimize-clickhouse-codecs-compression-schema), vendor).
2. **After a transform that exposes byte regularity.** Delta for integers (ClickHouse: "ZSTD consistently benefits only when paired with Delta"), BYTE_STREAM_SPLIT for floats ([[byte-stream-split]]), DoubleDelta for timestamps. The 2025 ETH/ABB study found delta coding lifts Brotli/bzip2 scores by > 10% on UCR and PAMAP2 ([[matt-2025-ts-compression-study]]).
3. **Non-time-series or high-entropy doubles.** On non-TS data, zstd has the best ratio after gzip ([[hishida-2025-beyond-compression]]).
4. **Large blocks (≥ 256 KB).** On 8 KB blocks zstd falls behind; on MB-scale blocks it catches up.
5. **Cold storage, where I/O dominates.** On-disk, Snappy "is no longer faster than Zstd and Gzip due to poor compression ratio" ([[hishida-2025-beyond-compression]]).

When it loses: small blocks, point or range reads that would decompress 32 × 8 KB to read one vector ([[afroozeh-2024-alp]]), CPU-bound ingestion on a Pi, and data that is decimal-origin (ALP wins on time series).

## Industry defaults
| System | Default backend |
|---|---|
| ClickHouse | ZSTD(1) as the codec default (docs); LZ4 for small parts < 100 MiB; CREATE TABLE docs cite `ZSTD(3)` ([codec docs](https://clickhouse.com/docs/reference/statements/create/table/codec)) |
| Apache IoTDB | LZ4 "Default and recommended" after encoding ([IoTDB docs](https://iotdb.apache.org/UserGuide/latest/Technical-Insider/Encoding-and-Compression.html)) |
| InfluxDB TSM | Snappy for strings only ([docs](https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/)) |
| VictoriaMetrics | zstd after NearestDelta(2) when the buffer is ≥ 128 B and saves ≥ 10% ([encoding.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/master/lib/encoding/encoding.go)) |
| QuestDB | none natively; recommends ZFS lz4; Parquet partitions use lz4_raw, zstd optional ([ZFS docs](https://questdb.com/docs/deployment/compression-zfs/), [Parquet docs](https://questdb.com/docs/concepts/parquet/)) |
| TimescaleDB | LZ-based for "other types" after dictionary ([Timescale blog](https://www.tigerdata.com/blog/time-series-compression-algorithms-explained)) |

> **Conflict:** ClickHouse docs give two defaults: `ZSTD(3)` on the CREATE TABLE page and `ZSTD(level)` "default 1" on the codec page. The codec page is more specific. Verify against the server version you use.

## Relevance to a lightweight TSDB
- **Adopt zstd (levels 1–3) as an optional per-block second stage**, enabled on compaction and cold tiers. Keep a "store raw if < 10% gain" rule. zstd is a single C library with mature bindings for Rust, Go and the JVM.
- **Avoid as the primary float codec.** It blocks random access within a block, and on a Pi it costs CPU at ingest.
- **LZ4** is acceptable for strings and WAL segments where speed matters. For numeric blocks, prefer a specialised codec + zstd over LZ4.
- Consider **zstd dictionaries** for tag/label strings across many small blocks.

## See also
[[byte-stream-split]] · [[alp-compression]] · [[chimp-compression]] · [[pcodec]] · [[compression-landscape]] · [[clickhouse]] · [[parquet]]

## References
- zstd benchmarks: https://github.com/facebook/zstd
- [[liakos-2022-chimp]], [[li-2023-elf]], [[afroozeh-2024-alp]], [[chen-2024-fcbench]], [[hishida-2025-beyond-compression]], [[matt-2025-ts-compression-study]]
- ClickHouse codecs blog (vendor): https://clickhouse.com/blog/optimize-clickhouse-codecs-compression-schema
