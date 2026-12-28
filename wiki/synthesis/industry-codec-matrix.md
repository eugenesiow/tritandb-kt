---
title: What industry ships — codec matrix across TSDBs and columnar formats (2026)
type: synthesis
tags: [compression, industry, clickhouse, parquet, prometheus, victoriametrics, influxdb, timescaledb, iotdb, questdb, duckdb]
sources: [https://clickhouse.com/docs/reference/statements/create/table/codec, https://parquet.apache.org/docs/file-format/data-pages/encodings/, https://github.com/prometheus/prometheus/blob/main/tsdb/docs/format/chunks.md, https://iotdb.apache.org/UserGuide/latest/Technical-Insider/Encoding-and-Compression.html]
updated: 2026-12-28
---

# Industry codec matrix

**TL;DR.** Production TSDBs converge on a common recipe. **Timestamps:** delta or delta-of-delta, then a bit-level or word-level packer (Simple-8b, varbit, bit-pack), with RLE/constant shortcuts. **Floats:** Gorilla XOR, still the most common, though analytic engines are moving to **ALP** (DuckDB default since 2024, Parquet encoding #10 in 2026). **Integers:** zigzag + delta + Simple-8b/bit-pack. **Strings:** dictionary, then Snappy/LZ4/zstd. **Backend:** an optional general-purpose pass (zstd or LZ4). Two outliers stand out. **VictoriaMetrics** converts floats to decimal integers, then applies delta + zstd. It is the closest production analogue of ALP, and claims 0.4 bytes/point. **ClickHouse** vendor tests found plain ZSTD often beats Gorilla/FPC on floats.

## Matrix
| System | Timestamps | Floats | Integers | Bool / strings | Backend | Source |
|---|---|---|---|---|---|---|
| [[prometheus-tsdb]] (XOR chunk) | first ts varint, 1st delta uvarint, then **delta-of-delta varbit** (1–68 bits) | **Gorilla XOR** varbit (1–77 bits) | (as floats) | — | none; CRC32C per chunk | [chunks.md](https://github.com/prometheus/prometheus/blob/main/tsdb/docs/format/chunks.md) |
| Prometheus XOR2 (main-branch docs, 2026) | joint control prefix for dod plus "value changed"; byte-aligned 13/20-bit dod forms | XOR, plus stale-NaN marker | — | — | none | same |
| Prometheus native histograms | dod | sum: XOR; counts/buckets: delta-of-delta ints | — | — | none | same |
| InfluxDB TSM (1.x/2.x) | delta, ÷ common divisor; RLE if all equal; else **Simple-8b**; raw if too large | **Gorilla XOR** (values only) | **zigzag → Simple-8b**, RLE if equal, raw fallback | bool 1 bit; strings **Snappy** | — | [InfluxDB docs](https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/) |
| [[timescaledb]] | **delta-of-delta + Simple-8b (64-bit variant) + RLE** | **Gorilla-style XOR**; reverse-decodable | delta-of-delta + Simple-8b + RLE | dictionary (+LZ); other types LZ array | — | [Timescale blog](https://www.tigerdata.com/blog/time-series-compression-algorithms-explained) (vendor; "90%+" savings claim) |
| [[victoriametrics]] | int64 path: Const / DeltaConst / NearestDelta2 (dod) | **float → decimal int64** (lib/decimal), then **NearestDelta** (gauges) or **NearestDelta2** (counters); `precisionBits` 1–64, 64 = lossless | same | — | **zstd** if buffer ≥ 128 B and saves ≥ 10% | [encoding.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/master/lib/encoding/encoding.go); "0.4 bytes" avg datapoint on disk ([case studies](https://docs.victoriametrics.com/victoriametrics/casestudies), vendor) |
| [[apache-iotdb]] | default **TS_2DIFF** | default **GORILLA**; also CHIMP, SPRINTZ, RLBE, RLE, TS_2DIFF (2 decimals default for float with RLE/2DIFF) | default TS_2DIFF; ZIGZAG, SPRINTZ, RLBE, RLE | BOOLEAN RLE; TEXT PLAIN or DICTIONARY | **LZ4 default**; Snappy, GZIP, ZSTD, LZMA2 | [IoTDB docs](https://iotdb.apache.org/UserGuide/latest/Technical-Insider/Encoding-and-Compression.html) |
| [[clickhouse]] | `DoubleDelta` (Gorilla ts algorithm on 64-bit; 5-bit prefixes for 32-bit) or `Delta`, chained with ZSTD | `Gorilla`, `FPC(level 1–28, default 12)` | `T64` (64×64 bit transpose, crop unused bits), `GCD`, `Delta` | LowCardinality (dict) | **ZSTD(1)** default codec; LZ4 for parts < 100 MiB; LZ4HC | [codec docs](https://clickhouse.com/docs/reference/statements/create/table/codec) |
| [[questdb]] | native: uncompressed columns | uncompressed | uncompressed | — | **ZFS lz4** recommended; Parquet partitions default **lz4_raw**, zstd option (level 1–22, default 9) | [ZFS](https://questdb.com/docs/deployment/compression-zfs/), [Parquet](https://questdb.com/docs/concepts/parquet/) |
| [[duckdb]] | bit-packing with FOR (and delta variants), RLE, constant | **ALP / ALP-RD** (since v0.10; replaced Chimp & Patas) | bit-packing, FOR, RLE, dictionary | dictionary, **FSST** | none (lightweight only); per-segment analyse phase picks a scheme | [DuckDB 2022](https://duckdb.org/2022/10/28/lightweight-compression.html), [0.10](https://duckdb.org/2024/02/13/announcing-duckdb-0100.html) |
| [[parquet]] | DELTA_BINARY_PACKED (blocks of 128·k, miniblocks ≥ 32, zigzag ULEB128 min-delta) | **BYTE_STREAM_SPLIT**; **ALP (=10, preview)** | DELTA_BINARY_PACKED, RLE_DICTIONARY, BYTE_STREAM_SPLIT | RLE/bit-pack hybrid; DELTA_(LENGTH_)BYTE_ARRAY | Snappy / zstd / LZ4_RAW / gzip | [spec](https://parquet.apache.org/docs/file-format/data-pages/encodings/) |
| Vortex (columnar format) | FastLanes Delta / BitPacked | ALP | FastLanes | FSST | BtrBlocks-style sampling cascade | [GitHub](https://github.com/spiraldb/vortex) |

## Observations
1. **Gorilla is the lowest common denominator** (Prometheus, TSM, Timescale, IoTDB, ClickHouse), because it streams, is simple, and is "good enough" for monitoring data with many repeats.
2. **Analytic engines left XOR behind.** DuckDB measured ALP at 184 MB vs Patas 275 MB, with 4× faster queries ([DuckDB 0.10](https://duckdb.org/2024/02/13/announcing-duckdb-0100.html)). Parquet standardised ALP in Jan 2026 ([commit](https://mail-archive.com/commits@parquet.apache.org/msg04050.html)).
3. **The decimal insight reached production independently**: VictoriaMetrics (decimal int64), Pco FloatMult, ALP, IoTDB's precision-limited TS_2DIFF/RLE for floats.
4. **"Delta + zstd" is the pragmatic default in OLAP.** ClickHouse's own tests: `Delta/DoubleDelta + ZSTD` on dates and `T64 + ZSTD` on ints win, while Gorilla and FPC *lose* to ZSTD on float lat/lon ([blog](https://clickhouse.com/blog/optimize-clickhouse-codecs-compression-schema), vendor).
5. **Edge-oriented systems keep compression cheap.** IoTDB defaults to LZ4 over the encodings. QuestDB pushes compression to the filesystem.
6. **Chunk/block sizes:** Prometheus chunks hold ≤ 120 samples by convention (not stated in the format doc), TSM blocks ≤ 1000 points by default (not stated in the page fetched), DuckDB row groups 120k rows with 64k-row segments, Parquet pages ~1 MB. See [[block-size-tradeoffs]].

> **Open:** Prometheus "XOR2" appears in main-branch format docs (2026). Its release status and measured gains were not verified.

## Relevance to a lightweight TSDB
- Match the industry baseline (delta-of-delta timestamps, Gorilla/Chimp head chunk), then **beat it at block-seal time with ALP + FastLanes bit-packing**, as DuckDB does. See [[compression-landscape]] for the concrete stack.
- Copy VictoriaMetrics' **"try zstd, keep it only if it saves ≥ 10%"** rule, and its Const/DeltaConst shortcuts.

## See also
[[compression-landscape]] · [[gorilla-xor-compression]] · [[timestamp-compression]] · [[alp-compression]] · [[integer-encodings]] · [[general-purpose-compressors]] · [[byte-stream-split]]

## References
All URLs inline in the matrix.
