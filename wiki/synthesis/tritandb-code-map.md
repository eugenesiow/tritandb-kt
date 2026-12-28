---
title: TritanDB paper ↔ code map (what is implemented)
type: synthesis
tags: [tritandb, code, gap-analysis]
sources: [siow-2018-tritandb]
updated: 2026-12-28
---

# TritanDB paper ↔ code map

**TL;DR.** This repo (`tritandb-kt`, about 3.5k lines of Kotlin, Kotlin 1.1.3, Gradle) implements the **compression and block format** (ΔΔ timestamps and per-column Gorilla in row-interleaved "flat chunks" with a `.idx` block index), a **SPARQL→operator** path on Jena, and a **ZeroMQ server**. Several components in the paper are **missing or stubbed**: Delta-RLE-Rice, the QRB→memtable flush, min/max in the block index, the journaler, SMA, and multi-file TrTable management. Use this page to see what can be reused when building a successor.

| Paper component | Code | Status |
|---|---|---|
| ΔΔ timestamp codec | `src/main/kotlin/com/tritandb/engine/tsc/CompressorFlatChunk.kt` (`compressTimestamp`) | ✅ Implemented. Buckets 1 / 2+7 / 3+24 / 4+32 / 4+64 bits. One code comment mislabels the `110` prefix as `1110`. |
| Delta-RLE-Rice timestamps | — | ❌ Missing. The paper chooses it for second-precision data. |
| Delta-RLE-LEB128 | — | ❌ Missing (it was only a benchmark baseline) |
| Gorilla XOR values | `CompressorFlatChunk.kt` (`compressValues`, `write{Existing,New}LeadingRow`) | ✅ Per-column window state. Columns interleaved row by row in one bitstream. |
| FPC / BTrDB ΔΔ value codecs | — | ❌ Benchmark baselines only |
| TP blocks (`b_size`) | `CompressorFlatChunk(…, chunkSize)`; `MAX_BYTES` | ✅ Size-capped. A new block repeats the full first row. |
| Block index | `<file>.idx`: `(ts:8B, size:4B, count:4B, mean[col]:8B…)` + sentinel | ⚠️ Partial. Stores a **running mean** (the field is misnamed `aggrSum`). **No min or max**, unlike the paper. |
| Decompression / range read | `tsc/DecompressorFlatChunk.kt` (`readRange`, `readAggr`), `tsc/DecompressorTreeChunk.kt` | ✅ |
| Quantum re-ordering buffer | `tsc/QRB.kt` | ⚠️ Sorts and splits, but the **memtable flush is commented out**, `min` is never set, and there is no late-point rejection |
| Memtable | — | ❌ Not separate from the compressor's in-memory block |
| TrTable lifecycle (multi-file, per-series) | `server/ZmqServer.kt` (`GetCompressor`, `CreateMetadata`) | ⚠️ Minimal: one compressor per series name |
| ZeroMQ Router/Dealer broker | `server/ZmqServer.kt`, `server/ZmqReqRepServer.kt`, `StartServer.kt`, `StartReqRepServer.kt` | ✅ |
| Disruptor ring buffer | `tsc/testDisruptor.kt`, `tsc/data/DisruptorEvent.kt` | ⚠️ Experimental |
| Journaler (WAL) | — | ❌ Missing |
| Protobuf messages | `protobuf/EventProtos.proto`, `tsc/data/EventProtos.kt` | ✅ |
| Map-match-operate (SPARQL) | `query/engine/SparqlOpVisitor.kt`, `QueryExecutor.kt`, `QueryIter*Alt.kt`, `Meta.kt` | ✅ BGP, filter (time range), extend, join, union, project, group/aggr |
| Operators | `query/op/{TrOp,RangeFlatChunk,Distinct,Limit}.kt` | ✅ range scan, avg aggregate, distinct, limit |
| `m_map` model example | `models/shelburne.ttl` | ✅ |
| SMA (Eckner) | `experimental/op/SMA.kt` | ❌ Stub that passes rows through |
| Seasonal ARIMA | `experimental/analytics/ArimaModel.kt` | ⚠️ Experimental |
| Tests | `src/test/kotlin/com/tritandb/engine/CompressorMainTest.kt` | ⚠️ A single test |

## Toolchain status
- Kotlin 1.1.3, `kotlinx-coroutines 0.16` (experimental `buildIterator`), Gradle `compile` configurations, JUnit 5 M4 and Spek 1. All of these are **2017-era and will not build on a modern JDK or Gradle without upgrades**.
- `jeromq 0.4.0`, `jena 3.3.0`, `disruptor 3.3.6`, `protobuf 3.3.0`.

## Reuse verdict
- **Reusable as a reference:** the ΔΔ and Gorilla bit-level codecs (`util/Bit*`, `CompressorFlatChunk`), the block index idea, and the SPARQL visitor structure.
- **Rewrite:** the storage lifecycle (WAL, head, partitions, compaction), the columnar block layout, the server and protocols, and the build. See [[lightweight-tsdb-blueprint]] and [[implementation-language-choice]].

## See also
[[tritandb]] · [[siow-2018-tritandb]] · [[lightweight-tsdb-blueprint]]
