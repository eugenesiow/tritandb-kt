---
title: Inverted index for series selection (postings lists)
type: concept
tags: [indexing, series-index, tags, labels, prometheus, postings]
sources: [https://ganeshvernekar.com/blog/prometheus-tsdb-persistent-block-and-its-index/, https://ganeshvernekar.com/blog/prometheus-tsdb-queries/, https://docs.victoriametrics.com/victoriametrics/faq/]
updated: 2026-12-28
---

# Inverted index for series selection

**TL;DR.** In a multi-series TSDB the first question in any query is *which series match these tag predicates?* The standard answer, popularised by Prometheus TSDB v2 (2017), is a search-engine style **inverted index**. Each series is a "document", each `label=value` pair is a "term", and each term maps to a **sorted postings list of series IDs**. A conjunctive selector then becomes a sorted-list intersection. For a lightweight TSDB this is the right series index: it is small, append-friendly, and immutable per block. It needs only a sorted string table plus a sorted ID list per term. It replaces TritanDB's "one file per series, looked up by name" approach, which cannot answer `WHERE site='A' AND type='temp'`.

## Prometheus TSDB index layout (per 2 h block)
| Section | Content | Why |
|---|---|---|
| Symbol table | Sorted, deduplicated strings; referenced by byte offset | Each label string is stored once |
| Series | Sorted by label set, 16-byte aligned, so `id = offset/16`. Holds label refs and chunk metas `(mint, maxt-mint, ref)` | A series ID is an O(1) seek. Chunk time bounds allow time pruning **without touching chunk data** |
| Postings | For each label pair, a sorted list of series IDs | The inverted lists |
| Postings offset table | `(name, value) → offset`, sorted, binary-searchable | Term lookup. All values of a name are contiguous |
| TOC | The last 52 bytes, holding section offsets | Single entry point; file is mmap-able |

Source: [Vernekar, persistent block and index](https://ganeshvernekar.com/blog/prometheus-tsdb-persistent-block-and-its-index/). The legacy "label index" section is still written but not read.

## Query evaluation
From [Vernekar, TSDB queries](https://ganeshvernekar.com/blog/prometheus-tsdb-queries/):
1. `a="b"`: a binary search in the offset table, which yields one postings list.
2. `a=~"re"`: scan all values of `a`, test the regex, then **union** the matching lists.
3. `!=` and `!~`: evaluate the positive form and **subtract** it at the end. At least one positive matcher is required, because the complement could be huge.
4. AND all matchers by intersecting lazily over mmapped lists. For each result ID, read the series entry and keep only chunks overlapping `[mint, maxt]`.
5. Series come back sorted by label set. Multiple blocks are N-way merged.

## Variants in industry
- **VictoriaMetrics `indexdb`.** A mergeset (LSM-like) of `tag → metricIDs` entries, plus **per-day** `(date, tag) → metricIDs` entries. A query covering a few days touches only those days' index, which bounds the cost of **churn**. The trade-off is that the index grows even when the series set is stable, and in Kubernetes deployments it can be up to 2× the data size ([VM FAQ](https://docs.victoriametrics.com/victoriametrics/faq/); [per-day index commit](https://forge.k3s.fr/github-mirrors/VictoriaMetrics/src/branch/master/lib/storage/index_db.go)).
- **InfluxDB 1.x/2.x TSI.** A disk-based inverted index (LSM of index files). It is dropped in InfluxDB 3, which instead sorts Parquet by series key and prunes using file and row-group statistics plus a catalog. See [[influxdb-3]] and [[high-cardinality]].
- **Bitmap postings.** Using [[roaring-bitmaps]] instead of sorted `u32` lists is common in OLAP and search engines (Druid, Lucene filters, Pilosa). Prometheus keeps plain sorted lists, varint- or bit-packed.

## Design notes for a lightweight TSDB
- IoT data is **flat and wide** with few tags ([[iot-data-characteristics]]). Series counts per device are therefore 10²–10⁵, not 10⁸. A sorted in-memory map `term → sorted IntArray` plus an immutable on-disk copy per partition is enough.
- Make the series ID **dense and per-partition**, so postings are compact and can switch to bitmaps when dense.
- Store **chunk or block time bounds in the series entry** (as Prometheus does). Time pruning then happens in the index, before any chunk is touched. This is TritanDB's block index generalised.
- Intern tag strings (symbol table). On a Pi, strings dominate index RAM.

## Relevance to a lightweight TSDB
**Adopt.** A Prometheus-style immutable inverted index per time partition: symbol table, series table holding per-block metadata, and sorted postings. Use Roaring containers only when lists are dense. **Avoid** a global mutable index, because it grows with churn. Partition the index by time (per block or per day), as both Prometheus and VictoriaMetrics do.

## See also
[[roaring-bitmaps]] · [[high-cardinality]] · [[zone-maps]] · [[prometheus-tsdb]] · [[influxdb-3]] · [[query-and-indexing-landscape]] · [[map-match-operate]]

## References
- Prometheus index format: https://ganeshvernekar.com/blog/prometheus-tsdb-persistent-block-and-its-index/
- Prometheus query path: https://ganeshvernekar.com/blog/prometheus-tsdb-queries/
- Index format spec: https://github.com/prometheus/prometheus/blob/main/tsdb/docs/format/index.md
- VictoriaMetrics FAQ (indexdb, per-day index): https://docs.victoriametrics.com/victoriametrics/faq/
