# Wiki log

Append-only. Format: `## [YYYY-MM-DD] <ingest|query|lint|synthesis> | <subject>` followed by bullets.

## [2026-12-28] setup | Wiki created
- Created the schema (`wiki/CLAUDE.md`), the layout (`sources/ concepts/ systems/ synthesis/`) and `tools/lint.py`.

## [2026-12-28] ingest | Siow et al. 2018, TritanDB (paper/1801.07947v1.pdf)
- Read all 36 pages. Created [[siow-2018-tritandb]], [[tritandb]], [[iot-data-characteristics]], [[timestamp-compression]], [[gorilla-xor-compression]], [[trtable]], [[quantum-reordering-buffer]], [[block-size-tradeoffs]], [[map-match-operate]], [[disruptor-ingest-pipeline]] and [[unevenly-spaced-time-series]].
- Compared the paper with the repo code: [[tritandb-code-map]]. Gaps: no Delta-RLE-Rice, the QRB flush is stubbed, the index has no min/max, there is no journaler, and SMA is a stub.

## [2026-12-28] ingest | Systems engineering, edge stores and benchmarking (research agent)
- Sources: [[crotty-2022-mmap]], [[rebello-2020-fsync]], [[fsyncgate-2018]], [[jasny-2025-io-uring]], [[khelifati-2023-tsm-bench]], [[tsbs]], [[mostafa-2022-scits]], [[liu-2019-iotdb-benchmark]], [[clickbench]].
- Concepts: [[write-ahead-log]], [[fsync-and-durability]], [[mmap-pitfalls]], [[io-uring]], [[flash-and-sd-card-wear]], [[ring-buffer-ingestion]], [[ingestion-protocols]], [[implementation-language-choice]], [[edge-cloud-sync]], [[deterministic-simulation-testing]], [[retention-and-ttl]], [[benchmarking-methodology]], [[tsdb-operations]].
- Systems: [[duckdb]], [[sqlite-timeseries]], [[reductstore]], [[litestream]], [[greptimedb-edge]], [[timeplus-proton]], [[chdb]], [[edgex-foundry]].
- Synthesis: [[lightweight-systems-landscape]] (recommends Rust, pread + bounded cache, group-commit WAL, panic on fsync error, LP + remote write first, DST, benchmarks on Pi hardware).
- Indexed 2026-12-28.

## [2026-12-28] ingest | Storage engines and on-disk layout, 2018–2026 (research agent)
- Sources: [[kang-2022-iotdb-separation]] (ICDE 2022, not VLDB), [[adams-2020-monarch]], [[pelkonen-2015-gorilla]], [[zhao-2024-tsfile]], [[wang-2023-iotdb]], [[wang-2021-heracles]], [[kong-2027-promtcs]] (FAST'27 prepub), [[pace-2025-lance]]. Added a "Storage-engine details" section to [[andersen-2016-btrdb]].
- Systems: [[prometheus-tsdb]], [[influxdb-3]] (incl. TSM history), [[apache-iotdb]], [[questdb]], [[victoriametrics]], [[timescaledb]], [[clickhouse]], [[btrdb]], [[akumuli]], [[tdengine]], [[greptimedb]], [[m3db]], [[monarch]], [[gorilla-beringei]].
- Concepts: [[lsm-tree]], [[out-of-order-ingestion]], [[time-partitioning]], [[parquet]], [[columnar-file-formats]], [[object-storage-tiering]], [[head-block-and-wal]].
- Synthesis: [[storage-engine-landscape]] (comparison table, TrTables right/missed, recommended "TrTable-2" design: WAL + per-series compressed head + day partitions with shared segment files + late-data overlays + fold at partition close + Parquet/object-store tiering).
- Indexed 2026-12-28.

## [2026-12-28] ingest | Time-series compression, 2015–2026 (research agent)
- Sources: [[liakos-2022-chimp]], [[li-2023-elf]], [[afroozeh-2024-alp]], [[afroozeh-2023-fastlanes]], [[loncaric-2025-pcodec]], [[blalock-2018-sprintz]], [[liu-2021-buff]], [[kitsios-2023-sim-piece]], [[chen-2024-fcbench]], [[hishida-2025-beyond-compression]], [[matt-2025-ts-compression-study]], [[lv-2026-dexor]], [[lemire-2015-simd-integer]].
- Concepts: [[chimp-compression]], [[elf-compression]], [[alp-compression]], [[fastlanes]], [[integer-encodings]], [[pcodec]], [[sprintz]], [[buff-compression]], [[lossy-compression]], [[general-purpose-compressors]], [[byte-stream-split]], [[camel-and-decimal-xor]].
- Synthesis: [[compression-landscape]], [[industry-codec-matrix]]. Recommendation: ALP floats + FastLanes delta/FOR integers for sealed blocks; ΔΔ + Gorilla/Chimp in the head.
- Open conflicts: DeXOR's Java ALP numbers (52.97 bits/value) vs the ALP paper (21.7); Elf vs zstd depends on block size.

## [2026-12-28] ingest | Indexing, query processing and analytics (research agent)
- Sources: [[jugel-2014-m4]], [[rui-2024-m4-lsm]], [[eckner-unevenly-spaced]], [[ferragina-2020-pgm-index]], [[galakatos-2019-fiting-tree]], [[ding-2023-learned-index-sensors]], [[moerkotte-1998-sma]], [[lemire-2016-roaring]], [[masson-2019-ddsketch]], [[dunning-2019-t-digest]], [[andersen-2016-btrdb]], [[abadi-2006-compressed-execution]], [[pedreira-2022-velox]], [[van-der-donckt-2023-minmaxlttb]].
- Concepts: [[inverted-index]], [[roaring-bitmaps]], [[high-cardinality]], [[zone-maps]], [[aggregate-trees]], [[learned-indexes]], [[downsampling-and-rollups]], [[m4-aggregation]], [[sketches]], [[vectorized-execution]], [[query-on-compressed-data]], [[time-series-sql-extensions]], [[promql]], [[semantic-iot-models]], [[in-database-forecasting]], [[continuous-queries]], [[time-weighted-aggregation]].
- Synthesis: [[query-and-indexing-landscape]].
- To re-check: the Eckner PDF could not be fetched (TLS error), so [[eckner-unevenly-spaced]] relies on secondary sources.

## [2026-12-28] synthesis | Blueprint
- Wrote [[lightweight-tsdb-blueprint]], which pulls together the four landscape pages: Rust, a CRC group-commit WAL, a time-window QRB plus a late-data path, day partitions with shared segments, columnar blocks with shared timestamps, ALP/FastLanes, summary-first vectorized execution, and SQL + PromQL subset + optional SPARQL. Roadmap P0–P5 and 7 open decisions.
- Generated `index.md` with `tools/build_index.py`.

## [2026-12-28] lint | First pass
- 135 pages; 0 broken links, 0 orphans, 0 frontmatter problems, all indexed.
- Research targets next: measure codecs on ARM (P0), SD-card fsync latency, and re-read Eckner from the original source.

## [2026-12-28] query | "What's the best wire format for querying?"
- The wiki only had one line on this (in [[ingestion-protocols]]), so a research agent filled the gap.
- Sources: [[raasveldt-2017-client-protocols]], [[wang-2022-connectorx]].
- Concepts: [[query-wire-formats]], [[arrow-flight]], [[postgres-wire-protocol]], [[prometheus-query-api]].
- Synthesis: [[query-wire-format-recommendation]]. Added "Query interface" sections to the prometheus-tsdb, influxdb-3, clickhouse, questdb, greptimedb, victoriametrics and duckdb pages.
- Answer: no single best format. Prometheus JSON API + an HTTP SQL endpoint (json/jsonl/csv/Arrow IPC stream, ~1 MB batches) in P1; PG wire, compressed Arrow and raw-block sync in P2; Flight SQL on cloud in P3. Folded into [[lightweight-tsdb-blueprint]] §6.
- Open: no official Prometheus protobuf query format verified; most Flight numbers are vendor-run; need to measure JSON vs Arrow encode cost on a Pi; raw-chunk remote-read needs Gorilla-compatible blocks, which conflicts with ALP.

## [2026-12-28] synthesis | Rebuild plan
- Owner's decisions: **Rust**, **replace the legacy code** (Kotlin moves to `legacy/` as the reference implementation), **embedded library first**.
- Wrote [[rebuild-plan]]: an engineering charter, the workspace layout, an embedded API sketch, milestones M0–M7 each with a gate, open decisions mapped to the milestone that settles each, risks, and the first four PRs.

## [2026-12-28] build | Rebuild M0 started (branch rebuild/m0)
- The Kotlin code moved to `legacy/`. Added the Cargo workspace, a pinned toolchain, CI (fmt, clippy, test on Linux and macOS, and cross tests for x86_64, aarch64 and armv7 musl) and `DEPENDENCIES.md` (zero deps).
- `crates/tritan-codec`: bit I/O, ΔΔ (TritanDB buckets), Gorilla, and a byte-exact legacy flat-chunk writer, reader and `.idx` reader. The Kotlin golden-file workflow is written but not yet run, because there is no JVM or Docker locally.
- Porting found six legacy bugs; they are recorded in [[tritandb-code-map]].

## [2026-12-28] decision | Apache-2.0; no legacy baseline; state-of-the-art codecs
- Owner's decisions: Apache-2.0 license; no replication of the legacy code or legacy baseline (benchmarks target today's leading TSDBs); state-of-the-art algorithms; complete wire formats. [[rebuild-plan]] is updated.
- Removed `legacy/`, the byte-exact legacy port, the golden-file workflow and Gorilla from the branch.
- `tritan-codec` now has ALP + ALP-RD, FOR / delta + FOR with FastLanes-layout bit-packing, Chimp and ΔΔ. Fixed two decoder bugs (a failed 64-bit read half-advanced the reader; the float decoder mutated state before a read succeeded).
- Verified by 26 unit and randomized tests, a 60k-iteration stress run (release) and a 6k-iteration run with overflow checks (debug), with no failures.

## [2026-12-28] build | M2 block format complete (`tritan-format`)
- Block, segment, per-segment index (`seg-N.tix`, which replaces the single `index.idx`), manifest and LRU block cache. [[rebuild-plan]] M2 and [[lightweight-tsdb-blueprint]] §3 are updated.
- The gate passed: bit-flip detection, decoder fuzzing, torn-tail and corrupt-block skipping, index rebuild from segments alone. Fixed during testing: a float sum of only `-0.0` values summarised as `+0.0`.
- Block-size sweep on NVMe: 64 KB chosen as the default (0.877 B/value; 35 µs for a 15-minute query versus 125 µs at 256 KB). SD-card / Pi and mmap measurements are pending hardware.

## [2026-12-28] decision | Repositioned: runs anywhere, library or server
- Owner's decision: TritanDB is no longer an edge-device TSDB. It is a minimal, fast, efficient TSDB on state-of-the-art algorithms that runs anywhere on ARM or x86, as a library or a server.
- [[rebuild-plan]]: dropped the Pi, SD-card and edge/cloud-profile gates; open decisions 2 (64 KB blocks) and 5 (`pread` + LRU) are settled. README, wiki schema and CI comments are updated. Edge-oriented research pages stay as context.

## [2026-12-28] build | M3 storage core complete (`tritan-storage`, `tritan-sim`)
- Added: WAL, catalog, head buffers per series and per hour, day partitions, checkpoints through one root manifest, retention, recovery, and poisoning after write-path I/O errors. The `Io`/`Clock` boundary is in `tritan-format`. [[rebuild-plan]] M3 and [[lightweight-tsdb-blueprint]] §2 are updated.
- Deterministic simulation testing ([[deterministic-simulation-testing]]): 20k seeds and about 346k crashes, clean after two real bugs were fixed (I/O errors misreported as corruption; a directory sync skipped on reopen that could lose the whole database). Planted bugs confirm the harness catches durability mistakes, and it showed two syncs to be redundant.
- Ingest on NVMe: 0.95 M points/s with an fsync per batch, 4.3 M points/s unsynced. 8.95 B/point on disk; 72 MB of WAL replayed in 0.15 s; 5.2 MB idle RSS. Next: compress the head buffers.

## [2026-12-29] build | Compressed head buffers
- Unsealed buffers now encode every `head_chunk_rows` rows (default 1024) into a chunk with the sealed-block codecs. Head memory drops from 62 to 24 B/point at no throughput cost, or to 12 B/point with 256-row chunks at about 35% slower ingest. [[rebuild-plan]] M3 follow-ups are updated.
- ALP exponent search now uses top-5 selection with early exit, and still picks the same exponents (a test checks this). Unsynced ingest: 4.3 → 5.3 M points/s. Recovery: 0.15 → 0.10 s for 72 MB. DST passed 10k seeds.

## [2026-12-29] build | Compact WAL write records
- Rows now use delta varints for series and timestamps, varint integers, and exact short-decimal floats. WAL 72 → 21.8 B/point; unsynced ingest 5.3 → 9.4 M points/s. Tests cover edge floats (-0.0, NaN payloads, ±∞, 2^53 + 1), varint overflow and damaged records. DST passed 10k seeds. [[rebuild-plan]] M3 follow-ups are updated.

## [2026-12-29] build | Nightly DST workflow
- 4 shards × 5.5 h on fresh, disjoint seed ranges each night (`dst-nightly.yml`). `TRITAN_DST_SECONDS` bounds the run by wall time; every seed stays reproducible on its own.

## [2026-12-29] build | ALP encode tuning
- Top-5 selection with early exit, a branch-free encode loop, and candidates reused across a column's vectors (a fresh search when one of the column's vectors no longer fits them). ALP encode 96 → 406 M values/s for block columns, with the same ratio. DST passed 10k seeds. [[rebuild-plan]] is updated.

## [2026-12-29] decision+build | Last write wins, per field
- Owner's decision: duplicate (series, timestamp) writes merge field by field, and the last non-null value wins. They are merged at freeze, seal and scan time. The DST model and workload now cover rewrites (planted ordering bugs are caught at seed 0). DST passed 10k seeds; ingest speed is unchanged. [[rebuild-plan]] is updated.

## [2026-12-29] build | M4 query core and embedded API (`tritan-query`, `tritan`)
- Postings in the catalog. Aggregates answered from block summaries wherever last-write-wins merging cannot change a block. Time-series functions (`time_bucket`, M4, time-weighted average, fill, Eckner SMA/EMA, latest). Columnar results. A thread-safe `Db` handle with parallel queries. [[rebuild-plan]] M4 is updated.
- Gate: 60k random queries match the naive oracle, and planted bugs are caught. Hour-aligned resampling does no I/O. Cold 1 h queries take 12–278 µs at p50 (gate: 10 ms). Pending: DuckDB differential, x86 numbers, publishing (owner's call).

## [2026-12-29] benchmark | Sanity check against VictoriaMetrics
- Same 1.8M-point line-protocol file (`bench/`). TritanDB (embedded): 1.8M points/s, 6.4 B/point, 80 MB peak RSS. VictoriaMetrics v1.159.0 (HTTP): 0.6M points/s, 9.9 B/point, 430 MB RSS. Sanity aggregates are identical. Queries are not comparable until the M5 server exists. [[victoriametrics]] and [[rebuild-plan]] are updated.

## [2026-12-29] decision | Python and Node bindings (M5b)
- Owner's decision: in-process Python (PyO3 + maturin) then Node (napi-rs) bindings in separate crates, after the M5 server so the API has settled. Arrow results cross without copying; no hand-written C ABI until a Go or C# user asks. Until then, both languages use the M5 server APIs with existing clients. [[rebuild-plan]] gains milestone M5b.

## [2026-12-29] build | M5 server surfaces (`tritan-server`)
- Line-protocol ingest (InfluxDB v1/v2/v3), Prometheus remote write 1.0/2.0 and remote read, the Prometheus query API over PromQL, SQL with json/jsonl/csv/Arrow output, and InfluxQL on `/query`. Tables can gain fields (WAL record kind 4); DST and the query differential cover it. All protocols are hand-written; the release binary is 768 KB.
- HTTP ingest: 0.48M points/s with an fsync per commit, 0.88M with 1 s sync, against VictoriaMetrics' 0.62M. RSS during ingest (160–177 MB) is the next optimisation. TSBS, Grafana and the benchmarks wait on download approval. [[rebuild-plan]] M5 is updated.

## [2026-12-29] synthesis | Python and Node API design
- Wrote [[language-bindings-api]] from the precedents of DuckDB, sqlite3/PEP 249, QuestDB, Polars, LanceDB, DuckDB Node Neo and better-sqlite3. Arrow-first results (PyCapsule stream in Python, IPC and typed arrays in Node), SQL plus a query builder, columnar bulk writes, typed errors with a separate poisoned error, Python synchronous with the GIL released, Node Promise-based with AbortSignal. Found that no directory lock exists yet; it is now an M5 prerequisite, alongside moving the SQL and line-protocol parsers into a shared crate. Four open decisions for the owner.

## [2026-12-29] decision | Bindings API decisions
- Owner's decisions on [[language-bindings-api]]: package name `tritandb` on PyPI and npm (import `tritan`); results stay valid after `close()`; the DB-API 2.0 module and Node synchronous calls are deferred to the next bindings version. To keep DB-API cheap later, v1 gains PEP 249 parent classes for its errors and bound SQL parameters (also an M5 server item).

## [2026-12-29] build | Server ingest memory
- Each write request is now one compact batch: names and tag values are interned per request and points refer to them by id. The line-protocol parser borrows from the body. Peak RSS for the 1.8M-point HTTP load: 168 → 113–117 MB with an fsync per commit, 152 → 100 MB with 1 s sync. Unsynced ingest is about 10% faster. Shrinking each batch before queueing was tried and made it worse (about 270 MB, allocator fragmentation), so it was dropped. The release binary is 1.3 MB, not the 768 KB logged before the query surfaces were added. [[rebuild-plan]] is updated.

## [2026-12-30] benchmark | M5 gate: TSBS devops, Grafana, VictoriaMetrics
- TSBS devops (scale 100, 1 day) runs end to end. Fixes it needed: field filters in the engine, SQL and InfluxQL; delayed metric-name removal in PromQL; and selectors read through the columnar engine (`double-groupby-all` 306 → 64 ms). Grafana 13.4.1's Prometheus data source works.
- Against VictoriaMetrics v1.159.0 on the same data: identical PromQL answers; ingest 6.7M vs 5.6M values/s; peak RSS 627 vs 1,577 MB. TritanDB loses on disk (163 vs 53 MB) and on all-host aggregations (5–9×), both from fragmented, overlapping blocks of late rows. Next: day-close compaction. [[victoriametrics]] and [[rebuild-plan]] are updated.

## [2026-12-30] decision | Benchmark environment
- Owner's decision: benchmark on AWS, rented by the hour. Database host m6id.4xlarge (x86) and m6gd.4xlarge (ARM), both 64 GiB with local NVMe; a separate c6id.2xlarge load client in a cluster placement group. Spot for iteration, on-demand for anything published or gate-closing. Wrote [[benchmark-environment]] (machines, spot policy, setup, fsync baselines on NVMe and EBS gp3 for open decision 7, run protocol, teardown). [[benchmarking-methodology]]'s Pi hardware tiers are marked superseded; [[rebuild-plan]] links the new page.

## [2026-12-30] build | Day-close compaction
- Built day-close compaction, pulled forward from M6; this settles open decision 3 (yes). Closed days are rewritten into one segment of non-overlapping, k-hour-aligned blocks, merged oldest first, and swapped in by the manifest. Covered by DST and the query differential. TSBS day: 160 → 56 MB (VictoriaMetrics 53 MB), 1.7 s. Three query costs it exposed are fixed: edge-crossing blocks now take the column path, projected block reads (the cache key carries a column mask), and PromQL's mean is a compensated sum. TSBS PromQL `double-groupby-1` is 5.0 ms (17.5 before, VictoriaMetrics 2.5); `double-groupby-all` is 47 ms (64 before, VictoriaMetrics 12), limited by the 64 MB block cache. [[rebuild-plan]] and [[victoriametrics]] are updated.

## [2026-12-30] build | Compaction scheduling
- Owner approved "the library decides, the server schedules". Compaction now runs in three phases (plan, lock-free build, commit), with `Auto` and `Manual` modes in the library and a background compactor, admin endpoint and metrics in the server. It also fixes a case where k-hour alignment made some days recompact at every checkpoint. TSBS load with the compactor: 7.10M values/s, no 429s, 485 MB peak RSS, 56 MB on disk. Backfills recompact a day as it fills (3× segment writes); a per-day quiet period is the proposed fix. [[rebuild-plan]] is updated.

## [2026-12-30] build | Compaction size ratio and quiet period
- Backfills no longer recompact a day at every checkpoint. A size ratio counted in rows (each rewrite at least doubles what it rewrites) and a per-day quiet period (default 60 s, explicit requests and `close()` skip it) live in the library; the server's compactor wakes when a day turns quiet. TSBS backfill: segment writes 485 → 175 MB (112 MB without compaction), one compaction. A 16-round backfill compacts on rounds 1, 2, 4, 8 and 16. [[rebuild-plan]] is updated.

## [2026-12-30] build | Directory lock, MSRV 1.89
- `Db::open` takes an exclusive OS lock on `<dir>/LOCK` (released by the system on a crash), so a second handle or process gets `Error::Locked`. Owner's decision: raise the MSRV from 1.85 to 1.89 for `std::fs::File::try_lock` instead of adding a dependency. First of the four M5 prerequisites in [[language-bindings-api]] §6.

## [2026-12-30] build | Bindings prerequisites: tritan-sql, bound parameters, columnar writes
- Moved the SQL/InfluxQL compiler, line protocol and time helpers into a new `tritan-sql` crate (workspace version now 0.2.0, unreleased). Added bound parameters (`$1`, `$name`) as literal tokens, never re-parsed, and InfluxDB-style `params` on the server's query endpoints. Added `Writer::append_columns` for columnar bulk writes (6.4× faster buffering than `append`). Three of the four Rust prerequisites in [[language-bindings-api]] §6 are done; Arrow C Data Interface export waits on a decision about `unsafe`.

## [2026-12-30] decision | Arrow C Data Interface lives in the Python binding
- Owner's decision: zero-copy Arrow export moves into `tritan-py` (PyO3 + the `arrow` crate's FFI, binding-only), and Node uses Arrow IPC. No `unsafe` enters the core crates, so the M5 Rust prerequisites in [[language-bindings-api]] §6 are complete.

## [2026-12-30] synthesis | OTLP metrics and temporality
- Wrote [[otlp-metrics-design]]: how Prometheus, Mimir, VictoriaMetrics, GreptimeDB, Elasticsearch, ClickHouse, Datadog, New Relic and Dynatrace handle delta and cumulative temporality. Recommendation: store both as-is (no stateful conversion at ingest), temporality as a reserved tag, `start_time` as a column, temporality-aware `rate`/`increase`, OTLP over HTTP without gRPC, Prometheus-compatible naming with `target_info`, explicit histograms as wide rows. Performance: delta increase comes straight from block summaries; proposed a reset-adjusted increase summary for cumulative counters. OTLP stays in M6; [[rebuild-plan]] and [[ingestion-protocols]] link the page.

## [2026-12-30] decision | OTLP follow-ups
- Owner's decisions on [[otlp-metrics-design]]: store-as-is, temporality-aware queries, OTLP over HTTP, wide explicit histograms and user advice are accepted. gRPC comes later (a Collector now; later a feature-gated tokio listener on one thread or a hand-written synchronous HTTP/2 server). Naming: Prometheus-compatible escaping with suffixes plus `target_info` by default, with configurable translation, promotion and ignore lists. Pulled SQL `increase`/`rate` and a reset-adjusted counter summary into M5 ([[rebuild-plan]]). Added a trade-off analysis of exponential histograms (native type, fixed-scale wide rows, classic buckets, raw blobs); recommended a native histogram type shared with Prometheus native histograms, decision open.

## [2026-12-30] decision | Native histogram type
- Owner's decision: exponential histograms get a native histogram type (option A in [[otlp-metrics-design]] §4.6), shared with Prometheus native histograms, in M6 with OTLP. One scale per block (sealed when the scale changes), merged histograms as block summaries. [[rebuild-plan]] M6 is updated with its gate.

## [2026-12-30] build | Python binding, first slice (M5b)
- `crates/tritan-py` (PyO3 0.30 abi3-py310, maturin, `arrow-array` FFI), outside the Cargo workspace.
- What it covers, its departures from the design (utf8 tags, row iteration, no time column for whole-range builder aggregates) and the remaining gate items: [[language-bindings-api]] §11. [[rebuild-plan]] M5b has a progress line.
- `row_order` moved from the server into `tritan-sql`, so the server and the bindings share it.

## [2026-12-30] build | Python wheels, overhead measured (M5b)
- `python-wheels.yml` builds abi3 wheels (manylinux_2_28, musllinux_1_2, macOS arm64 and x86_64), `cp314t` free-threaded wheels and an sdist. Each one is installed and runs the test suite; nothing is published yet.
- Binding overhead against Rust ([[language-bindings-api]] §11):
  - Bulk ingest is 7–9% slower than Rust built with the same panic strategy; unwinding alone costs about 7%.
  - Queries cost about 30 µs more, plus Arrow building per row. Copying runs of rows as slices took that from 55 to 34 µs for 3,600 rows.

## [2026-12-30] synthesis | Server distribution
- Wrote [[distribution-plan]]: GitHub Releases with static musl/macOS binaries, an installer and attestations via cargo-dist; a ghcr.io scratch image; a Homebrew tap with `brew services`; `.deb`/`.rpm` with a systemd unit; an apt/yum repository built in CI; homebrew-core once notable; Debian through the Rust team (only crc32c needs a bump, from 0.6.8 to 0.6.9; seven own crates to package), synced into Ubuntu universe. Ubuntu 27.04's import freeze (2027-02-25) is too soon; target 28.04 LTS, after the on-disk format freezes. [[rebuild-plan]] links it.

## [2026-12-30] release | tritandb 0.2.1 on PyPI, crates 0.2.1
- First Python release. The tag `v0.2.1` published the 7 crates (`release.yml`), and `tritandb` to TestPyPI and then PyPI (`python.yml`), each behind an approval. A TestPyPI dry run of 0.2.0 came first.
- GitHub kept cancelling macOS arm64 jobs for lack of runners; rerunning only the cancelled jobs got each run through. CI now asks for fewer macOS jobs: superseded runs are cancelled, wheels are not built on working-branch pushes, and macOS tests one Python. [[language-bindings-api]] §11.

## [2026-12-30] build | Conformance suite (M5b)
- `conformance/`: 50 JSON cases, with runners in Rust (`cargo test`) and Python. Both pass. Node will add a third runner. [[language-bindings-api]] §11.
- `tritan-sql` took over `table_info`, the builder's output layout and the line-protocol write path from the binding and the server, so there is one copy.

## [2026-12-30] build | Lifetime, leak and thread tests (M5b)
- `crates/tritan-py/tests/test_lifetime.py`, 15 cases: writer and result lifetimes, steady memory over 800 rounds of each workload (checked against an injected leak), and 8+3 threads on one `Db`. The free-threaded case runs on CI's `cp314t` wheels. [[language-bindings-api]] §11.

## [2026-12-30] build | Node binding v1 (M5b)
- `crates/tritan-node`: a napi-rs native core plus a JS API (ESM, CJS and `.d.ts`). It passes the 50 conformance cases and 24 API tests. Strings cross the boundary dictionary-encoded. Overhead: ingest 5.92 M rows/s (Rust 7.36), a raw 1 h query about 200 µs (Rust 50). [[language-bindings-api]] §12.
- `tritan-sql::handle` now holds the one-handle-per-directory registry, used by both bindings. The server can return a result as an in-memory Arrow IPC stream.

## [2026-12-31] build | Node leak tests and npm packages (M5b)
- `test/lifetime.test.mjs`: lifetimes, plus steady RSS over 800 rounds of each workload. Calibrated: a clean loop grew 0.3 MB; an injected leak of one result per round grew 242 MB.
- `node-packages.yml`: platform addons for glibc 2.28+ (manylinux images), musl and macOS, packed with `scripts/package.mjs`. The suite runs against the installed tarballs. Nothing is published. Ingest is now 6.15 M rows/s after a single-pass column conversion. [[language-bindings-api]] §12.

## [2026-12-31] build | Type checks and a Node zero-copy test (M5b)
- CI now type-checks both bindings: `tsc --strict` on `index.d.ts` against `examples/quickstart.mts`, and `mypy --strict` on the Python stubs against `examples/quickstart.py`. Both examples also run.
- Node gains a zero-copy test: result columns reach JavaScript in the buffers Rust built. Mutation check: handing JavaScript a copy fails it. [[language-bindings-api]] §12.

## [2026-12-31] release | 0.2.2: tritandb on npm; M5b done
- Released 0.2.2 on crates.io, PyPI and npm. npm: `tritandb` and six `@tritandb/<platform>` packages. 0.2.1 was published by hand to create the packages; 0.2.2 came from CI by trusted publishing, with provenance. Token publishing is now disallowed on the packages.
- CI found a race before the release: a connect racing a close of the same directory failed with `Locked`. Fixed in `tritan-sql::handle`, with a Rust test that fails on the old code.
- The v0.2.2 tag's npm run only did a dry run (a GitHub expression bug); `npm.yml` was fixed and 0.2.2 published from `master` by hand-started run. M5b's gate is met for both bindings. [[language-bindings-api]] §12, [[rebuild-plan]].

## [2026-12-31] build | Server distribution for 0.2.3
- Took over the distribution work from another session: cargo-dist builds `tritan-server` for Linux musl (x86_64, aarch64, armv7) and macOS (arm64, x86_64) with a shell installer and attestations; `after-release.yml` publishes a Homebrew formula and a ghcr.io image. The crates.io workflow is now `crates.yml`. Checked locally: dist config and workflow agree, the macOS arm64 archive runs. [[distribution-plan]].

## [2026-12-31] benchmark | First AWS campaign (x86 spot pilot)
- TSBS devops on m6id.4xlarge, run with `bench/aws/tsbs-devops.sh`. The release musl `tritan-server` loads at 2.77M values/s against 4.32M for a glibc build of the same commit, and heavy queries take about twice as long: musl's allocator is the bottleneck. VictoriaMetrics: 3.80M/s, much faster on wide group-bys, 4–8× the memory. [[benchmark-environment]] §7, [[victoriametrics]].

## [2026-12-31] benchmark | Allocator A/B: mimalloc adopted
- Four builds of `perf/mimalloc` on one m6id.4xlarge, two rounds each. musl + mimalloc loads 4.42M values/s against 2.80M for musl's malloc (the 0.2.3 release) and halves heavy-query times; glibc + mimalloc reaches 5.41M. mimalloc becomes the server's allocator in 0.2.4. [[benchmark-environment]] §7.

## [2026-12-31] benchmark | Query work: ahead of VictoriaMetrics on double-groupby-all
- Branch `perf/query`: parallel series scan sized by work, sharded block cache, columnar PromQL samples, parallel JSON output. TSBS devops on m6id.4xlarge: double-groupby-all 83 → 12 ms (VictoriaMetrics 15 ms), double-groupby-5 34 → 7.7 ms (7.7); load and memory unchanged. Bench driver gained `PROFILE` (perf) and `+cacheN` systems. [[benchmark-environment]] §7.
- Lesson: never edit the driver script while it runs (bash reads it by offset; one campaign died of it).
- Later: `Db::query_map` fuses scan, conversion and windows; every TSBS devops query type is now at or ahead of VictoriaMetrics (double-groupby-all 10 ms against 13.7). [[benchmark-environment]] §7.

## [2027-01-01] build | OTLP metrics ingest (M6, branch feat/otlp)
- `POST /v1/metrics` (protobuf and JSON) with Prometheus naming, `job`/`instance`/`target_info`, both temporalities stored as sent, and delta-aware `rate`/`increase`/`irate`. Explicit histograms are one wide row per point, read in PromQL as `_bucket{le}`. Exponential histograms are refused through partial success. [[otlp-metrics-design]] §7.
- Measured: per point, OTLP ingest (3.3M values/s) keeps pace with line protocol at one value per line (2.7M). Mutation check: turning off the delta dispatch fails both delta tests.
- End to end: an OpenTelemetry Collector sent host metrics as cumulative (protobuf) and delta (JSON) copies for an hour. Delta sums equal the exact cumulative change over every window; PromQL `rate` and `histogram_quantile` agree except where Prometheus' extrapolation of the cumulative copy meets bursty data. `bench/otel/run.sh`. [[otlp-metrics-design]] §7.

## [2027-01-01] build | SQL increase/rate and block format 2
- `increase(field)` and `rate(field)` in SQL, the query builder and both bindings; delta series are summed. Numeric block summaries gain the reset-adjusted increase (format 2; version 1 still reads, and counters decode it). Fused into the summary loop it costs 2–3% of write throughput, so every numeric field gets it. Tests: summary property tests, the differential oracle, a 0.2.5 fixture database, and mutation checks of each piece. [[rebuild-plan]] M5.

## [2027-01-01] build | Native histograms, stage 1: a histogram column type
- Option A, chosen on measurements: wide rows store every row densely, so throughput fell from 465k to 95k points/s as a table widened from 40 to 320 fields. The new `Histogram` column (block format 2, WAL tag 6) takes 40 B/row for a 40-bucket cumulative stream, against 91 for wide float rows. Bucket counts are differences from the previous row's, so a scale change needs no new block. Summaries are fixed-size (totals, reset-adjusted increases, ends, extremes). [[otlp-metrics-design]] §7.

## [2027-01-01] build | Native histograms, stage 2: ingest
- OTLP exponential histograms and Prometheus native histograms (remote write 1.0 and 2.0) are stored as histogram values; field numbers checked against Prometheus' `prompb` protos. Histograms that cannot be stored exactly (custom buckets, fractional float counts) are skipped and counted, not fatal. [[otlp-metrics-design]] §7.

## [2027-01-01] build | Native histograms, stage 3: PromQL
- `histogram_quantile`, `histogram_count`, `histogram_sum`, `histogram_avg` and `histogram_fraction` over native histograms, with `rate`/`increase` (delta and cumulative, exact resets) and `sum` by group; histogram results in Prometheus' JSON form. Delta, cumulative and restarted copies agree exactly. SQL functions over histograms are next. [[otlp-metrics-design]] §7.

## [2027-01-01] build | Native histograms, stage 4: remaining functions
- PromQL `histogram_stddev`/`stdvar`, `irate`, `avg`, scalar `*`/`/`, and `+`/`-` between histogram series. SQL/builder/binding aggregates `histogram_count`/`sum`/`avg`/`quantile(q, f)`/`fraction(lo, hi, f)`, delta- and reset-aware. Query-time histogram math moved to `tritan-format` so both share it. Mutation checks of the reset rules fail the new test. [[otlp-metrics-design]] §7.
- Collector check with exponential histograms (the Collector's own telemetry through a view): SQL per-minute histogram aggregates identical between delta and cumulative copies over 38 minutes; PromQL within extrapolation. [[otlp-metrics-design]] §7.

## [2027-01-01] build | 0.3.1: remote read histograms, histogram writes in the bindings
- Remote read returns native histograms. Python and Node `Writer.append` take histogram values (dict/object or JSON text, as queries return them); shared parser in `tritan-sql`, which now holds the JSON reader. Columnar and Arrow histogram writes too, via `ColumnSlice::Histogram` (now `#[non_exhaustive]`; an accepted API break). [[otlp-metrics-design]] §7.
