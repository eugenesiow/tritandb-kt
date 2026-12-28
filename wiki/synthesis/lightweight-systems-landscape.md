---
title: "Lightweight TSDB systems blueprint: language, I/O, durability, ingestion, footprint, testing, benchmarks"
type: synthesis
tags: [synthesis, blueprint, edge, raspberry-pi, language, durability, io, ingestion, testing, benchmarking]
sources: [siow-2018-tritandb, crotty-2022-mmap, rebello-2020-fsync, fsyncgate-2018, jasny-2025-io-uring, khelifati-2023-tsm-bench, tsbs, mostafa-2022-scits, liu-2019-iotdb-benchmark, clickbench]
updated: 2026-12-28
---

# Lightweight TSDB: the systems-engineering blueprint

**TL;DR.** For a TSDB that runs on a Raspberry Pi and scales in the cloud, the recommended stack is: **Rust**, built as musl static binaries for armv7, aarch64 and x86_64. Use **explicit positional I/O** (`pread`/`pwrite`) with a bounded block cache. There is no mmap on the write path, and io_uring is an opt-in cloud backend. Use a **LevelDB-style CRC-framed WAL with group commit** from a **single writer thread**, **panic on fsync error**, and immutable time-partitioned blocks written with temp + fsync + rename. Ingest **InfluxDB line protocol and Prometheus remote write first**, then OTLP and MQTT, with Arrow IPC for bulk and results. Ship sealed blocks to S3 for edge-to-cloud sync. Test with **deterministic simulation** from day one. Benchmark **on Pi hardware** with TSBS plus TSM-Bench/SciTSv2-style workloads and resource metrics (RSS, CPU, bytes written, energy). Staying on Kotlin/JVM is viable only with heavy discipline and a GraalVM native build; it is not the best path to "very lightweight".

## 1. What TritanDB got right, and what to change
| TritanDB (2018; [[siow-2018-tritandb]], [[tritandb]]) | Keep / change | Why |
|---|---|---|
| Single-writer Disruptor ring, pre-allocated ([[disruptor-ingest-pipeline]]) | **Keep the principle**; use a bounded MPSC queue with natural batching ([[ring-buffer-ingestion]]) | The single-writer principle is timeless; the Disruptor's main win was JVM-specific |
| Journaler as a ring consumer | **Change** to a group-commit WAL with acks after fsync ([[write-ahead-log]]) | The paper's durability semantics were undefined |
| Queries through the same ring | **Change**: queries read immutable snapshots on separate threads | Decouples query latency from ingest load |
| ZeroMQ + protobuf broker | **Replace** with LP/HTTP, remote write, OTLP, MQTT ([[ingestion-protocols]]) | Ecosystem compatibility beats a custom protocol |
| Immutable per-series files ([[trtable]]) | **Keep, partitioned by time** | Flash-friendly, O(1) retention, natural replication unit |
| Kotlin/JVM; ~500 ms first query on a Pi | **Port the hot path to Rust** ([[implementation-language-choice]]) | Footprint, startup, tail latency |
| Benchmarked on a Pi 2 B+, Gizmo2 and servers | **Keep and extend** ([[benchmarking-methodology]]) | Edge-hardware benchmarking is rare and valuable |

## 2. Language and runtime
**Recommendation: Rust (stable), with `unsafe` confined to codec/SIMD and I/O modules.**
- Evidence: InfluxDB moved Go → Rust for memory and runtime control and for DataFusion/Arrow ([The New Stack](https://thenewstack.io/influxdb-v3-why-rust-beat-go-for-time-series-database/)). GreptimeDB runs Rust on ARM64 Android in vehicles ([[greptimedb-edge]]). ReductStore is Rust at the edge ([[reductstore]]).
- Cross-compile with `cross` or `cargo-zigbuild` to `armv7-unknown-linux-musleabihf`, `aarch64-unknown-linux-musl` and `x86_64-unknown-linux-musl` ([rustc ARM targets](https://doc.rust-lang.org/rustc/platform-support/arm-linux.html)).
- Feature flags keep the edge binary small: `edge` (LP, remote write, MQTT, sync I/O) and `cloud` (+ Flight/gRPC, io_uring, object-store tier, DataFusion SQL).
- **Runner-up: Go** (Prometheus and VictoriaMetrics prove it; easiest ARM cross-compile). It costs GC CPU and some RAM headroom; tune with `GOMEMLIMIT` ([Go GC guide](https://go.dev/doc/gc-guide)).
- **Zig**: TigerBeetle shows static-allocation discipline and DST culture, but the ecosystem (Arrow, Parquet, SQL) is immature for a TSDB.

### Should we stay on Kotlin/JVM? An honest assessment
| For | Against |
|---|---|
| Existing TritanDB code and tests ([[tritandb-code-map]]) | 50–150 MB+ baseline RSS on a 512 MB–1 GB device (our expectation; measure) |
| JIT peak throughput is excellent; QuestDB (Java, zero-GC, off-heap, native parts) ingests ~300k rows/s on a 4 GB Pi 5 over ILP (vendor; [QuestDB](https://questdb.com/blog/raspberry-pi-5-benchmark/)) | JIT warm-up: TritanDB's ~500 ms first query; Pi 2/3-class CPUs suffer most |
| GraalVM native image fixes startup (~17 ms vs ~850 ms in a 2018 test; [Red Hat](https://developers.redhat.com/blog/2018/07/30/natively-compile-java-code-for-better-startup-time/)) | Native image lowers peak throughput, needs reflection config, has a weaker GC and must be built per architecture |
| Mature tooling, Disruptor, Arrow-Java | No stable SIMD (Vector API still incubating); Kotlin/Native is too slow and immature for a DB ([forum benchmarks](https://discuss.kotlinlang.org/t/why-is-kotlin-native-much-slower-than-jvm/10226/21)) |

**Verdict.** If the goal were "fast TSDB on servers", Kotlin/JVM done QuestDB-style would be fine. The goal is "**very lightweight**, Pi and cloud", where footprint, startup and predictability are the headline features, so **Rust is the better bet**. Pragmatic migration: keep the Kotlin implementation as the **reference model and test oracle** for DST (§6), and port codecs ([[gorilla-xor-compression]], [[timestamp-compression]]), [[trtable]] and [[quantum-reordering-buffer]] first.

## 3. I/O model
| Decision | Choice | Rationale |
|---|---|---|
| Reads | `pread` + bounded LRU cache of decompressed blocks; optional read-only mmap of sealed blocks on the cloud build | [[crotty-2022-mmap]]: mmap eviction pathologies and SIGBUS. On a 1 GB Pi, predictable memory beats zero-copy ([[mmap-pitfalls]]) |
| Writes | Append-only `write` + `fdatasync` on pre-allocated WAL segments; blocks via temp file → fsync → rename → dir fsync | Crash-safe and flash-friendly ([[fsync-and-durability]]) |
| Async I/O | A batch-friendly I/O trait; sync backend by default; io_uring backend opt-in for cloud NVMe | Drop-in io_uring ≈ 1.06×; redesigned ≈ 2× ([[jasny-2025-io-uring]]). It is disabled in Docker's default seccomp profile and on Google production servers ([[io-uring]]) |
| Direct I/O | No (edge); maybe for large cloud scans | Page cache is a useful shared cache on small devices |
| Flash | Compress before WAL; batch fsync (1 s default on SD); low compaction; count bytes written | SD-card endurance ([[flash-and-sd-card-wear]]) |

## 4. Durability design
1. **WAL**: 32 KiB blocks, records = whole batches, CRC32C per fragment, 64–128 MiB segments, series-definition records separate from sample records (Prometheus/LevelDB lineage; [[write-ahead-log]]).
2. **Group commit** by the single writer: drain the queue → append → one fsync → ack all. Modes: `sync` (default on SSD), `batch=1s` (default on SD), `none`.
3. **fsync failure ⇒ abort and replay** ([[fsyncgate-2018]], [[rebello-2020-fsync]]). Never retry.
4. **Torn tail** is truncated on replay. **Mid-log corruption** is a fatal error that needs operator action or a replica, never a silent truncation.
5. **Blocks** are immutable, checksummed (per column chunk), with a manifest updated atomically (write-new + rename).
6. **Recovery SLO**: WAL replay < 5 s on a Pi 4 (bounded WAL size, head flush thresholds).
7. **Edge-to-cloud**: ship sealed blocks idempotently (content-hash keys, conditional PUT), a persisted cursor, and never delete unshipped blocks before an emergency watermark ([[edge-cloud-sync]], [[litestream]]).

## 5. Ingestion protocol set
| Priority | Protocol | Notes |
|---|---|---|
| P0 | InfluxDB line protocol over HTTP | Telegraf, devices, curl. QuestDB-on-Pi numbers come from this path |
| P0 | Prometheus remote write 1.0 (2.0 when final) | Prometheus Agent, Alloy, Vector; must be idempotent on retries |
| P1 | OTLP metrics (HTTP/protobuf; gRPC on cloud) | Prefer delta temporality |
| P1 | MQTT subscriber (to a local Mosquitto) | Ack QoS 1 after group commit; MQTT 5 Receive Maximum for backpressure |
| P1 | Arrow IPC over HTTP (bulk in, query results out) | ~3× LP throughput in vendor tests ([[ingestion-protocols]]) |
| P2 | Arrow Flight / Flight SQL, PG wire | Cloud build only |
Backpressure: bounded queue → 429/503 + Retry-After / RESOURCE_EXHAUSTED / withheld PUBACK; count rejects ([[tsdb-operations]]).

## 6. Testing strategy
1. **Deterministic simulation** ([[deterministic-simulation-testing]]): `Clock`, `Storage` and `Net` traits. The simulated disk drops unsynced writes on crash, tears pages, fails fsync then forgets data (CuttleFS-like), and flips bits on read. Thousands of seeds per PR; nightly long runs; seed + commit reproduces failures (FoundationDB / TigerBeetle VOPR style).
2. **Oracle**: a naive in-memory model (or the Kotlin TritanDB) must return identical query results; every acked point must survive any crash.
3. **Property tests** for codecs (NaN, ±0, subnormals, out-of-order timestamps); **fuzzing** for LP and protobuf parsers.
4. **Real-hardware power-pull tests** on a Pi with SD and SSD (catch lying flushes).
5. **Jepsen-style** tests only once replication exists.

## 7. Footprint targets (our targets, to be validated)
| Metric | Pi Zero 2 W (512 MB) / Pi 4 (1–2 GB) target | Reference points |
|---|---|---|
| Static binary size (edge features) | ≤ 15 MB | QuestDB < 10 MB without a JRE (vendor); Proton < 500 MB ([[timeplus-proton]]) |
| Idle RSS | ≤ 20 MB | SQLite ~10 MB; GreptimeDB Edge 130–300 MB (vendor, WAL off in the 135 MB run) ([[greptimedb-edge]]) |
| RSS at 10k active series, 100k pts/s | ≤ 100 MB, hard-capped by config | — |
| Startup to ready | < 100 ms (+ WAL replay) | TritanDB JVM: ~500 ms first query |
| First-query latency (cold) | < 50 ms for a 1 h range on one series | — |
| Ingest, Pi 4 (4 cores), durable `batch=1s`, LP | ≥ 200k pts/s using ≤ 2 cores | QuestDB Pi 5 ~300k rows/s (10 metrics/row) CPU-bound (vendor) |
| Disk per point (typical IoT float) | ≤ 2 B | Gorilla ~1.37 B/pt on DevOps data ([[gorilla-xor-compression]]) |
| Flash bytes written per ingested point | ≤ 3× on-disk size (WAL + block + minimal compaction) | [[flash-and-sd-card-wear]] |
| Idle CPU | < 1% | — |

## 8. Benchmark plan
See [[benchmarking-methodology]]. Summary:
- **Workloads**: TSBS cpu-only + iot ([[tsbs]]); TSM-Bench Q1–Q7 with GAN-generated data ([[khelifati-2023-tsm-bench]]); SciTSv2 mixed and irregular dimensions ([[mostafa-2022-scits]]); out-of-order ingest à la IoTDB-benchmark ([[liu-2019-iotdb-benchmark]]); TritanDB's original datasets for continuity.
- **Hardware**: Pi Zero 2 W, Pi 4 (SD + USB SSD), Pi 5 (SD + NVMe), an ARM cloud VM, an x86 cloud VM.
- **Baselines**: SQLite (tuned), DuckDB (Appender), QuestDB, InfluxDB 3 Core, VictoriaMetrics single-node, Prometheus Agent, TritanDB-kt.
- **Metrics**: throughput at **equal durability settings**; p50/p99/max query latency; RSS; CPU-s per Mpts; disk B/pt; flash bytes written per point; J/Mpts (USB power meter); startup; WAL replay; first-query latency.
- **Rules**: dedicated client; published configs reviewed against vendor docs; multi-hour runs; raw data published; vendor numbers in this wiki treated as hypotheses.

## 9. Trade-offs and open questions
- **Embedded query engine vs. small binary.** DataFusion gives full SQL but adds megabytes and RAM. A hand-written TSDB query layer ([[map-match-operate]]-style translation into a small operator set) stays tiny. Option: DataFusion only in the `cloud` build; on the edge, expose Arrow so [[duckdb]] or Polars can query sealed blocks.
- **LSM vs. append-only time-partitioned blocks.** TSM-Bench found InfluxDB's append-without-merge LSM best under high insert rates ([[khelifati-2023-tsm-bench]]). For flash, prefer minimal-compaction time partitions ([[lsm-tree]], [[head-block-and-wal]]).
- **fsync on SD cards** lacks rigorous public latency data. We must measure it (fio, p50/p99) before fixing defaults.
- **Durability claims across vendors** are rarely comparable (e.g. GreptimeDB's edge run disabled the WAL), so durability parity must be enforced in our benchmarks.
- **mmap for sealed blocks in the cloud** is defensible (Prometheus does it); decide after measuring against `pread` + cache.

## Relevance to a lightweight TSDB
This page is the systems-layer blueprint. Storage format, compression and query design are covered in their own pages ([[gorilla-xor-compression]], [[alp-compression]], [[trtable]], [[vectorized-execution]], [[inverted-index]]). The decisions above are designed to compose with any of them.

## See also
[[implementation-language-choice]] · [[write-ahead-log]] · [[fsync-and-durability]] · [[mmap-pitfalls]] · [[io-uring]] · [[flash-and-sd-card-wear]] · [[ring-buffer-ingestion]] · [[ingestion-protocols]] · [[edge-cloud-sync]] · [[deterministic-simulation-testing]] · [[retention-and-ttl]] · [[tsdb-operations]] · [[benchmarking-methodology]] · [[duckdb]] · [[sqlite-timeseries]] · [[reductstore]] · [[litestream]] · [[greptimedb-edge]] · [[edgex-foundry]] · [[tritandb]] · [[disruptor-ingest-pipeline]]

## References
- [[siow-2018-tritandb]] · [[crotty-2022-mmap]] · [[rebello-2020-fsync]] · [[fsyncgate-2018]] · [[jasny-2025-io-uring]] · [[khelifati-2023-tsm-bench]] · [[tsbs]] · [[mostafa-2022-scits]] · [[liu-2019-iotdb-benchmark]] · [[clickbench]]
- InfluxDB 3 Rust rationale: https://thenewstack.io/influxdb-v3-why-rust-beat-go-for-time-series-database/
- QuestDB on Pi 5 (vendor): https://questdb.com/blog/raspberry-pi-5-benchmark/
- GraalVM native image startup (2018): https://developers.redhat.com/blog/2018/07/30/natively-compile-java-code-for-better-startup-time/
- Go GC guide: https://go.dev/doc/gc-guide
- Rust ARM targets: https://doc.rust-lang.org/rustc/platform-support/arm-linux.html
