---
title: Implementation language and runtime for a lightweight TSDB
type: concept
tags: [language, runtime, rust, go, zig, cpp, kotlin, jvm, graalvm, footprint, arm]
sources: [siow-2018-tritandb, https://thenewstack.io/influxdb-v3-why-rust-beat-go-for-time-series-database/, https://discord.com/blog/why-discord-is-switching-from-go-to-rust, https://go.dev/doc/gc-guide, https://developers.redhat.com/blog/2018/07/30/natively-compile-java-code-for-better-startup-time/, https://kotlinlang.org/docs/native-memory-manager.html, https://questdb.com/blog/raspberry-pi-5-benchmark/]
updated: 2026-12-28
---

# Implementation language choice

**TL;DR.** For a TSDB that must run well on a 1 GB Raspberry Pi *and* scale in the cloud, the deciding factors are: **idle RSS and binary size**, **tail latency without GC pauses**, **startup and first-query latency**, **SIMD and low-level control** for codecs, **cross-compiling to ARMv7/ARM64**, and **ecosystem** (Arrow, Parquet, a query engine). **Rust** is the 2020s consensus choice for new analytical and time-series engines (InfluxDB 3, GreptimeDB, Datadog). **Go** is the pragmatic runner-up (Prometheus, VictoriaMetrics). **Zig** is attractive but immature. **C++** is proven (ClickHouse, DuckDB) but costly to make safe. **Kotlin/JVM** works (QuestDB proves a JVM TSDB can be fast on a Pi 5), but only with a zero-GC, off-heap discipline, and it still pays a startup and footprint tax. TritanDB measured ~500 ms for the first query on a Pi ([[siow-2018-tritandb]]).

## Comparison
| Criterion | Rust | Go | Zig | C++ | Kotlin/JVM (HotSpot) | Kotlin/JVM + GraalVM native-image | Kotlin/Native |
|---|---|---|---|---|---|---|---|
| Memory management | Ownership, no GC | Concurrent GC; `GOMEMLIMIT` soft limit since Go 1.19 ([gc guide](https://go.dev/doc/gc-guide)) | Manual, explicit allocators | Manual / RAII | Generational GC (G1, ZGC) | Serial GC (CE), G1 in Oracle GraalVM | Own tracing GC + page allocator ([docs](https://kotlinlang.org/docs/native-memory-manager.html)) |
| Idle RSS (order of magnitude; our rough expectation for a minimal server, **to be measured**) | single-digit MB | ~10–20 MB | single-digit MB | single-digit MB | 50–150+ MB | tens of MB (one report: 400 → 120 MiB peak RSS) (single unverified practitioner report, Spring Boot on x86) | small, but slow |
| Startup | ms | ms | ms | ms | 0.3–1 s + JIT warm-up | ~17 ms vs ~850 ms JVM ([Red Hat 2018](https://developers.redhat.com/blog/2018/07/30/natively-compile-java-code-for-better-startup-time/)) | ms |
| Peak throughput | Excellent; explicit SIMD (`std::arch`, portable SIMD is nightly) | Good; no SIMD intrinsics (assembly only) | Excellent; `@Vector` | Excellent | Excellent after warm-up; Vector API still incubating | Lower than JIT (JVM was +22% warm in one report) | Historically **much** slower than the JVM in forum benchmarks ([discuss](https://discuss.kotlinlang.org/t/why-is-kotlin-native-much-slower-than-jvm/10226/21)) |
| Tail latency | No GC pauses | GC pauses are sub-ms but cause periodic CPU spikes ([Discord, 2020](https://discord.com/blog/why-discord-is-switching-from-go-to-rust): forced GC every 2 min; pre-`GOMEMLIMIT`) | None | None | ZGC is sub-ms, but needs heap headroom | Serial GC pauses | GC |
| ARM cross-compile | `cross` / `cargo-zigbuild`; musl static binaries; ARMv6/v7/v8 targets ([rustc ARM docs](https://doc.rust-lang.org/rustc/platform-support/arm-linux.html)) | **Best**: `GOOS=linux GOARCH=arm GOARM=7` with no C toolchain | Excellent (zig cc) | Painful toolchains | Write once; the JVM must exist on the target (ARM64 fine; ARMv7 shrinking) | Must build *on* the target arch (or emulate) | Supported targets |
| Data ecosystem | arrow-rs, parquet, **DataFusion**, Polars | Arrow-Go, basic | Minimal | Arrow C++, DuckDB, ClickHouse | Arrow-Java, Parquet-MR, Calcite | Same, but reflection/JNI config pain | Minimal |
| TSDB examples | InfluxDB 3, GreptimeDB, Datadog's metrics engine ([Datadog](https://www.datadoghq.com/blog/engineering/rust-timeseries-engine/)), ReductStore | Prometheus, VictoriaMetrics, InfluxDB 1/2, Thanos, M3 | TigerBeetle (financial DB; not a TSDB) | ClickHouse, DuckDB, TDengine (C), Proton | QuestDB (Java + native), IoTDB, Druid, TritanDB | — | — |

## Evidence from industry moves
- **InfluxDB 1/2 (Go) → 3 (Rust).** Reasons cited: memory management and runtime control, C interop, and adopting DataFusion/Arrow. The decision was made around 2020; 3 Core shipped in April 2025 ([The New Stack](https://thenewstack.io/influxdb-v3-why-rust-beat-go-for-time-series-database/), [Grafana blog](https://grafana.com/blog/2025/07/03/influxdb-3-core-a-complete-rewrite-designed-for-speed-and-simplicity)).
- **GreptimeDB (Rust)** runs on Android ARM64 in vehicles. It reports a 135–300 MB RSS at 600–700k points/s on Snapdragon 8295, and ~200 MB vs SQLite's ~10 MB in a write test (vendor) ([[greptimedb-edge]]).
- **QuestDB (Java, zero-GC + native C++/Rust).** Under 10 MB packaged without a JRE. Ingests ~300k rows/s on a 4 GB Pi 5 over ILP, CPU-bound (vendor) ([QuestDB](https://questdb.com/blog/raspberry-pi-5-benchmark/)). This is the strongest existence proof for a JVM TSDB at the edge, though it relies on off-heap memory, `Unsafe` and native code. See [[questdb]].
- **VictoriaMetrics (Go)** is known for low RAM use. Go's GC is manageable with careful allocation discipline ([[victoriametrics]]).

## Honest assessment of Kotlin/JVM for TritanDB's successor
- **Pros:** Existing code (TritanDB, see [[tritandb-code-map]]); excellent JIT peak throughput; Disruptor native; mature tooling; QuestDB shows it can be done.
- **Cons:** 50–150 MB baseline RSS on a 1 GB device; JIT warm-up (TritanDB's ~500 ms first query); GC tuning; the JRE as a deployment dependency (or GraalVM native-image with reflection configs and lower peak throughput); no stable SIMD (Vector API incubating since JDK 16); Kotlin/Native is not production-grade for a DB.
- **Verdict:** Staying on Kotlin/JVM is defensible **only** if the team values reuse over footprint and commits to off-heap buffers and a GraalVM native-image build for the edge. For a *new* engine whose headline is "very lightweight", **Rust** wins on footprint, latency predictability, ARM cross-builds and the Arrow/DataFusion ecosystem. A practical path: keep the Kotlin code as the reference implementation and test oracle, and port the codecs and storage to Rust (the TritanDB design ideas, [[trtable]] and [[quantum-reordering-buffer]], transfer directly).

## Relevance to a lightweight TSDB
**Adopt Rust** (stable toolchain, `#![forbid(unsafe_code)]` outside codec/IO modules, musl static builds for armv7/aarch64/x86_64). Use **Go** if team velocity matters more than the last 2× of RAM. **Avoid** Kotlin/Native and a HotSpot-only edge build.

## See also
[[lightweight-systems-landscape]] · [[ring-buffer-ingestion]] · [[io-uring]] · [[deterministic-simulation-testing]] · [[tritandb]] · [[questdb]] · [[greptimedb-edge]] · [[vectorized-execution]]

## References
- InfluxDB 3, why Rust beat Go: https://thenewstack.io/influxdb-v3-why-rust-beat-go-for-time-series-database/
- Discord, Go → Rust: https://discord.com/blog/why-discord-is-switching-from-go-to-rust
- Go GC guide (GOMEMLIMIT): https://go.dev/doc/gc-guide
- Red Hat, GraalVM native image startup (2018): https://developers.redhat.com/blog/2018/07/30/natively-compile-java-code-for-better-startup-time/
- Oracle GraalVM overview (vendor claims): https://docs.oracle.com/en/graalvm/jdk/25/docs/overview/
- Kotlin/Native memory manager: https://kotlinlang.org/docs/native-memory-manager.html
- Rust ARM Linux targets: https://doc.rust-lang.org/rustc/platform-support/arm-linux.html ; cargo-zigbuild: https://github.com/rust-cross/cargo-zigbuild/
- QuestDB on Raspberry Pi 5 (vendor): https://questdb.com/blog/raspberry-pi-5-benchmark/
- [[siow-2018-tritandb]]
