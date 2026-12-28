---
title: Deterministic simulation testing (DST) and crash-consistency testing
type: concept
tags: [testing, correctness, simulation, fault-injection, foundationdb, tigerbeetle, crash-recovery]
sources: [https://apple.github.io/foundationdb/testing.html, https://docs.tigerbeetle.com/about/vopr, https://tigerbeetle.com/blog/2026-08-20-protocol-aware-dst, https://jepsen.io/analyses/tigerbeetle-0.16.11, rebello-2020-fsync]
updated: 2026-12-28
---

# Deterministic simulation testing

**TL;DR.** DST runs the *real* database code inside a simulator that controls every source of non-determinism: time, thread scheduling, network and disk. All are driven from one random seed. The simulator injects faults (crashes, torn writes, fsync errors, corrupted reads, partitions) far more often than reality, and any failure replays exactly from (seed, commit). FoundationDB pioneered it; TigerBeetle's VOPR made it a design principle. For a single-node edge TSDB, the most valuable part is the **simulated disk**: it finds WAL, recovery, compaction and retention bugs that unit tests and fsync-trusting code never hit ([[rebello-2020-fsync]]).

## Exemplars
| System | Mechanism | Notes |
|---|---|---|
| FoundationDB | Flow (actor-style C++ extension, single-threaded), simulated network/disk/time; **BUGGIFY** macro (enabled per-site per-run; 25% fire chance when enabled) | Whole cluster simulated in one thread; built the simulator *before* the DB ([FDB docs](https://apple.github.io/foundationdb/testing.html), [Wilson talk notes](https://alex-ii.github.io/notes/2018/04/29/distributed_systems_with_deterministic_simulation.html)) |
| TigerBeetle (Zig) | **VOPR**: production code under simulated clock, disk, network; time sped up ("1 minute ≈ days" of real testing); faults include corrupt reads/writes | Seed + git hash reproduces a bug ([VOPR docs](https://docs.tigerbeetle.com/about/vopr)); Jepsen 2025 analysis confirmed the approach ([Jepsen](https://jepsen.io/analyses/tigerbeetle-0.16.11)); "protocol-aware DST" (2026) checks invariants from inside ([blog](https://tigerbeetle.com/blog/2026-08-20-protocol-aware-dst)) |
| Antithesis | Deterministic hypervisor; black-box DST for unmodified software | Commercial; tests from outside via APIs |
| Rust ecosystem | `madsim`, `turmoil` (tokio sim), `shuttle`/`loom` (concurrency model checking) | Usable building blocks |

## Prerequisites (design for testability from day one)
1. **All I/O behind traits/interfaces**: `Clock`, `Storage` (pread/pwrite/fsync/rename/list), `Network`. Production and simulated implementations.
2. **Logical determinism**: one event loop or a deterministic scheduler for the control plane. Avoid hidden threads and HashMap iteration order (use seeded hashers). The single-writer design ([[ring-buffer-ingestion]]) helps a lot.
3. **Simulated disk semantics**: writes go to a volatile "page cache" layer; only fsync moves them to durable state; a crash discards unsynced writes, possibly **partially and out of order** (torn pages); fsync may return EIO and then lose data ([[fsync-and-durability]]); reads may return bit flips.
4. **Invariants / oracle**: every acked point must be queryable after any crash; no point appears twice; queries equal a naive reference model (TritanDB's Kotlin implementation could serve as the oracle).
5. **Swarm testing**: randomise configs (block sizes, fsync interval, retention) per seed.

## Complementary testing
- **Crash-consistency tools**: ALICE / CrashMonkey-style record-and-replay of block I/O to enumerate crash states.
- **Real power-pull tests** on Pi hardware with SD and SSD (catches lying flush caches).
- **Fuzzing** protocol parsers (line protocol, protobuf) with cargo-fuzz/AFL.
- **Property tests** for codecs (round-trip, edge floats: NaN, -0.0, subnormals) for [[gorilla-xor-compression]] and [[alp-compression]].

## Relevance to a lightweight TSDB
**Adopt** a FoundationDB/TigerBeetle-style simulated disk and clock from the first commit, run in CI with thousands of seeds per PR plus nightly long runs. It is cheap for a single-node engine and directly addresses the fsync and crash-recovery failure modes. TritanDB had no such testing ([[tritandb-code-map]]).

## See also
[[fsync-and-durability]] · [[write-ahead-log]] · [[benchmarking-methodology]] · [[implementation-language-choice]] · [[lightweight-systems-landscape]]

## References
- FoundationDB simulation and testing: https://apple.github.io/foundationdb/testing.html
- Will Wilson talk notes: https://alex-ii.github.io/notes/2018/04/29/distributed_systems_with_deterministic_simulation.html
- TigerBeetle VOPR: https://docs.tigerbeetle.com/about/vopr ; Protocol-aware DST: https://tigerbeetle.com/blog/2026-08-20-protocol-aware-dst
- Jepsen, TigerBeetle 0.16.11: https://jepsen.io/analyses/tigerbeetle-0.16.11
- [[rebello-2020-fsync]]
