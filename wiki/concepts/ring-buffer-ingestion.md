---
title: Ring-buffer ingestion, the single-writer principle and natural batching
type: concept
tags: [ingestion, disruptor, ring-buffer, concurrency, batching, backpressure]
sources: [siow-2018-tritandb, https://martinfowler.com/articles/mechanical-sympathy-principles.html, https://mechanical-sympathy.blogspot.com/2011/09/single-writer-principle.html, https://lmax-exchange.github.io/disruptor/user-guide, https://docs.rs/crate/disruptor/4.2.0/source/README.md]
updated: 2026-12-28
---

# Ring-buffer ingestion

**TL;DR.** The LMAX Disruptor (which TritanDB uses; see [[disruptor-ingest-pipeline]]) is a pre-allocated ring of slots. Producers claim sequence numbers and consumers follow behind sequence barriers, without locks. Its lasting lessons matter more than the library itself. (1) **Single-writer principle**: one thread owns each mutable structure (the head, the WAL), so it needs no locks and no cache-line ping-pong. (2) **Natural batching**: the consumer takes *everything available* each time it wakes, so batch size grows with load and latency stays minimal at low load. (3) **Bounded capacity = backpressure**: a full ring blocks or rejects producers rather than growing memory. Each idea can be had with a plain bounded MPSC channel in Rust or Go. The Disruptor's extra win is mostly GC avoidance on the JVM.

## Key ideas and numbers
| Idea | Detail | Source |
|---|---|---|
| Single writer | "If an application writes to some data or resource, a single thread should make all of those writes". Use an actor thread instead of a mutex | [martinfowler.com, Apr 2026](https://martinfowler.com/articles/mechanical-sympathy-principles.html); [Thompson 2011](https://mechanical-sympathy.blogspot.com/2011/09/single-writer-principle.html) |
| Natural (smart) batching | Start a batch as soon as the queue is non-empty; end it at max size or when the queue is empty. In the article's model it is **2× better** than timeout batching (best case 100 vs 200 µs; worst 200 vs 400 µs) | [martinfowler.com](https://martinfowler.com/articles/mechanical-sympathy-principles.html) |
| LMAX throughput | "Millions of events per second on a single Java thread" | same |
| False sharing | Pad hot sequence counters to their own 64 B cache line | same |
| Disruptor 4.0 | Requires Java 11. WorkerPool was removed; the BatchEventProcessor gained batch rewind | [Disruptor user guide](https://lmax-exchange.github.io/disruptor/user-guide) |
| Ports | Rust `disruptor` crate (v4.x): "low latency inter-thread communication via a ringbuffer" | [docs.rs](https://docs.rs/crate/disruptor/4.2.0/source/README.md) |

## Recommended pipeline (lightweight TSDB)
```
N protocol handlers (HTTP/LP, PRW, OTLP, MQTT)  ── parse + validate + resolve series refs (parallel)
        │  bounded MPSC queue  (capacity = backpressure)
        ▼
single WAL+head writer thread ── drain all available (natural batch) ──► append WAL ──► fsync (group commit)
        │                                                                     │
        └─► apply batch to head (per-series buffers / [[quantum-reordering-buffer]]) ◄──┘ then ack all producers
queries: read immutable head snapshots + blocks on separate threads (never through the ingest ring)
```
- **Parse in parallel, write singly.** Parsing line protocol or protobuf is the CPU-heavy part. Put it before the queue, not after. TritanDB deserialised inside the ring consumer ([[disruptor-ingest-pipeline]]).
- **Ack after group commit.** Each producer waits on a completion future or seq number. This gives natural backpressure with no extra mechanism.
- **Backpressure policy at the edge**: if the queue is full, return HTTP 429 / 503 with Retry-After, MQTT flow control (Receive Maximum), or gRPC RESOURCE_EXHAUSTED ([[ingestion-protocols]]). Never buffer unboundedly on a 1 GB device.
- **Sharding.** If one writer saturates a core (cloud), shard by series hash into K independent writer threads, each with its own WAL segment stream. Each shard remains single-writer.

## Disruptor vs plain channel
| | Disruptor (JVM) | Bounded MPSC channel (Rust `crossbeam`/`flume`, Go chan) |
|---|---|---|
| Allocation | Pre-allocated slots, zero GC on hot path | Rust: none if batches are moved; Go: escape analysis permitting |
| Multicast to several consumers | Built in (journaler, QRB, query in TritanDB) | Manual fan-out |
| Complexity | Wait strategies, sequence barriers | Trivial |
| Value outside JVM | Low. Its main win was avoiding GC and locks in Java | — |

## Relevance to a lightweight TSDB
**Adopt** single writer + natural batching + bounded queue + ack-after-fsync. **Adapt**: in Rust, a bounded channel of `Vec<Batch>` gives most of the benefit. **Avoid** routing queries through the ingest ring, and avoid multicast consumers that each copy and deserialise.

## See also
[[disruptor-ingest-pipeline]] · [[write-ahead-log]] · [[ingestion-protocols]] · [[quantum-reordering-buffer]] · [[implementation-language-choice]] · [[tritandb]]

## References
- Principles of Mechanical Sympathy (2026): https://martinfowler.com/articles/mechanical-sympathy-principles.html
- Single Writer Principle (2011): https://mechanical-sympathy.blogspot.com/2011/09/single-writer-principle.html
- LMAX Disruptor user guide: https://lmax-exchange.github.io/disruptor/user-guide
- Rust disruptor crate: https://docs.rs/crate/disruptor/4.2.0/source/README.md
- [[siow-2018-tritandb]]
