TritanDB
========

**TritanDB** is a minimal, fast and efficient time-series database built on state-of-the-art
algorithms. It runs anywhere on ARM or x86, as an embedded library or as a server.

> **Status: rebuild in progress.** TritanDB is being rebuilt from scratch in Rust as an
> embedded-first engine using state-of-the-art techniques, following the research and plan in
> [`wiki/`](wiki/index.md). Benchmarks target today's leading time-series databases. The original
> 2017 Kotlin/JVM implementation remains in git history (`master`).

- Paper: Siow et al., *TritanDB: Time-series Rapid Internet of Things Analytics* (2018),
  [`paper/1801.07947v1.pdf`](paper/1801.07947v1.pdf) / [arXiv:1801.07947](https://arxiv.org/abs/1801.07947)
- Design: [`wiki/synthesis/lightweight-tsdb-blueprint.md`](wiki/synthesis/lightweight-tsdb-blueprint.md)
- Plan and milestones: [`wiki/synthesis/rebuild-plan.md`](wiki/synthesis/rebuild-plan.md)

## Layout

| Path | What |
|---|---|
| `crates/tritan-codec` | Codecs: ALP / ALP-RD floats, FOR / delta integers with FastLanes bit-packing (sealed vectors); delta-of-delta and Chimp (streaming head) |
| `crates/tritan-format` | On-disk format: columnar blocks with per-field summaries, segment files, per-segment index files, atomic manifest, LRU block cache; the `Io`/`Clock` environment boundary |
| `crates/tritan-storage` | Storage engine: WAL, catalog, per-series hourly head buffers, sealing into day partitions, checkpoints, retention, crash recovery |
| `crates/tritan-sim` | Deterministic simulation: fault-injecting file system (torn and lost writes, fsync errors, power loss, process crashes) and a manual clock |
| `wiki/` | LLM-maintained research wiki ([index](wiki/index.md)) |
| `paper/` | The TritanDB paper |

More crates arrive with each milestone (`query`, `server`).

## Build

```sh
cargo run --release -p tritan-codec --example throughput   # codec ratio and speed on synthetic data
cargo run --release -p tritan-format --example block_sweep  # block size sweep: size, write, scan, query
cargo run --release -p tritan-storage --example ingest      # durable ingest, write amplification, recovery
```


```sh
cargo test --workspace
TRITAN_DST_SEEDS=10000 cargo test --release -p tritan-storage --test dst   # crash simulation
cargo clippy --workspace --all-targets -- -D warnings
```

The toolchain is pinned in `rust-toolchain.toml`. CI also cross-compiles for
`aarch64-unknown-linux-musl`, `armv7-unknown-linux-musleabihf` and `x86_64-unknown-linux-musl`.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
