TritanDB
========

**TritanDB** (*Time-series Rapid Internet of Things Analytics Database*) is a lightweight time-series
database for IoT, meant to run on a Raspberry Pi as well as in the cloud.

> **Status: rebuild in progress.** TritanDB is being rebuilt in Rust as an embedded-first engine,
> following the research and plan in [`wiki/`](wiki/index.md). The original Kotlin/JVM
> implementation from the paper lives in [`legacy/`](legacy/README.md) and serves as the reference
> implementation.

- Paper: Siow et al., *TritanDB: Time-series Rapid Internet of Things Analytics* (2018),
  [`paper/1801.07947v1.pdf`](paper/1801.07947v1.pdf) / [arXiv:1801.07947](https://arxiv.org/abs/1801.07947)
- Design: [`wiki/synthesis/lightweight-tsdb-blueprint.md`](wiki/synthesis/lightweight-tsdb-blueprint.md)
- Plan and milestones: [`wiki/synthesis/rebuild-plan.md`](wiki/synthesis/rebuild-plan.md)

## Layout

| Path | What |
|---|---|
| `crates/tritan-codec` | Time-series codecs: bit I/O, delta-of-delta timestamps, Gorilla XOR floats, legacy block format |
| `legacy/` | The Kotlin TritanDB (2017–18) |
| `wiki/` | LLM-maintained research wiki ([index](wiki/index.md)) |
| `paper/` | The TritanDB paper |

More crates arrive with each milestone (`format`, `storage`, `query`, `server`, `sim`).

## Build

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

The toolchain is pinned in `rust-toolchain.toml`. CI also cross-compiles for
`aarch64-unknown-linux-musl`, `armv7-unknown-linux-musleabihf` and `x86_64-unknown-linux-musl`.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
