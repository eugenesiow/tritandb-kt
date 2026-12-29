# Dependency budget

Rule (wiki/synthesis/rebuild-plan.md §2.1): core crates (`tritan-codec`, `tritan-format`,
`tritan-storage`, `tritan-query`) depend on `std` plus this allow-list only. Every dependency,
including dev-dependencies, gets a one-line justification here. Server-only dependencies must
never become reachable from a core crate.

## Runtime dependencies
| Crate | Used by | Why |
|---|---|---|
| `crc32c` | `tritan-format` | CRC32C checksums on every block, index, segment header and manifest, using SSE4.2 / ARMv8 CRC instructions with a software fallback. Build-time only: `rustc_version`, `semver` |


### Server-only (`tritan-server`; never reachable from a core crate)
| Crate | Why |
|---|---|
| `regex-lite` | PromQL `=~` / `!~` label matchers (RE2 syntax, fully anchored). From the Rust project, no dependencies, small and with linear-time matching; a regex engine is not worth hand-writing. |
| `miniz_oxide` (+ `adler2`) | Inflates gzip request bodies (Telegraf and InfluxDB clients send gzip by default). Pure Rust, no `unsafe` in its inflate path, `default-features = false`. Hand-writing inflate is about 400 lines of subtle code for no gain. |

The HTTP/1.1 server, line-protocol parser, gzip framing (RFC 1952 header and CRC-32 trailer),
Prometheus remote-write protobuf and snappy decoding, PromQL and SQL parsers, and the Arrow IPC
writer are hand-written (rebuild-plan open decision 6): each is small next to the crates that
would replace it (`hyper` + `tokio`, `prost`, `promql-parser`, `sqlparser`, `arrow`).

Pre-approved for later milestones: `roaring` (postings),
`zstd` and `lz4_flex` (optional cold-tier and transport compression, behind features).

## Dev-dependencies (tests and benches only; never shipped)
| Crate | Used by | Why |
|---|---|---|
| `tritan-sim` (in-repo) | `tritan-storage`, `tritan-query`, `tritan` tests | Deterministic crash simulation and simulated disks. No external dev-dependencies. |

`tritan-query` and `tritan` (M4) add no external dependencies: postings are sorted id lists
(`roaring` stays pre-approved until a measured need).
