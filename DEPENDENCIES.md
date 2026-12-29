# Dependency budget

Rule (wiki/synthesis/rebuild-plan.md §2.1): core crates (`tritan-codec`, `tritan-format`,
`tritan-storage`, `tritan-query`) depend on `std` plus this allow-list only. Every dependency,
including dev-dependencies, gets a one-line justification here. Server-only dependencies must
never become reachable from a core crate.

## Runtime dependencies
| Crate | Used by | Why |
|---|---|---|
| `crc32c` | `tritan-format` | CRC32C checksums on every block, index, segment header and manifest, using SSE4.2 / ARMv8 CRC instructions with a software fallback. Build-time only: `rustc_version`, `semver` |

Pre-approved for later milestones: `roaring` (postings),
`zstd` and `lz4_flex` (optional cold-tier and transport compression, behind features).

## Dev-dependencies (tests and benches only; never shipped)
| Crate | Used by | Why |
|---|---|---|
| `tritan-sim` (in-repo) | `tritan-storage`, `tritan-query`, `tritan` tests | Deterministic crash simulation and simulated disks. No external dev-dependencies. |

`tritan-query` and `tritan` (M4) add no external dependencies: postings are sorted id lists
(`roaring` stays pre-approved until a measured need).
