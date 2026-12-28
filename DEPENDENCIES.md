# Dependency budget

Rule (wiki/synthesis/rebuild-plan.md §2.1): core crates (`tritan-codec`, `tritan-format`,
`tritan-storage`, `tritan-query`) depend on `std` plus this allow-list only. Every dependency,
including dev-dependencies, gets a one-line justification here. Server-only dependencies must
never become reachable from a core crate.

## Runtime dependencies
| Crate | Used by | Why |
|---|---|---|
| _(none yet)_ | | |

Pre-approved for later milestones: `crc32c` (format and WAL checksums), `roaring` (postings),
`zstd` and `lz4_flex` (optional cold-tier and transport compression, behind features).

## Dev-dependencies (tests and benches only; never shipped)
| Crate | Used by | Why |
|---|---|---|
| _(none yet)_ | | |
