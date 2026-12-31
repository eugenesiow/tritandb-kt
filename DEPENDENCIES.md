# Dependency budget

Rule (wiki/synthesis/rebuild-plan.md §2.1): core crates (`tritan-codec`, `tritan-format`,
`tritan-storage`, `tritan-query`) depend on `std` plus this allow-list only. Every dependency,
including dev-dependencies, gets a one-line justification here. Server-only dependencies must
never become reachable from a core crate.

## Runtime dependencies
| Crate | Used by | Why |
|---|---|---|
| `crc32c` | `tritan-format` | CRC32C checksums on every block, index, segment header and manifest, using SSE4.2 / ARMv8 CRC instructions with a software fallback. Build-time only: `rustc_version`, `semver` |


### Language crates and server (`tritan-sql`, `tritan-server`; never reachable from a core crate)
`tritan-sql` holds the SQL and InfluxQL compiler and the line-protocol parser, shared by the
server and the language bindings. It sits on top of `tritan`, never under it.

| Crate | Used by | Why |
|---|---|---|
| `regex-lite` | `tritan-sql`, `tritan-server` | InfluxQL `=~` / `!~` tag filters and PromQL label matchers (RE2 syntax, fully anchored). From the Rust project, no dependencies, small and with linear-time matching; a regex engine is not worth hand-writing. |
| `miniz_oxide` (+ `adler2`) | `tritan-server` | Inflates gzip request bodies (Telegraf and InfluxDB clients send gzip by default). Pure Rust, no `unsafe` in its inflate path, `default-features = false`. Hand-writing inflate is about 400 lines of subtle code for no gain. |
| `mimalloc` (+ `libmimalloc-sys`; build: `cc`) | `tritan-server` binary, default feature `mimalloc` | The global allocator. The release binaries are static musl, and with musl's malloc they loaded TSBS devops at 2.8M values/s against 4.4M with mimalloc, and heavy queries took twice as long; glibc builds gain about 30% on load too (wiki/synthesis/benchmark-environment.md §7). Microsoft's allocator, MIT, compiled from C by `cc`. Set in `main.rs` only; the Node addon links the server as a library with default features off and keeps the host's allocator. |

The HTTP/1.1 server, line-protocol parser, gzip framing (RFC 1952 header and CRC-32 trailer),
Prometheus remote-write protobuf and snappy decoding, PromQL and SQL parsers, and the Arrow IPC
writer are hand-written (rebuild-plan open decision 6): each is small next to the crates that
would replace it (`hyper` + `tokio`, `prost`, `promql-parser`, `sqlparser`, `arrow`).

### Python binding (`crates/tritan-py`; outside the Cargo workspace, never published to crates.io)
Built by maturin into the `tritandb` wheel. It has its own lock file, so none of these reach a
core crate, the server or `cargo publish`. Owner's decision (2026-12-30): the Arrow C Data
Interface lives here, through the Arrow crates' FFI, so the core crates stay free of `unsafe`.

| Crate | Why |
|---|---|
| `pyo3` (`abi3-py310`) | The CPython API, the GIL release and the stable ABI, so one wheel per platform covers Python 3.10 and later. Hand-written CPython bindings would be thousands of lines of `unsafe`. |
| `arrow-array` (`ffi`), `arrow-buffer`, `arrow-schema` (`ffi`) | The Arrow C Data Interface, both ways: results leave as an `ArrowArrayStream` PyCapsule that pyarrow, pandas and Polars take without a copy, and `Db.write` reads any producer's stream. These are the pieces of `arrow` we need, not the umbrella crate (no compute kernels, IPC or CSV); `default-features = false`. |

These bring in about 30 crates in all (`cargo tree -e normal`):
- PyO3's macros (`syn`, `quote`, `proc-macro2`) and `pyo3-ffi`;
- the helpers `arrow-array` always uses: `chrono` (for its temporal types), `half`, `num-*`,
  `hashbrown` and `ahash`.

The binding has one `unsafe` block: importing a caller's Arrow stream from its capsule
(`src/ingest.rs`).

### Node binding (`crates/tritan-node`; outside the Cargo workspace, never published to crates.io)
Built into the `tritandb` npm package's native addon. It has its own lock file, like the
Python binding.

| Crate | Why |
|---|---|
| `napi` (`napi8`, `dyn-symbols`; no default features, no async runtime) | Node-API: classes, Promises from `AsyncTask` on the libuv pool, `AbortSignal`, and typed arrays handed to JavaScript over Rust memory. Node-API is ABI-stable, so one build per platform covers every Node version. |
| `napi-derive` | The `#[napi]` macros that generate the bindings. |
| `napi-build` (build) | Links the addon against Node-API on each platform. |
| `tritan-server` (in-repo) | Its Arrow IPC writer and reader: results leave as `format=arrow` bytes, and `Db.write` reads IPC streams. The Node binding therefore needs no Arrow crates. |

These bring in about 25 external crates (`cargo tree -e normal`):
- the macros' `syn`, `quote`, `proc-macro2` and `convert_case`;
- `libloading` (for `dyn-symbols`), `ctor` and `semver`;
- the `futures-*` crates and `nohash-hasher`, which napi always uses.

The Node binding has no `unsafe` of its own.

Pre-approved for later milestones: `roaring` (postings),
`zstd` and `lz4_flex` (optional cold-tier and transport compression, behind features).

## Dev-dependencies (tests and benches only; never shipped)
| Crate | Used by | Why |
|---|---|---|
| `tritan-sim` (in-repo) | `tritan-storage`, `tritan-query`, `tritan` tests | Deterministic crash simulation and simulated disks. No external dev-dependencies. |

Type-check tools for the bindings (CI only; never shipped, never imported):
| Tool | Used by | Why |
|---|---|---|
| `typescript`, `@types/node` (npm devDependencies, pinned by `package-lock.json`) | `crates/tritan-node`: `npx tsc -p .` | Checks `index.d.ts` against a strict TypeScript example, so the published types match the API. `npm ci` installs them only for development; the package itself has no dependencies. |
| `mypy` (pip, CI only) | `crates/tritan-py`: `mypy --strict examples/quickstart.py python/tritan` | Checks the `.pyi` stubs against a strict Python example. Not a package dependency. pyright was not adopted: its pip package downloads Node at run time. |

`tritan-query` and `tritan` (M4) add no external dependencies: postings are sorted id lists
(`roaring` stays pre-approved until a measured need).
