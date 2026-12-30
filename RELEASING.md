# Releasing

All published crates share the workspace version. They go to crates.io in dependency order:

`tritan-codec` → `tritan-format` → `tritan-storage` → `tritan-query` → `tritan` → `tritan-sql` →
`tritan-server`

(`tritan-sim` is test-only and never published.)

## A normal release: every crate already exists on crates.io

1. Set `version` in the root `Cargo.toml`, and in every internal dependency
   (`tritan-* = { version = "X.Y.Z", path = ... }`).
2. Move the changelog's "unreleased" heading to the version and date.
3. Commit and push. Wait for CI to pass.
4. Tag and push the tag: `git tag vX.Y.Z && git push origin vX.Y.Z`.

The `release` workflow checks that the tag matches the version and runs the tests. It then
publishes through trusted publishing, so no token is involved.

## A release with a new crate (0.2.0 adds `tritan-sql`)

Trusted publishing can only update a crate that already exists on crates.io. The new crate's
real code usually needs the other crates at the new version, which are not out yet. So reserve
the name by hand with a placeholder at the previous version. Then let the pipeline publish the
real release.

1. **Token.** You need a crates.io API token with the `publish-new` scope (crates.io → Account
   Settings → API Tokens). If the token is limited to certain crates, it must allow
   `tritan-sql`. Run `cargo login` and paste the token.
2. **Placeholder.** Make the placeholder crate outside the repository, so it is not a workspace
   member:
   ```sh
   mkdir -p /tmp/tritan-sql-0.1.0/src && cd /tmp/tritan-sql-0.1.0
   cp ~/path/to/tritandb-kt/LICENSE .
   cat > Cargo.toml <<'TOML'
   [package]
   name = "tritan-sql"
   version = "0.1.0"
   edition = "2024"
   rust-version = "1.89"
   license = "Apache-2.0"
   repository = "https://github.com/eugenesiow/tritandb-kt"
   description = "Placeholder for TritanDB's SQL and InfluxQL crate; the first real release is 0.2.0"
   readme = "README.md"

   [workspace]
   TOML
   printf '# tritan-sql\n\nPlaceholder. The real crate starts at 0.2.0: use `tritan-sql = "0.2"`.\n' > README.md
   printf '//! Placeholder for `tritan-sql`; the first real release is 0.2.0.\n#![forbid(unsafe_code)]\n' > src/lib.rs
   cargo publish --dry-run
   cargo publish
   ```
   The empty `[workspace]` table keeps cargo from looking for a parent workspace.
3. **Trusted publisher.** On crates.io, open `tritan-sql` → Settings → Trusted Publishing → Add,
   and enter:
   - Publisher: GitHub
   - Repository owner: `eugenesiow`
   - Repository name: `tritandb-kt`
   - Workflow filename: `release.yml`
   - Environment: `release`

   Check that the other six crates have the same entry.
4. **Yank the placeholder (optional).** `cargo yank --version 0.1.0 tritan-sql` stops new
   projects from picking it. Yanked versions still count as existing, so trusted publishing
   still works.
5. **Release as normal.** Follow "A normal release" above: tag `v0.2.0` and push the tag. The
   pipeline publishes all seven crates at 0.2.0, with `tritan-sql` coming just before
   `tritan-server`.
6. **Token (optional).** If you made the token only for this, revoke it on crates.io and run
   `cargo logout`.

The workflow skips publishing if `tritan-server` already has the tagged version on crates.io.
So a release published entirely by hand can still be tagged, and the run stays green.

### Publishing by hand from the workspace

If you ever publish a whole release by hand (`cargo publish --workspace --exclude tritan-sim`),
clear cargo's cached packages first:

```sh
cargo clean
rm -rf ~/.cargo/registry/src/-*/tritan-*
```

- Cargo assumes a registry crate never changes once published. It keeps the packages from
  earlier `cargo package` or `--dry-run` runs at the same version: unpacked under
  `~/.cargo/registry/src/-<hash>/`, and compiled under `target/`.
- It verifies against those old copies, and fails on code added since then.
- CI starts clean, so this only matters on your machine.

### Checks after publishing

- `cargo search tritan` lists all seven crates at the new version.
- docs.rs builds each crate within an hour or so (`https://docs.rs/crate/tritan-sql`).
- In a scratch project, `cargo add tritan@X.Y.Z && cargo build` resolves from crates.io.
