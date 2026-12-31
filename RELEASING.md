# Releasing

One tag, `vX.Y.Z`, releases everything: the crates to crates.io (`release.yml`), the Python
package to PyPI (`python.yml`) and the Node packages to npm (`npm.yml`). Each publishes by
trusted publishing, with no stored token, and waits in a GitHub environment for the owner's
approval: `release`, `testpypi` then `pypi`, and `npm`.

All published crates share the workspace version. They go to crates.io in dependency order:

`tritan-codec` → `tritan-format` → `tritan-storage` → `tritan-query` → `tritan` → `tritan-sql` →
`tritan-server`

(`tritan-sim` is test-only and never published.)

## A normal release: every crate already exists on crates.io

1. Set `version` in the root `Cargo.toml`, and in every internal dependency
   (`tritan-* = { version = "X.Y.Z", path = ... }`). Also set it in
   `crates/tritan-py/Cargo.toml`, `crates/tritan-node/Cargo.toml`,
   `crates/tritan-node/package.json` and `package-lock.json`, then run `cargo update -w` in the
   root, `crates/tritan-py` and `crates/tritan-node`.
2. Move the changelog's "unreleased" heading to the version and date.
3. Commit and push to `master`. Wait for CI to pass.
4. Tag and push the tag: `git tag -a vX.Y.Z -m "TritanDB X.Y.Z" && git push origin vX.Y.Z`.
5. Approve the waiting deployments in Actions: `release`, `testpypi`, `pypi` and `npm`.

Each workflow checks that the tag matches its package's version. `release` runs the tests;
`python` and `npm` build and test every wheel and package first, which takes 20 to 40 minutes
when macOS runners are scarce.

If the npm publish fails after the tag, fix the workflow on `master` and run `npm` by hand
with **publish** ticked. Versions already on npm are skipped, so a rerun is safe.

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

## A release with a new npm package

npm, like crates.io, attaches a trusted publisher only to a package that already exists. So
publish a new package's first version by hand from the tarballs CI built:

1. Wait for `node-packages` to pass on `master`. If a macOS job is queued, the run is not done.
2. Download and publish (2FA login, no token). Platform packages go before `tritandb`:
   ```sh
   gh run download <run-id> -p 'npm-*' -D ~/npm-first && cd ~/npm-first
   npm login
   for t in ./npm-linux-*/*.tgz ./npm-darwin-*/*.tgz; do npm publish "$t" --access public; done
   npm publish ./npm-tritandb/tritandb-X.Y.Z.tgz --access public
   ```
   Keep the `./`: `npm publish dir/file.tgz` reads `dir/file` as a GitHub repository.
3. A new package shows a `0.0.0-stage` placeholder for a minute or so while npm processes it.
4. Add the trusted publisher (npm 11.15 or later), shortly before the next tag: a new
   configuration expires if no publish uses it within 2 days.
   ```sh
   npm trust github <package> --repo eugenesiow/tritandb-kt --file npm.yml --env npm --allow-publish -y
   ```
5. After the first publish from CI, set the package's **Settings → Publishing access** to
   **Require two-factor authentication and disallow tokens**. Packages under `@tritandb` are
   listed on the organization's page, not your own.

### Checks after publishing

- `cargo search tritan` lists all seven crates at the new version.
- docs.rs builds each crate within an hour or so (`https://docs.rs/crate/tritan-sql`).
- In a scratch project, `cargo add tritan@X.Y.Z && cargo build` resolves from crates.io.
- `pip install tritandb==X.Y.Z` (Python 3.10+) and `npm install tritandb@X.Y.Z` install in a
  fresh environment and run a query. `npm view tritandb` shows the version as `latest`, and
  `npm view tritandb@X.Y.Z dist.attestations` shows its provenance.
