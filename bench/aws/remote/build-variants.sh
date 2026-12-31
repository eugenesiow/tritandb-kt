# Database host: builds tritan-server variants from a source tarball in the bench bucket, for
# allocator A/Bs. Needs SRC_KEY (the tarball's key in the bucket) and CAMPAIGN; run after
# setup-host.sh (which installs rustup). VARIANTS picks the builds (default: all four).
# Source common.sh first.
#   tritan-<libc>-sys: the system allocator (--no-default-features)
#   tritan-<libc>-mi:  mimalloc (default features)
# All use the dist profile, as the release binaries do.
export HOME=/root CARGO_HOME=/root/.cargo RUSTUP_HOME=/root/.rustup PATH=/root/.cargo/bin:$PATH
apt-get -qq install -y musl-tools >/dev/null
command -v aws >/dev/null || snap install aws-cli --classic >/dev/null
rm -rf "$D/branch" && mkdir -p "$D/branch"
aws s3 cp --quiet "s3://tritandb-bench-$(account)/$SRC_KEY" /tmp/src.tar.gz
tar xzf /tmp/src.tar.gz -C "$D/branch"
[ -f "$D/branch/Cargo.toml" ] || { echo "no Cargo.toml in $SRC_KEY" >&2; exit 1; }
cd "$D/branch"
arch=$(uname -m)
for v in ${VARIANTS:-musl-sys musl-mi glibc-sys glibc-mi}; do
  # A -prof suffix keeps symbols and frame pointers, for perf (remote/profile.sh).
  prof=; case "$v" in *-prof) prof=1 ;; esac
  base=${v%-prof}; libc=${base%-*}; alloc=${base#*-}
  t=$arch-unknown-linux-${libc/glibc/gnu}
  rustup target add "$t" 2>&1 | grep -v "^info:" || true
  flags=(); [ "$alloc" = sys ] && flags=(--no-default-features)
  start=$(date +%s)
  if [ -n "$prof" ]; then
    CARGO_PROFILE_DIST_STRIP=false CARGO_PROFILE_DIST_DEBUG=line-tables-only \
      RUSTFLAGS="-C force-frame-pointers=yes" CARGO_TARGET_DIR=target-prof \
      cargo build -q --profile dist -p tritan-server --target "$t" "${flags[@]}"
    cp "target-prof/$t/dist/tritan-server" "$B/tritan-$v"
  else
    cargo build -q --profile dist -p tritan-server --target "$t" "${flags[@]}"
    cp "target/$t/dist/tritan-server" "$B/tritan-$v"
  fi
  echo "tritan-$v: built in $(( $(date +%s) - start )) s, $(stat -c %s "$B/tritan-$v") bytes"
done
