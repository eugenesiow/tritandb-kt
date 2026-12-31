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
  libc=${v%-*}; alloc=${v#*-}
  t=$arch-unknown-linux-${libc/glibc/gnu}
  rustup target add "$t" 2>&1 | grep -v "^info:" || true
  flags=(); [ "$alloc" = sys ] && flags=(--no-default-features)
  start=$(date +%s)
  cargo build -q --profile dist -p tritan-server --target "$t" "${flags[@]}"
  cp "target/$t/dist/tritan-server" "$B/tritan-$v"
  echo "tritan-$v: built in $(( $(date +%s) - start )) s, $(stat -c %s "$B/tritan-$v") bytes"
done
