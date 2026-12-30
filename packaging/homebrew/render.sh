#!/bin/sh
# Renders the Homebrew formula for one release.
# Usage: render.sh <version without v> <sha256.sum from the GitHub Release> <output .rb>
set -eu
VERSION=$1; SUMS=$2; OUT=$3
BASE="https://github.com/eugenesiow/tritandb-kt/releases/download/v$VERSION"
TEMPLATE="$(dirname "$0")/tritandb.rb.in"
script="s|@VERSION@|$VERSION|g; s|@BASE@|$BASE|g;"
for t in aarch64-apple-darwin x86_64-apple-darwin aarch64-unknown-linux-musl x86_64-unknown-linux-musl; do
  sha=$(awk -v f="tritan-server-$t.tar.xz" '{ n = $2; sub(/^\*/, "", n); if (n == f) print $1 }' "$SUMS")
  case "$sha" in
    [0-9a-f]*) [ ${#sha} -eq 64 ] || { echo "bad sha256 for $t: $sha" >&2; exit 1; } ;;
    *) echo "no sha256 for $t in $SUMS" >&2; exit 1 ;;
  esac
  script="$script s|@SHA_$t@|$sha|g;"
done
sed "$script" "$TEMPLATE" > "$OUT"
if grep -n '@[A-Za-z_0-9-]*@' "$OUT"; then echo "unreplaced placeholders in $OUT" >&2; exit 1; fi
