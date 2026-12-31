# Database host: disk, baselines, and the systems under test. Needs CAMPAIGN set.
# Source common.sh first.
mount_nvme
apt-get -qq update && apt-get -qq install -y fio sysstat jq build-essential git >/dev/null
mkdir -p "$B" "$D/results"
ulimit -n 1048576

# Fingerprint (runbook §4).
{
  T=$(curl -s -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 60")
  md() { curl -s -H "X-aws-ec2-metadata-token: $T" "http://169.254.169.254/latest/meta-data/$1"; echo; }
  echo "instance: $(md instance-type) $(md instance-life-cycle) $(md placement/availability-zone) $(md ami-id)"
  uname -a; lscpu; free -g; lsblk -d -o NAME,SIZE,MODEL; findmnt "$D"
} > "$D/results/fingerprint.txt" 2>&1
echo "fingerprint saved"

# fsync latency on the local NVMe (runbook §4).
fio --name=fsync --rw=write --bs=4k --size=256m --fsync=1 --ioengine=sync --directory="$D" \
  --output-format=json > "$D/results/fio-fsync.json"
jq -r '.jobs[0].sync | "fsync latency: p50 \(.lat_ns.percentile["50.000000"]/1000) µs, p99 \(.lat_ns.percentile["99.000000"]/1000) µs"' "$D/results/fio-fsync.json"
fio --name=seq --rw=write --bs=1m --size=4g --direct=1 --ioengine=libaio --iodepth=16 --directory="$D" \
  --output-format=json | jq -r '"sequential write: \(.jobs[0].write.bw_bytes/1e6|floor) MB/s"'
rm -f "$D"/fsync.* "$D"/seq.*

# TritanDB 0.2.3, the release binary (static musl), checksum from the release's sha256.sum.
fetch https://github.com/eugenesiow/tritandb-kt/releases/download/v0.2.3/tritan-server-x86_64-unknown-linux-musl.tar.xz \
  23a601e540775e49f61d97d7d2a69632d06f47598874ac6e2db2da5d1348f3df /tmp/tritan.tar.xz
tar xJf /tmp/tritan.tar.xz -C /tmp && cp /tmp/tritan-server-x86_64-unknown-linux-musl/tritan-server "$B/tritan-musl"

# VictoriaMetrics v1.159.0 single-node, checksum from its release.
fetch https://github.com/VictoriaMetrics/VictoriaMetrics/releases/download/v1.159.0/victoria-metrics-linux-amd64-v1.159.0.tar.gz \
  0c618112363f0e9e98969f344e3d8f478a523a8e040eb87c386d9d722806127f /tmp/vm.tar.gz
tar xzf /tmp/vm.tar.gz -C "$B" && mv "$B/victoria-metrics-prod" "$B/victoria-metrics"

# TritanDB 0.2.3 built with glibc from the same tag, for the allocator A/B.
if [ ! -x "$B/tritan-glibc" ]; then
  export HOME=/root CARGO_HOME=/root/.cargo RUSTUP_HOME=/root/.rustup
  curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain none >/dev/null 2>&1
  git clone -q --depth 1 --branch v0.2.3 https://github.com/eugenesiow/tritandb-kt "$D/src"
  start=$(date +%s)
  (cd "$D/src" && /root/.cargo/bin/cargo build -q --release -p tritan-server --target x86_64-unknown-linux-gnu)
  echo "glibc build: $(( $(date +%s) - start )) s"
  cp "$D/src/target/x86_64-unknown-linux-gnu/release/tritan-server" "$B/tritan-glibc"
fi
for b in tritan-musl tritan-glibc victoria-metrics; do
  printf '%-18s %s\n' "$b" "$("$B/$b" --version 2>&1 | head -1)"
done
file "$B/tritan-musl" "$B/tritan-glibc" | sed 's/, BuildID[^,]*//'
upload "$D/results" host
