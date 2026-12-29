#!/bin/sh
# Side-by-side sanity check: VictoriaMetrics single-node vs TritanDB on the same line-protocol
# file. Usage: bench/victoriametrics.sh <victoria-metrics-prod binary> <work dir>
# Fetch the binary from the official release and check its published SHA-256 first.
set -eu
VM=$1; W=$2
mkdir -p "$W"
[ -f "$W/data.lp" ] || python3 -I "$(dirname "$0")/gen_line_protocol.py" "$W/data.lp" 500 3600
rm -rf "$W/vm-data" "$W/chunks"; mkdir -p "$W/chunks"
(cd "$W/chunks" && split -l 20000 ../data.lp part_)
"$VM" -storageDataPath="$W/vm-data" -httpListenAddr=127.0.0.1:8428 -retentionPeriod=100y \
  -search.disableCache -loggerLevel=ERROR > "$W/vm.log" 2>&1 &
PID=$!
trap 'kill $PID' EXIT
until curl -s http://127.0.0.1:8428/health | grep -q OK; do sleep 0.2; done
START=$(python3 -c 'import time; print(time.time())')
ls "$W"/chunks/part_* | xargs -P 4 -I{} curl -s -o /dev/null --data-binary @{} http://127.0.0.1:8428/write
END=$(python3 -c 'import time; print(time.time())')
python3 -c "s=$END-$START; print(f'VictoriaMetrics ingest: {s:.2f} s, {1.8e6/s/1e6:.2f} M points/s')"
curl -s -X POST http://127.0.0.1:8428/internal/force_flush
curl -s -X POST 'http://127.0.0.1:8428/internal/force_merge?partition_prefix=2026_12'
sleep 15
python3 -I -c "
import os, sys
b = sum(os.path.getsize(os.path.join(r, f)) for r, _, fs in os.walk(sys.argv[1]) for f in fs)
print(f'VictoriaMetrics disk: {b/1e6:.1f} MB, {b/1.8e6:.2f} B/point')" "$W/vm-data"
echo "TritanDB:"
cargo run -q --release -p tritan --example line_protocol "$W/data.lp" "$W/tritan-db"
