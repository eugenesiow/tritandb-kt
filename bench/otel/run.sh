#!/usr/bin/env bash
# End-to-end OTLP check: one OpenTelemetry Collector sends host metrics and its own metrics to
# a local tritan-server twice, as cumulative (protobuf, job host-cum) and as deltas through the
# cumulativetodelta processor (JSON, job host-delta). Then compare.py checks that rate,
# increase and histogram_quantile agree between the two copies, over classic and native
# (exponential) histograms, and that SQL's histogram aggregates agree exactly.
#
#   OTELCOL=/path/to/otelcol-contrib SECONDS_TO_RUN=300 bench/otel/run.sh
#
# Port 18086 (server) and 8888 (the Collector's own metrics) must be free.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
: "${OTELCOL:?set OTELCOL to an otelcol-contrib binary}"
run=${SECONDS_TO_RUN:-300}
work=$(mktemp -d)
cargo build --release -p tritan-server --manifest-path "$root/Cargo.toml"
"$root/target/release/tritan-server" --dir "$work/data" --listen 127.0.0.1:18086 --sync never \
  >"$work/server.log" 2>&1 &
server=$!
sleep 1
"$OTELCOL" --config "$here/collector.yaml" >"$work/otelcol.log" 2>&1 &
otelcol=$!
trap 'kill $otelcol $server 2>/dev/null || true' EXIT
sleep "$run"
curl -s localhost:18086/metrics | grep -E '^tritan_ingest_(points|rejected)'
python3 -I "$here/compare.py" \
  'rate(otelcol_receiver_accepted_metric_points_total[30s])' \
  'increase(system_paging_operations_total[1m])' \
  'rate(system_network_io_bytes_total[1m])' \
  'histogram_quantile(0.9, sum by (job, le) (rate(otelcol_processor_internal_duration_bucket[1m])))' \
  'histogram_quantile(0.9, sum by (job) (rate(otelcol_processor_batch_batch_send_size[1m])))' \
  'histogram_count(increase(otelcol_processor_batch_batch_send_size[1m]))'
echo "logs in $work"
