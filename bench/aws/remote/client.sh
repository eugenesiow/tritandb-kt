# Load client: load the data set or run the queries against one server.
# Needs ACTION (load | queries), URL (http://host:port), CAMPAIGN and RUN. Source common.sh first.
out="$D/results/$RUN"
mkdir -p "$out"
case "$ACTION" in
load)
  # 8 workers, 10k-line gzip batches: the 2026-12-30 settings.
  "$B/tsbs_load_influx" --file="$D/tsbs/data.influx" --urls="$URL" --workers=8 --batch-size=10000 \
    --gzip --do-create-db=false > "$out/load.txt" 2>&1
  tail -3 "$out/load.txt"
  ;;
queries)
  # One warm-up pass of each type, then the measured pass: 50 queries, one worker.
  for f in "$D"/tsbs/q-*.txt; do
    q=$(basename "$f" .txt); q=${q#q-}
    "$B/tsbs_run_queries_victoriametrics" --file="$f" --urls="$URL" --workers=1 > /dev/null 2>&1
    "$B/tsbs_run_queries_victoriametrics" --file="$f" --urls="$URL" --workers=1 > "$out/q-$q.txt" 2>&1
    med=$(grep -m1 -o 'med: *[0-9.]*ms' "$out/q-$q.txt" | tr -s ' ')
    printf '%-24s %s\n' "$q" "${med:-see $out/q-$q.txt}"
  done
  ;;
esac
upload "$out" "$RUN"
