# Database host: profiles TritanDB with perf while it serves double-groupby-all in a loop (TSBS's
# PromQL, run from the host itself). Runs after the system's stop step, on the data it loaded,
# with "$B/$SYSTEM-prof" (symbols, frame pointers) when built. Needs SYSTEM, CAMPAIGN and RUN.
# Source common.sh first.
apt-get -qq install -y "linux-tools-$(uname -r)" linux-tools-common >/dev/null
echo 0 > /proc/sys/kernel/kptr_restrict; echo -1 > /proc/sys/kernel/perf_event_paranoid
bin="$B/$SYSTEM-prof"; [ -x "$bin" ] || bin="$B/${SYSTEM%%+*}"
systemctl stop bench-prof 2>/dev/null || true
systemd-run -q --unit=bench-prof -p LimitNOFILE=1048576 "$bin" --dir "$D/db" --listen 127.0.0.1:8086 --compaction manual
for _ in $(seq 100); do curl -sf http://127.0.0.1:8086/health >/dev/null && break; sleep 0.2; done
echo "profiling $(basename "$bin")"
pid=$(systemctl show -p MainPID --value bench-prof)
ALL="usage_user|usage_system|usage_idle|usage_nice|usage_iowait|usage_irq|usage_softirq|usage_steal|usage_guest|usage_guest_nice"
S=1451606400
q() { curl -sf -G http://127.0.0.1:8086/api/v1/query_range --data-urlencode "query=$1" \
        --data-urlencode "start=$((S+3600))" --data-urlencode "end=$((S+46800))" --data-urlencode step=3600 -o /dev/null -w '%{time_total}\n'; }
query="avg(avg_over_time({__name__=~'cpu_($ALL)'}[1h])) by (__name__, hostname)"
for _ in 1 2 3; do q "$query" >/dev/null; done
echo "double-groupby-all, 20 runs (s): $(for _ in $(seq 20); do q "$query"; done | sort -n | awk '{a[NR]=$1} END {print "min", a[1], "median", a[int(NR/2)]}')"
( while :; do q "$query" >/dev/null; done ) & loop=$!
perf record -q -F 1999 -g -p "$pid" -o "$D/results/$RUN.perf.data" -- sleep 10 2>/dev/null
kill $loop
perf report -i "$D/results/$RUN.perf.data" --no-children --stdio --percent-limit 0.7 -g none \
  --sort symbol 2>/dev/null | grep -v '^#' | grep -v '^$' | cut -c1-120 > "$D/results/$RUN.perf-self.txt" || true
head -45 "$D/results/$RUN.perf-self.txt"
echo "-- by caller (children) --"
perf report -i "$D/results/$RUN.perf.data" --children --stdio --percent-limit 3 -g none \
  --sort symbol 2>/dev/null | grep -v '^#' | grep -v '^$' | cut -c1-160 > "$D/results/$RUN.perf-children.txt" || true
head -40 "$D/results/$RUN.perf-children.txt"
rm -f "$D/results/$RUN.perf.data"
systemctl stop bench-prof; systemctl daemon-reload
upload "$D/results" host
