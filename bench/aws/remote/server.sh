# Database host: start, settle or stop one system under test, as the systemd unit bench-server.
# Needs ACTION (start | settle | stop), SYSTEM (tritan-* | victoria-metrics: a binary in /opt/bench),
# CAMPAIGN and RUN. A TritanDB system may end in +cacheN: the same binary with --cache-mb N.
# Source common.sh first.
unit=bench-server
pid() { systemctl show -p MainPID --value $unit; }
rss() { awk '/VmHWM/ {printf "%.0f MB", $2/1024}' "/proc/$(pid)/status"; }
case "$SYSTEM" in
  tritan-*) port=8086 ;;
  victoria-metrics) port=8428 ;;
esac

case "$ACTION" in
start)
  systemctl stop $unit 2>/dev/null || true
  rm -rf "$D/db" && mkdir -p "$D/db"
  case "$SYSTEM" in
    # Manual compaction, so the day is compacted once, by the settle step, and timed.
    tritan-*) cmd=("$B/${SYSTEM%%+*}" --dir "$D/db" --listen 0.0.0.0:8086 --sync 1 --compaction manual)
              case "$SYSTEM" in *+cache*) cmd+=(--cache-mb "${SYSTEM##*+cache}") ;; esac ;;
    victoria-metrics) cmd=("$B/victoria-metrics" -storageDataPath="$D/db" -httpListenAddr=0.0.0.0:8428
                           -retentionPeriod=100y -search.disableCache -loggerLevel=ERROR) ;;
  esac
  sync && echo 3 > /proc/sys/vm/drop_caches
  systemd-run -q --unit=$unit -p LimitNOFILE=1048576 "${cmd[@]}"
  for _ in $(seq 1 100); do curl -sf "http://127.0.0.1:$port/health" >/dev/null && break; sleep 0.2; done
  echo "$SYSTEM up on :$port (pid $(pid))"
  ;;
settle)
  echo "peak RSS after load: $(rss)"
  start=$(date +%s.%N)
  case "$SYSTEM" in
    tritan-*) curl -sf -XPOST "http://127.0.0.1:8086/api/v1/admin/compact" >/dev/null ;;
    victoria-metrics)
      curl -sf -XPOST "http://127.0.0.1:8428/internal/force_flush" >/dev/null
      curl -sf -XPOST "http://127.0.0.1:8428/internal/force_merge?partition_prefix=2016_01" >/dev/null
      sleep 5
      for _ in $(seq 1 120); do
        active=$(curl -sf "http://127.0.0.1:8428/metrics" | awk '/^vm_active_merges/ {s += $2} END {print s + 0}')
        [ "$active" = 0 ] && break; sleep 2
      done ;;
  esac
  echo "compaction or merge: $(python3 -c "print(f'{$(date +%s.%N) - $start:.1f}')") s"
  sync
  echo "disk: $(du -sb "$D/db" | awk '{printf "%.1f MB", $1/1e6}')"
  echo "peak RSS so far: $(rss)"
  ;;
stop)
  echo "final peak RSS: $(rss)"
  journalctl -u $unit --no-pager -q > "$D/results/$RUN-server.log" 2>&1 || true
  systemctl stop $unit
  systemctl daemon-reload   # the next start reuses the transient unit's name
  upload "$D/results" host
  ;;
esac
