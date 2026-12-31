# Load client: TSBS at the pinned commit, the devops data set and its queries. Needs CAMPAIGN.
# Source common.sh first.
mount_nvme
apt-get -qq update && apt-get -qq install -y golang-go git >/dev/null
mkdir -p "$B" "$D/tsbs"
export HOME=/root GOPATH=/root/go GOFLAGS=-mod=mod
if [ ! -x "$B/tsbs_load_influx" ]; then
  git clone -q https://github.com/timescale/tsbs "$D/tsbs-src"
  (cd "$D/tsbs-src" && git checkout -q e0bac4d && echo "tsbs at $(git rev-parse --short HEAD)" &&
    for c in tsbs_generate_data tsbs_generate_queries tsbs_load_influx tsbs_run_queries_victoriametrics; do
      go build -o "$B/$c" "./cmd/$c"
    done)
fi

# TSBS devops, scale 100, one day at 10 s (the same data as the 2026-12-30 runs).
START=2016-01-01T00:00:00Z; END=2016-01-02T00:00:00Z
if [ ! -s "$D/tsbs/data.influx" ]; then
  "$B/tsbs_generate_data" --use-case=devops --seed=123 --scale=100 \
    --timestamp-start=$START --timestamp-end=$END --log-interval=10s --format=influx > "$D/tsbs/data.influx"
fi
echo "data: $(wc -l < "$D/tsbs/data.influx") lines, $(du -h "$D/tsbs/data.influx" | cut -f1)"

QTYPES="single-groupby-1-1-1 single-groupby-1-1-12 single-groupby-1-8-1 single-groupby-5-1-1 single-groupby-5-1-12 single-groupby-5-8-1 cpu-max-all-1 cpu-max-all-8 double-groupby-1 double-groupby-5 double-groupby-all"
for q in $QTYPES; do
  [ -s "$D/tsbs/q-$q.txt" ] && continue
  "$B/tsbs_generate_queries" --use-case=devops --seed=123 --scale=100 \
    --timestamp-start=$START --timestamp-end=2016-01-02T00:00:01Z \
    --queries=50 --query-type=$q --format=victoriametrics > "$D/tsbs/q-$q.txt"
done
echo "queries: $(ls "$D"/tsbs/q-*.txt | wc -l) types, 50 each"

# Read the data file once, so the first system's load does not read it cold (16 GB RAM, 3.1 GB file).
cat "$D/tsbs/data.influx" > /dev/null
