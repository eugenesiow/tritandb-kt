#!/usr/bin/env bash
# One TSBS devops campaign on AWS: launches a database host and a load client, runs the
# baselines, then load, compaction and queries for each system, and tears everything down.
#
#   tsbs-devops.sh [host-type] [client-type] [spot|on-demand] [az]
#   SYSTEMS="tritan-release victoria-metrics" KEEP=1 tsbs-devops.sh ...
#   CLIENT_MARKET=on-demand tsbs-devops.sh ...
#   SRC_REF=perf/mimalloc SYSTEMS="tritan-musl-sys tritan-musl-mi" ROUNDS=2 tsbs-devops.sh ...
#
# SRC_REF builds tritan-server variants from a git ref of this repo (remote/build-variants.sh):
# the ref is packed with git archive and passed through the bench bucket, so it need not be
# pushed. ROUNDS repeats every system, interleaved, to see run-to-run spread. PROFILE lists
# systems to profile with perf after their first round, on the data that round loaded, with
# the system's -prof build when there is one (remote/profile.sh).
# KEEP=1 leaves the machines running for debugging (they still terminate on their timers).
# Results: s3://tritandb-bench-<account>/results/<campaign>/ and the printed log.
set -euo pipefail
export AWS_PROFILE=${AWS_PROFILE:-tritandb-bench} AWS_REGION=${AWS_REGION:-us-east-1}
here=$(cd "$(dirname "$0")" && pwd)

host_type=${1:-m6id.4xlarge}; client_type=${2:-c6gd.2xlarge}; market=${3:-spot}; az=${4:-us-east-1a}
SYSTEMS=${SYSTEMS:-"tritan-release victoria-metrics"}
CAMPAIGN=${CAMPAIGN:-$(date -u +%Y-%m-%d)-$host_type-$AWS_REGION-$market}
hours=${HOURS:-4}; rounds=${ROUNDS:-1}
if [ -n "${SRC_REF:-}" ]; then
  src_key=src/$CAMPAIGN-$(git -C "$here" rev-parse --short "$SRC_REF").tar.gz
  # From the top level: in a subfolder, git archive packs only that subfolder.
  git -C "$(git -C "$here" rev-parse --show-toplevel)" archive --format=tar.gz "$SRC_REF" |
    aws s3 cp --quiet - "s3://tritandb-bench-$(aws sts get-caller-identity --query Account --output text)/$src_key"
  echo "source: $SRC_REF ($(git -C "$here" rev-parse --short "$SRC_REF")) at $src_key"
fi
echo "campaign $CAMPAIGN: $host_type + $client_type ($market, $az), systems: $SYSTEMS"

pg=tritandb-bench-$(date -u +%H%M%S)
if aws ec2 create-placement-group --group-name "$pg" --strategy cluster \
     --tag-specifications "ResourceType=placement-group,Tags=[{Key=project,Value=tritandb-bench}]" >/dev/null 2>&1; then
  echo "placement group $pg"
else
  pg=""; echo "no placement group"
fi

cleanup() { [ "${KEEP:-}" = 1 ] && echo "KEEP=1: machines left running" || "$here/teardown.sh"; }
trap cleanup EXIT

launch() {  # launch <name> <type> <market>: with the placement group, or without it if that has no capacity
  "$here/launch.sh" "$1" "$2" "$hours" "$3" "$az" "$pg" 2>/dev/null ||
    "$here/launch.sh" "$1" "$2" "$hours" "$3" "$az"
}
# CLIENT_MARKET=on-demand keeps the load client from being reclaimed mid-campaign; it is not measured.
host=$(launch host "$host_type" "$market"); client=$(launch client "$client_type" "${CLIENT_MARKET:-$market}")
echo "host $host, client $client"
aws ec2 wait instance-running --instance-ids "$host" "$client"
for id in "$host" "$client"; do
  until [ "$(aws ssm describe-instance-information --filters Key=InstanceIds,Values="$id" --query 'length(InstanceInformationList)')" = 1 ]; do sleep 5; done
done
host_ip=$(aws ec2 describe-instances --instance-ids "$host" --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text)
aws ec2 describe-instances --instance-ids "$host" "$client" \
  --query 'Reservations[].Instances[].[InstanceType,InstanceLifecycle,Placement.AvailabilityZone,Placement.GroupName]' --output text

step() {  # step <instance> <script> [VAR=value ...]: runs common.sh + exports + script
  local id=$1 body=$2; shift 2
  local f; f=$(mktemp)
  { cat "$here/remote/common.sh"; echo "export CAMPAIGN=$CAMPAIGN"; for kv in "$@"; do echo "export $kv"; done
    cat "$here/remote/$body"; } > "$f"
  "$here/run.sh" "$id" "$f" 7200; rm -f "$f"   # set -e: a failed step ends the campaign (and tears down)
}

echo "== setup (host and client in parallel)"
logs=$(mktemp -d)
step "$host" setup-host.sh > "$logs/host" 2>&1 & hp=$!
step "$client" setup-client.sh > "$logs/client" 2>&1 & cp=$!
wait $hp || { cat "$logs/host"; exit 1; }; cat "$logs/host"
wait $cp || { cat "$logs/client"; exit 1; }; cat "$logs/client"

if [ -n "${src_key:-}" ]; then
  echo "== build variants from $SRC_REF"
  vars=(SRC_KEY="$src_key"); [ -n "${VARIANTS:-}" ] && vars+=(VARIANTS="'$VARIANTS'")
  step "$host" build-variants.sh "${vars[@]}"
fi

for r in $(seq 1 "$rounds"); do
  for s in $SYSTEMS; do
    case "$s" in tritan-*) port=8086 ;; *) port=8428 ;; esac
    run=$s; [ "$rounds" = 1 ] || run=$s.r$r
    echo "== $run"
    step "$host" server.sh ACTION=start SYSTEM="$s" RUN="$run"
    step "$client" client.sh ACTION=load URL="http://$host_ip:$port" RUN="$run"
    step "$host" server.sh ACTION=settle SYSTEM="$s" RUN="$run"
    step "$client" client.sh ACTION=queries URL="http://$host_ip:$port" RUN="$run"
    step "$host" server.sh ACTION=stop SYSTEM="$s" RUN="$run"
    if [ "$r" = 1 ] && [[ " ${PROFILE:-} " == *" $s "* ]]; then
      step "$host" profile.sh SYSTEM="$s" RUN="$run"
    fi
  done
done
echo "== done: s3://tritandb-bench-$(aws sts get-caller-identity --query Account --output text)/results/$CAMPAIGN/"
