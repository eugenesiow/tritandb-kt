#!/usr/bin/env bash
# Launches one benchmark machine and prints its instance id.
#
#   launch.sh <name> <instance-type> <hours> [spot|on-demand] [az] [placement-group]
#
# - Ubuntu 24.04 (amd64 or arm64, from the instance type), the newest Canonical image.
# - Tagged project=tritandb-bench (the operator role can touch nothing else).
# - Self-terminating: user data schedules a shutdown after <hours>, and shutdown means terminate.
# - Reached through SSM (instance profile tritandb-bench-instance); no SSH key, no inbound rule.
#
# Uses AWS_PROFILE=tritandb-bench and us-east-1 unless set otherwise.
set -euo pipefail
export AWS_PROFILE=${AWS_PROFILE:-tritandb-bench} AWS_REGION=${AWS_REGION:-us-east-1}

name=${1:?name}; type=${2:?instance type}; hours=${3:?hours before it terminates itself}
market=${4:-spot}; az=${5:-}; pg=${6:-}

case "$type" in
  *g.*|*gd.*|*gn.*) arch=arm64 ;;
  *) arch=amd64 ;;
esac
ami=$(aws ec2 describe-images --owners 099720109477 \
  --filters "Name=name,Values=ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-$arch-server-*" "Name=state,Values=available" \
  --query 'sort_by(Images,&CreationDate)[-1].ImageId' --output text)

minutes=$(( hours * 60 ))
userdata=$(printf '#!/bin/bash\nshutdown -h +%d "tritandb-bench: time limit"\n' "$minutes")   # the CLI base64-encodes it

tags="Key=project,Value=tritandb-bench},{Key=Name,Value=tritandb-bench-$name"
specs=(instance volume network-interface)
[ "$market" = spot ] && specs+=(spot-instances-request)
tagspecs=()
for r in "${specs[@]}"; do tagspecs+=("ResourceType=$r,Tags=[{$tags}]"); done

args=(
  --image-id "$ami" --instance-type "$type" --count 1
  --iam-instance-profile Name=tritandb-bench-instance
  --instance-initiated-shutdown-behavior terminate
  --user-data "$userdata"
  --metadata-options HttpTokens=required,HttpEndpoint=enabled
  --tag-specifications "${tagspecs[@]}"
)
[ "$market" = spot ] && args+=(--instance-market-options 'MarketType=spot,SpotOptions={SpotInstanceType=one-time,InstanceInterruptionBehavior=terminate}')
placement=""
[ -n "$az" ] && placement="AvailabilityZone=$az"
[ -n "$pg" ] && placement="${placement:+$placement,}GroupName=$pg"
[ -n "$placement" ] && args+=(--placement "$placement")
[ "${DRY_RUN:-}" = 1 ] && args+=(--dry-run)   # checks permissions and parameters, launches nothing

aws ec2 run-instances "${args[@]}" --query 'Instances[0].InstanceId' --output text
