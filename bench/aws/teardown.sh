#!/usr/bin/env bash
# Terminates every benchmark machine and deletes what the campaign created: everything tagged
# project=tritandb-bench in us-east-1. Then checks that nothing is left. Results in S3 are kept.
#
#   teardown.sh          # asks nothing; only touches tagged resources
set -euo pipefail
export AWS_PROFILE=${AWS_PROFILE:-tritandb-bench} AWS_REGION=${AWS_REGION:-us-east-1}
tag=Name=tag:project,Values=tritandb-bench

ids=$(aws ec2 describe-instances --filters "$tag" Name=instance-state-name,Values=pending,running,stopping,stopped \
  --query 'Reservations[].Instances[].InstanceId' --output text)
if [ -n "$ids" ]; then
  echo "terminating: $ids"
  aws ec2 terminate-instances --instance-ids $ids >/dev/null
  aws ec2 wait instance-terminated --instance-ids $ids
fi

reqs=$(aws ec2 describe-spot-instance-requests --filters "$tag" Name=state,Values=open,active \
  --query 'SpotInstanceRequests[].SpotInstanceRequestId' --output text)
[ -n "$reqs" ] && aws ec2 cancel-spot-instance-requests --spot-instance-request-ids $reqs >/dev/null && echo "cancelled spot requests: $reqs"

for v in $(aws ec2 describe-volumes --filters "$tag" Name=status,Values=available --query 'Volumes[].VolumeId' --output text); do
  aws ec2 delete-volume --volume-id "$v" && echo "deleted volume $v"
done
for g in $(aws ec2 describe-placement-groups --filters "$tag" --query 'PlacementGroups[].GroupName' --output text); do
  aws ec2 delete-placement-group --group-name "$g" && echo "deleted placement group $g"
done

left=$(aws ec2 describe-instances --filters "$tag" Name=instance-state-name,Values=pending,running,stopping,stopped \
  --query 'length(Reservations[].Instances[])')
vols=$(aws ec2 describe-volumes --filters "$tag" --query 'length(Volumes)')
echo "left running: $left instances, $vols volumes"
[ "$left" = 0 ] && [ "$vols" = 0 ]
