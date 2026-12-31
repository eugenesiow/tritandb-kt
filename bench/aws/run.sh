#!/usr/bin/env bash
# Runs a shell script on a benchmark machine through SSM, waits, and prints its output.
#
#   run.sh <instance-id> <script-file> [timeout-seconds]
#
# The full output also goes to s3://tritandb-bench-<account>/ssm/<command-id>/ (SSM's console
# output is cut at 24,000 characters). Exits with the script's exit code.
set -euo pipefail
export AWS_PROFILE=${AWS_PROFILE:-tritandb-bench} AWS_REGION=${AWS_REGION:-us-east-1}

id=${1:?instance id}; script=${2:?script file}; timeout=${3:-3600}
account=$(aws sts get-caller-identity --query Account --output text)
params=$(python3 -c 'import json,sys; print(json.dumps({"commands": [open(sys.argv[1]).read()], "executionTimeout": [sys.argv[2]]}))' "$script" "$timeout")

cid=$(aws ssm send-command --instance-ids "$id" --document-name AWS-RunShellScript \
  --parameters "$params" --timeout-seconds 600 \
  --output-s3-bucket-name "tritandb-bench-$account" --output-s3-key-prefix ssm \
  --query Command.CommandId --output text)
echo "command $cid on $id" >&2

while :; do
  status=$(aws ssm get-command-invocation --command-id "$cid" --instance-id "$id" --query Status --output text 2>/dev/null || echo Pending)
  case "$status" in Pending|InProgress|Delayed) sleep 5 ;; *) break ;; esac
done
aws ssm get-command-invocation --command-id "$cid" --instance-id "$id" \
  --query '[StandardOutputContent,StandardErrorContent]' --output text
code=$(aws ssm get-command-invocation --command-id "$cid" --instance-id "$id" --query ResponseCode --output text)
echo "status $status, exit $code" >&2
exit "$(( code < 0 ? 1 : code ))"
